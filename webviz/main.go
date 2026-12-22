// PulseCity Web Visualizer (Faz 9)
//
// Kafka'daki vehicle-pings akisini okur, bellekte "her aracin son konumu" +
// "bolge basina pencere istatistikleri" tutar ve bunu WebSocket uzerinden
// tarayiciya canli harita olarak yayinlar.
//
// Neden ayri bir servis:
//  1. Ana consumer zero-loss kritik yolunda ve manuel offset commit ediyor;
//     oraya WebSocket fan-out eklemek sunum katmanini dayaniklilik
//     garantisine baglardi.
//  2. Ana consumer `--scale consumer=3` ile calistiginda her replika akisin
//     sadece bir kismini gorur - harita eksik olurdu.
//
// Bu yuzden KENDI consumer group'unda (pulsecity-webviz) calisir: ayni
// topic'ten bagimsiz olarak tum akisi okur, ana consumer'in offset'lerine
// dokunmaz, ondan mesaj calmaz.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
)

//go:embed static/index.html
var indexHTML []byte

// Ikonlar da HTML gibi binary'ye gomulur: calisma aninda dosya sistemine
// bagimlilik yok, Dockerfile'da ek COPY gerekmiyor.
//
//go:embed static/icons
var iconFS embed.FS

// serveIcon, URL'deki son parcayi (dosya adini) gomulu ikonlar arasinda arar.
// Boylece hem /icons/logo.png hem de tarayicilarin kendiliginden istedigi
// /favicon.ico ayni yoldan karsilanir.
func serveIcon(w http.ResponseWriter, r *http.Request) {
	name := path.Base(r.URL.Path)
	data, err := iconFS.ReadFile("static/icons/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	// Tur acikca yazilir: alpine imajinda sistem mime tablosu yok ve Go'nun
	// yerlesik tablosunda .ico bulunmuyor.
	contentType := "image/png"
	if strings.HasSuffix(name, ".ico") {
		contentType = "image/x-icon"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.Write(data)
}

var (
	metricConnectedClients = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "pulsecity_webviz_connected_clients",
		Help: "Haritaya bagli WebSocket istemci sayisi",
	})
	metricBroadcasts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulsecity_webviz_broadcasts_total",
		Help: "Yayinlanan snapshot sayisi",
	})
	metricConsumed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulsecity_webviz_messages_consumed_total",
		Help: "Kafka'dan okunan ping sayisi",
	})
	metricDroppedClients = promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulsecity_webviz_dropped_clients_total",
		Help: "Yayina yetisemedigi icin dusurulen istemci sayisi",
	})
)

// kafkaReadErrors, ust uste kac Kafka okuma hatasi alindigini sayar; basarili
// her okumada sifirlanir. /readyz bu sayaca bakar.
//
// Neden "son mesajin uzerinden gecen sure" degil: producer duruyorsa mesaj
// gelmemesi normaldir ve webviz yine de saglikli. Ayirt etmemiz gereken sey
// "veri yok" ile "broker'a ulasamiyorum" - onu da ancak hata sayarak
// gorebiliriz.
var kafkaReadErrors atomic.Int64

// Bu kadar ust uste hatadan sonra hazir degiliz. Okuma dongusu hata basina
// ~1sn bekledigi icin bu kabaca 10 saniyelik kesintisiz basarisizliga denk.
const maxConsecutiveReadErrors = 10

// VehiclePing, producer'in Kafka'ya yazdigi event ile ayni sema.
type VehiclePing struct {
	VehicleID string    `json:"vehicle_id"`
	Lat       float64   `json:"lat"`
	Lng       float64   `json:"lng"`
	SpeedKmh  float64   `json:"speed_kmh"`
	Heading   int       `json:"heading"`
	Timestamp time.Time `json:"timestamp"`
	ZoneID    string    `json:"zone_id"`
}

// --- Yayinlanan snapshot semasi ---------------------------------------------

type zoneOut struct {
	ID       string  `json:"id"`
	Lat      float64 `json:"lat"`
	Lng      float64 `json:"lng"`
	Radius   float64 `json:"radius"` // metre - haritadaki cemberin yaricapi
	Pings    int     `json:"pings"`
	AvgSpeed float64 `json:"avg_speed"`
	Baseline float64 `json:"baseline"`
	Anomaly  bool    `json:"anomaly"`
}

type statsOut struct {
	MsgPerSec int `json:"msg_per_sec"`
	Vehicles  int `json:"vehicles"`
	Clients   int `json:"clients"`
	Shown     int `json:"shown"`
}

// Snapshot'in kaynagi: canli Kafka akisi mi, ScyllaDB'den okunan gecmis mi.
// Tarayici tarafi ayni cizim koduyla ikisini de isler, yalnizca etiketleri
// ve anomali gosterimini bu alana gore degistirir.
const (
	modeLive    = "live"
	modeHistory = "history"
)

type snapshot struct {
	Ts   int64  `json:"ts"`
	Mode string `json:"mode"`
	// Araclar kompakt dizi olarak gonderilir ([lat, lng, hiz]) - obje olarak
	// gondermek alan adlarini her arac icin tekrarlar ve yuku ~3 katina cikarir.
	Vehicles [][]float64 `json:"vehicles"`
	Zones    []zoneOut   `json:"zones"`
	Stats    statsOut    `json:"stats"`
}

// --- Bellekteki durum -------------------------------------------------------

type vehicleSnapshot struct {
	lat, lng, speed float64
	seen            time.Time
}

type zoneAgg struct {
	// Pencere sayaclari - her yayindan sonra sifirlanir
	pings          int
	speedSum       float64
	latSum, lngSum float64

	// Bolge merkezi: producer'daki zone tablosunu burada TEKRARLAMAK yerine
	// gelen ping'lerin ortalamasindan turetilir. Boylece producer'daki sehir
	// ya da bolge tanimi degistiginde burada elle guncelleme gerekmez.
	centerLat, centerLng float64
	haveCenter           bool

	// Yaricap da ayni sekilde veriden turetilir: pencere icindeki en uzak
	// ping'in merkeze mesafesi. Producer'daki zoneRadiusMeters degeri
	// degistiginde harita kendiliginden uyum saglar.
	windowMaxDist float64
	radius        float64
}

const metersPerDegreeLat = 111320.0

func distanceMeters(lat1, lng1, lat2, lng2 float64) float64 {
	dNorth := (lat1 - lat2) * metersPerDegreeLat
	dEast := (lng1 - lng2) * metersPerDegreeLat * math.Cos(lat2*math.Pi/180)
	return math.Hypot(dNorth, dEast)
}

type zoneSignal struct {
	baseline float64
	anomaly  bool
}

type hub struct {
	mu      sync.RWMutex
	latest  map[string]*vehicleSnapshot
	zones   map[string]*zoneAgg
	sampled map[string]bool

	maxVehicles int

	clientsMu sync.RWMutex
	clients   map[*client]struct{}

	// maxClients, es zamanli WebSocket istemcisi tavani. 0 = sinirsiz.
	//
	// newHub'da DEGIL burada ayarlaniyor (main icinde atanir) cunku newHub'in
	// imzasi testlerde yedi ayri yerde cagriliyor; sinirin varsayilani 0
	// oldugu icin mevcut testler davranis degisikligi gormez.
	maxClients int
}

func newHub(maxVehicles int) *hub {
	return &hub{
		latest:      map[string]*vehicleSnapshot{},
		zones:       map[string]*zoneAgg{},
		sampled:     map[string]bool{},
		maxVehicles: maxVehicles,
		clients:     map[*client]struct{}{},
	}
}

func (h *hub) ingest(p VehiclePing) {
	h.mu.Lock()
	defer h.mu.Unlock()

	v, ok := h.latest[p.VehicleID]
	if !ok {
		v = &vehicleSnapshot{}
		h.latest[p.VehicleID] = v
		// Haritada gosterilecek araclar ILK GORULDUKLERINDE secilir ve sabit
		// kalir. Her karede rastgele ornek almak noktalarin titremesine yol
		// acardi; bu yontemle ayni araclar kararli sekilde izlenir.
		if len(h.sampled) < h.maxVehicles {
			h.sampled[p.VehicleID] = true
		}
	}
	v.lat, v.lng, v.speed, v.seen = p.Lat, p.Lng, p.SpeedKmh, time.Now()

	z, ok := h.zones[p.ZoneID]
	if !ok {
		z = &zoneAgg{}
		h.zones[p.ZoneID] = z
	}
	z.pings++
	z.speedSum += p.SpeedKmh
	z.latSum += p.Lat
	z.lngSum += p.Lng

	// Merkez bir onceki pencereden biliniyorsa, bu pencerenin en uzak ping'ini
	// izle - yaricap bundan turetilir.
	if z.haveCenter {
		if d := distanceMeters(p.Lat, p.Lng, z.centerLat, z.centerLng); d > z.windowMaxDist {
			z.windowMaxDist = d
		}
	}
}

// buildSnapshot, pencere sayaclarindan yayinlanacak snapshot'i uretir ve
// sayaclari sifirlar. windowSeconds, msg/sn hesabi icin gecen sure.
func (h *hub) buildSnapshot(signals map[string]zoneSignal, windowSeconds float64, clients int) snapshot {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Uzun suredir ping gelmeyen araclari dusur (or. producer daha az arac ile
	// yeniden baslatilmis olabilir) - yoksa haritada donmus noktalar kalir.
	cutoff := time.Now().Add(-30 * time.Second)
	for id, v := range h.latest {
		if v.seen.Before(cutoff) {
			delete(h.latest, id)
			delete(h.sampled, id)
		}
	}

	vehicles := make([][]float64, 0, len(h.sampled))
	for id := range h.sampled {
		v, ok := h.latest[id]
		if !ok {
			continue
		}
		vehicles = append(vehicles, []float64{
			round(v.lat, 5), round(v.lng, 5), round(v.speed, 1),
		})
	}

	totalPings := 0
	zoneList := make([]zoneOut, 0, len(h.zones))
	for id, z := range h.zones {
		totalPings += z.pings

		if z.pings > 0 {
			wLat := z.latSum / float64(z.pings)
			wLng := z.lngSum / float64(z.pings)
			if !z.haveCenter {
				z.centerLat, z.centerLng, z.haveCenter = wLat, wLng, true
			} else {
				// Merkez pencereden pencereye zipllamasin diye yumusatilir.
				z.centerLat = 0.1*wLat + 0.9*z.centerLat
				z.centerLng = 0.1*wLng + 0.9*z.centerLng
			}
		}

		if z.windowMaxDist > 0 {
			if z.radius == 0 {
				z.radius = z.windowMaxDist
			} else {
				z.radius = 0.2*z.windowMaxDist + 0.8*z.radius
			}
		}

		avg := 0.0
		if z.pings > 0 {
			avg = z.speedSum / float64(z.pings)
		}
		sig := signals[id]
		zoneList = append(zoneList, zoneOut{
			ID:       id,
			Lat:      round(z.centerLat, 5),
			Lng:      round(z.centerLng, 5),
			Radius:   round(z.radius, 0),
			Pings:    z.pings,
			AvgSpeed: round(avg, 1),
			Baseline: round(sig.baseline, 1),
			Anomaly:  sig.anomaly,
		})

		// Pencere sayaclarini sifirla; merkez ve yaricap korunur.
		z.pings, z.speedSum, z.latSum, z.lngSum, z.windowMaxDist = 0, 0, 0, 0, 0
	}

	msgPerSec := 0
	if windowSeconds > 0 {
		msgPerSec = int(float64(totalPings) / windowSeconds)
	}

	return snapshot{
		Ts:       time.Now().Unix(),
		Mode:     modeLive,
		Vehicles: vehicles,
		Zones:    zoneList,
		Stats: statsOut{
			MsgPerSec: msgPerSec,
			Vehicles:  len(h.latest),
			Clients:   clients,
			Shown:     len(vehicles),
		},
	}
}

func round(v float64, decimals int) float64 {
	p := math.Pow(10, float64(decimals))
	return math.Round(v*p) / p
}

// --- WebSocket --------------------------------------------------------------

type client struct {
	conn *websocket.Conn
	send chan []byte
}

// extraAllowedOrigins, ALLOWED_ORIGINS ile verilen ek host listesi.
// Bos ise yalnizca ayni kaynak kabul edilir (bkz. originAllowed).
var extraAllowedOrigins []string

var upgrader = websocket.Upgrader{
	CheckOrigin: originAllowed,
}

// originAllowed, WebSocket el sikismasinda Origin kontrolu.
//
// ONCEDEN `return true` idi ve gerekcesi "harita herkese acik salt-okunur bir
// gosterge" seklinde yaziliydi. Gerekce eksikti: sorun verinin gizliligi degil,
// KAYNAK TUKETIMI. `return true` ile herhangi bir web sitesi kendi
// ziyaretcilerinin tarayicilarindan bize WebSocket actirabilir; her baglanti
// bizde bir goroutine ve her yayinda bir fan-out maliyeti demek. 512 MB
// limitli bir konteyner icin bu, baskasinin trafiginin bizim faturamiza
// yazilmasidir.
//
// Politika: AYNI KAYNAK her zaman serbest (haritanin kendi sayfasi), ek olarak
// ALLOWED_ORIGINS'te listelenen host'lar. Boylece alan adi olan da olmayan da
// (IP ile servis edilen kurulum) yapilandirma gerektirmeden calisir - Origin
// zaten sayfanin servis edildigi adrestir.
func originAllowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		// Tarayici disi istemci (curl, testler, saglik kontrolu) Origin
		// gondermez. Korumak istedigimiz sey tarayici kaynakli capraz-site
		// baglantilari; Origin'siz istegi reddetmek araclari ve testleri
		// kirar, karsiliginda bir sey kazandirmaz.
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	// Yalnizca host karsilastiriliyor, sema degil: TLS'li kurulumda sayfa
	// https, TLS'siz kurulumda http olarak servis edilir ve ikisi de mesru.
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	for _, allowed := range extraAllowedOrigins {
		if strings.EqualFold(allowed, u.Host) || strings.EqualFold(allowed, origin) {
			return true
		}
	}
	return false
}

// addClient, istemciyi kaydeder. Tavan doluysa false doner.
//
// Tavan kontrolu KILIT ALTINDA yapiliyor: serveWS'teki on kontrol ile buranin
// arasinda baska baglantilar girmis olabilir. Tavani asil koruyan yer burasi,
// on kontrol yalnizca daha nazik bir hata mesaji icin var.
func (h *hub) addClient(c *client) bool {
	h.clientsMu.Lock()
	if h.maxClients > 0 && len(h.clients) >= h.maxClients {
		h.clientsMu.Unlock()
		return false
	}
	h.clients[c] = struct{}{}
	n := len(h.clients)
	h.clientsMu.Unlock()
	metricConnectedClients.Set(float64(n))
	return true
}

func (h *hub) removeClient(c *client) {
	h.clientsMu.Lock()
	if _, ok := h.clients[c]; ok {
		delete(h.clients, c)
		close(c.send)
	}
	n := len(h.clients)
	h.clientsMu.Unlock()
	metricConnectedClients.Set(float64(n))
}

func (h *hub) clientCount() int {
	h.clientsMu.RLock()
	defer h.clientsMu.RUnlock()
	return len(h.clients)
}

// closeAll, kapanista tum WebSocket baglantilarini duzenli sekilde kapatir.
//
// http.Server.Shutdown hijack edilmis baglantilari (WebSocket bunlardan biri)
// ne bekler ne de kapatir. Elle kapatmazsak tarayici tarafi sunucunun
// kapandigini anlamaz, TCP timeout'una kadar olu bir baglantiyi acik tutar.
// CloseGoingAway gonderdigimizde ise istemcideki yeniden baglanma mantigi
// hemen devreye girer.
func (h *hub) closeAll() {
	h.clientsMu.Lock()
	defer h.clientsMu.Unlock()
	for c := range h.clients {
		c.conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "sunucu kapaniyor"),
			time.Now().Add(time.Second),
		)
		c.conn.Close()
	}
}

func (h *hub) broadcast(payload []byte) {
	h.clientsMu.RLock()
	targets := make([]*client, 0, len(h.clients))
	for c := range h.clients {
		targets = append(targets, c)
	}
	h.clientsMu.RUnlock()

	for _, c := range targets {
		select {
		case c.send <- payload:
		default:
			// Yavas istemci tum yayini bloke etmesin: tamponu dolmussa
			// baglantiyi dusururuz, istemci tarafi otomatik yeniden baglanir.
			metricDroppedClients.Inc()
			c.conn.Close()
		}
	}
}

func (h *hub) serveWS(w http.ResponseWriter, r *http.Request) {
	// Tavan kontrolu YUKSELTMEDEN ONCE: dolu oldugumuzda tarayiciya duzgun bir
	// HTTP durumu (503 + Retry-After) donebiliyoruz. Yukselttikten sonra
	// reddetmek istemciye "baglandim, hemen koptu" gibi gorunur ve
	// static/index.html'deki otomatik yeniden baglanma dongusunu tetikler -
	// yani tam da sikisikken istek sayisini artirir.
	if h.maxClients > 0 && h.clientCount() >= h.maxClients {
		metricRejectedClients.Inc()
		w.Header().Set("Retry-After", "10")
		http.Error(w, "harita su an dolu, biraz sonra tekrar deneyin", http.StatusServiceUnavailable)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		// Origin reddi de buraya duser; gorulebilir olmasi icin loglaniyor.
		slog.Warn("websocket upgrade hatasi",
			"remote_addr", clientIP(r), "origin", r.Header.Get("Origin"), "err", err)
		return
	}
	c := &client{conn: conn, send: make(chan []byte, 8)}
	if !h.addClient(c) {
		// On kontrol ile burasi arasinda tavan dolmus. Kapanis nedenini
		// bildirerek kapatiyoruz ki istemci tarafi bunu bir hata degil, gecici
		// bir doluluk olarak gorebilsin.
		metricRejectedClients.Inc()
		_ = conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseTryAgainLater, "dolu"),
			time.Now().Add(time.Second),
		)
		conn.Close()
		return
	}

	// Okuma tarafi: istemciden veri beklemiyoruz ama baglanti kapanisini
	// yakalamak icin okumak gerekiyor.
	go func() {
		defer func() {
			h.removeClient(c)
			conn.Close()
		}()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	for payload := range c.send {
		if err := conn.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return
		}
		if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
			return
		}
	}
}

// --- Prometheus'tan anomali sinyali -----------------------------------------

// fetchZoneSignals, Faz 8'in urettigi anomali ve baseline metriklerini
// Prometheus'tan ceker.
//
// webviz kendi EMA'sini TUTMAZ: anomali mantigi tek yerde (consumer) kalsin
// diye. Iki kopya olsaydi harita ile Grafana farkli seyler soyleyebilirdi.
func fetchZoneSignals(ctx context.Context, promURL string) map[string]zoneSignal {
	out := map[string]zoneSignal{}
	if promURL == "" {
		return out
	}

	query := `{__name__=~"pulsecity_zone_anomaly_detected|pulsecity_zone_speed_baseline_kmh"}`
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, promURL+"/api/v1/query", nil)
	if err != nil {
		return out
	}
	q := req.URL.Query()
	q.Set("query", query)
	req.URL.RawQuery = q.Encode()

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		// Prometheus gecici olarak erisilemezse harita calismaya devam eder,
		// sadece anomali rengi guncellenmez.
		return out
	}
	defer resp.Body.Close()

	var parsed struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  []interface{}     `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return out
	}

	for _, r := range parsed.Data.Result {
		zone := r.Metric["zone_id"]
		if zone == "" || len(r.Value) < 2 {
			continue
		}
		raw, ok := r.Value[1].(string)
		if !ok {
			continue
		}
		val, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			continue
		}
		// Consumer birden fazla replika ile calisir (prod'da 3). Normalde bir
		// zone_id tek bir replikaya duser, ama bir rebalance sonrasi ESKI
		// replika o bolgenin gauge'unu bir sure daha tutmaya devam eder -
		// yani ayni zone_id icin gecici olarak iki seri donebilir. Uzerine
		// yazmak hangi serinin sonra geldigine bagli, yani rastgele bir sonuc
		// verirdi; bunun yerine deterministik olarak birlestiriyoruz.
		s := out[zone]
		switch r.Metric["__name__"] {
		case "pulsecity_zone_anomaly_detected":
			// Replikalardan biri "anomali var" diyorsa anomali vardir.
			s.anomaly = s.anomaly || val >= 1
		case "pulsecity_zone_speed_baseline_kmh":
			if val > s.baseline {
				s.baseline = val
			}
		}
		out[zone] = s
	}
	return out
}

// --- main -------------------------------------------------------------------

// setupLogger, servisin genel logger'ini kurar. Gerekce ve alan semasi icin
// bkz. consumer/main.go — uc servis de ayni sozlesmeye uyar.
func setupLogger(service string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(getenv("LOG_LEVEL", "info")) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: level}

	var h slog.Handler
	if strings.ToLower(getenv("LOG_FORMAT", "json")) == "text" {
		h = slog.NewTextHandler(os.Stdout, opts)
	} else {
		h = slog.NewJSONHandler(os.Stdout, opts)
	}

	l := slog.New(h).With("service", service)
	slog.SetDefault(l)
	return l
}

func getenv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func main() {
	brokers := getenv("KAFKA_BROKERS", "localhost:9092")
	topic := getenv("KAFKA_TOPIC", "vehicle-pings")
	groupID := getenv("KAFKA_GROUP_ID", "pulsecity-webviz")
	promURL := getenv("PROM_URL", "http://prometheus:9090")
	listenAddr := getenv("LISTEN_ADDR", ":8080")
	intervalMs, _ := strconv.Atoi(getenv("BROADCAST_INTERVAL_MS", "1000"))
	maxVehicles, _ := strconv.Atoi(getenv("MAX_VEHICLES_ON_MAP", "1500"))

	scyllaHosts := getenv("SCYLLA_HOSTS", "localhost:9042")
	histWindowMs, _ := strconv.Atoi(getenv("HISTORY_WINDOW_MS", "2000"))
	histMaxAgeSec, _ := strconv.Atoi(getenv("HISTORY_MAX_AGE_SECONDS", "1800"))
	// Bolge basina satir tavani: 50k/sn'de 2 saniyelik pencere bolge basina
	// ~11k satir eder. Tavan olmadan tek bir kare icin yuz binlerce satir
	// okunurdu; ortalama hiz ve merkez bu ornek uzerinden de saglikli cikar.
	histRowsPerZone, _ := strconv.Atoi(getenv("HISTORY_ROWS_PER_ZONE", "2000"))

	// --- Koruma katmani (bkz. limits.go) ---
	//
	// Varsayilanlar HARITANIN KENDI KULLANIM DESENINE gore secildi, tahminle
	// degil: static/index.html oynatma sirasinda saniyede 1 istek atar ve
	// kaydirici suruklenirken bunu 200ms'ye (5/sn) kisitlar. 10/sn + 30
	// patlama, tek bir mesru kullaniciya iki kat pay birakir; bir dongu ile
	// istek yagdiran istemciyi ise saniyede 10'a sabitler.
	maxWSClients, _ := strconv.Atoi(getenv("MAX_WS_CLIENTS", "200"))
	apiRatePerSec, _ := strconv.Atoi(getenv("API_RATE_PER_SEC", "10"))
	apiBurst, _ := strconv.Atoi(getenv("API_BURST", "30"))
	apiMaxIPs, _ := strconv.Atoi(getenv("API_MAX_TRACKED_IPS", "4096"))
	// 8 es zamanli gecmis sorgusu = 8 x 9 bolge = en fazla 72 acik ScyllaDB
	// sorgusu. Bu tavan, harita gecmisinin ana boru hattinin yazma yolunu
	// yavaslatmasini engellemek icin var.
	histMaxInFlight, _ := strconv.Atoi(getenv("HISTORY_MAX_IN_FLIGHT", "8"))
	if origins := getenv("ALLOWED_ORIGINS", ""); origins != "" {
		for _, o := range strings.Split(origins, ",") {
			if o = strings.TrimSpace(o); o != "" {
				extraAllowedOrigins = append(extraAllowedOrigins, o)
			}
		}
	}

	setupLogger("webviz")

	slog.Info("baslatiliyor",
		"brokers", brokers,
		"topic", topic,
		"group_id", groupID,
		"broadcast_interval_ms", intervalMs,
		"max_vehicles", maxVehicles,
		"max_ws_clients", maxWSClients,
		"api_rate_per_sec", apiRatePerSec,
		"history_max_in_flight", histMaxInFlight,
		"allowed_origins", extraAllowedOrigins,
	)

	h := newHub(maxVehicles)
	h.maxClients = maxWSClients
	history := newHistoryStore(
		time.Duration(histWindowMs)*time.Millisecond,
		time.Duration(histMaxAgeSec)*time.Second,
		histRowsPerZone,
		maxVehicles,
	)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{brokers},
		Topic:   topic,
		GroupID: groupID,
		// Canli goruntu istiyoruz: gecmisi bastan oynatmak yerine akisin
		// sonundan basla. Burada zero-loss garantisi GEREKMIYOR, bu yuzden
		// ana consumer'in aksine otomatik commit kullaniyoruz.
		StartOffset:    kafka.LastOffset,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
	})
	defer reader.Close()

	// SIGTERM/SIGINT: her deploy ve restart bu sinyali gonderir.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Scylla baglantisi arka planda kurulur; hazir olana kadar harita canli
	// modda calisir, yalnizca zaman kaydiricisi kapali kalir.
	go history.connect(ctx, scyllaHosts)

	go func() {
		for {
			m, err := reader.ReadMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return // kapanis
				}
				kafkaReadErrors.Add(1)
				slog.Warn("kafka okuma hatasi",
					"consecutive_errors", kafkaReadErrors.Load(), "err", err)
				time.Sleep(time.Second)
				continue
			}
			kafkaReadErrors.Store(0)
			var p VehiclePing
			if err := json.Unmarshal(m.Value, &p); err != nil {
				continue
			}
			h.ingest(p)
			metricConsumed.Inc()
		}
	}()

	// Yayin dongusu: saniyede 5000+ mesaji tarayiciya iletmek mumkun degil.
	// Bunun yerine bellekte "her aracin son konumu" tutulur ve sabit araliklarla
	// tek bir snapshot yayinlanir - ag yuku mesaj hizindan bagimsiz hale gelir.
	interval := time.Duration(intervalMs) * time.Millisecond
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		last := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}

			now := time.Now()
			window := now.Sub(last).Seconds()
			last = now

			sigCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			signals := fetchZoneSignals(sigCtx, promURL)
			cancel()

			snap := h.buildSnapshot(signals, window, h.clientCount())
			payload, err := json.Marshal(snap)
			if err != nil {
				continue
			}
			h.broadcast(payload)
			metricBroadcasts.Inc()
		}
	}()

	// Koruma katmani yalnizca /api/* uzerinde.
	//
	// /metrics, /healthz ve /readyz BILEREK disarida: bunlari Prometheus ve
	// Docker healthcheck cagirir. Saglik sondasina hiz siniri koymak, sistem
	// sikisikken sondanin da 429 yemesi ve konteynerin SAGLIKSIZ sayilarak
	// yeniden baslatilmasi demektir - yani koruma katmani, korumasi gereken
	// servisi oldururdu. "/" de disarida: gomulu bir HTML dosyasi, ScyllaDB'ye
	// inmiyor.
	guard := &apiGuard{
		limiter:    newIPRateLimiter(apiRatePerSec, apiBurst, apiMaxIPs),
		inFlight:   newInFlightLimiter(histMaxInFlight),
		retryAfter: 5,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/history", guard.limitHeavy(history.handleSnapshot))
	// meta ScyllaDB'ye inmez (yalnizca yapilandirmayi doner), es zamanlilik
	// slotu tuketmesi gereksiz olurdu - hiz siniri yeterli.
	mux.HandleFunc("/api/history/meta", guard.limit(history.handleMeta))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	mux.HandleFunc("/icons/", serveIcon)
	mux.HandleFunc("/favicon.ico", serveIcon)
	mux.HandleFunc("/ws", h.serveWS)
	mux.Handle("/metrics", promhttp.Handler())

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	// DIKKAT: /readyz ScyllaDB'ye BAKMAZ. Gecmise bakma kritik yol degil -
	// Scylla dusse bile canli harita calismaya devam etmeli, yalnizca zaman
	// kaydiricisi gizlenir. Buraya bir Scylla kontrolu koymak, calisan bir
	// haritayi sirf gecmis okunamiyor diye yeniden baslattirirdi.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if n := kafkaReadErrors.Load(); n >= maxConsecutiveReadErrors {
			http.Error(w, "Kafka okunamiyor ("+strconv.FormatInt(n, 10)+" ust uste hata)",
				http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok"))
	})

	// Timeout'lar.
	//
	// Onceden HICBIRI yoktu (`&http.Server{Addr, Handler}`). Go'nun varsayilani
	// SINIRSIZ beklemektir; halka acik bir adreste bu, Slowloris'in tanimidir:
	// saldirgan yuzlerce baglanti acar ve her birinde istek basligini bayt bayt,
	// cok yavas gonderir. Hicbiri "hatali" degildir, hicbiri zaman asimina
	// ugramaz, ama her biri bir goroutine ve bir dosya tanimlayicisi tutar.
	// 512 MB limitli bir konteyneri devirmek icin trafik degil sabir yeter.
	//
	// WEBSOCKET NEDEN KIRILMIYOR: bu deadline'lar hijack edilmis baglantiya da
	// yansir ve normalde uzun omurlu WebSocket'i keserdi. gorilla/websocket'in
	// Upgrade'i bunu biliyor ve hijack ettikten hemen sonra deadline'lari
	// temizliyor (server.go icinde `netConn.SetDeadline(time.Time{})`).
	// Yazma tarafinda ise her kare icin kendi deadline'imizi zaten koyuyoruz
	// (serveWS -> SetWriteDeadline). Yani WebSocket yolu bu ayarlardan
	// etkilenmiyor; korunan sey normal HTTP yolu.
	srv := &http.Server{
		Addr:    listenAddr,
		Handler: mux,

		// Asil Slowloris savunmasi bu: baslik okumasi icin ayri ve kisa bir
		// sure. Yavas govde gonderen bir istemciyi ReadTimeout keser, ama
		// baslik asamasinda takilan istemciyi yalnizca bu yakalar.
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,

		// WriteTimeout, handleSnapshot'in kendi 10sn'lik context timeout'undan
		// belirgin bicimde buyuk: once uygulama kendi hatasini duzgun bir JSON
		// olarak donsun, baglanti ancak o da olmazsa kesilsin.
		WriteTimeout: 20 * time.Second,

		// Bosta bekleyen keep-alive baglantilari toplansin.
		IdleTimeout: 120 * time.Second,

		// Varsayilan 1 MB; bu serviste hicbir mesru istek 64 KB baslik
		// gerektirmiyor.
		MaxHeaderBytes: 1 << 16,
	}

	go func() {
		slog.Info("harita hazir", "addr", listenAddr, "url", "http://localhost"+listenAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server hatasi, cikiliyor", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	slog.Info("kapanis sinyali alindi, istemci baglantilari kapatiliyor",
		"connected_clients", h.clientCount())

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()

	h.closeAll()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Warn("http kapanis hatasi", "err", err)
	}
	slog.Info("kapandi")
}
