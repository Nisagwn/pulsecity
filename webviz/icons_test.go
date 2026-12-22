package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestServeIcon(t *testing.T) {
	cases := []struct {
		path        string
		status      int
		contentType string
	}{
		{"/favicon.ico", http.StatusOK, "image/x-icon"},
		{"/icons/logo.png", http.StatusOK, "image/png"},
		{"/icons/icon-192.png", http.StatusOK, "image/png"},
		{"/icons/apple-touch-icon.png", http.StatusOK, "image/png"},
		{"/icons/yok.png", http.StatusNotFound, ""},
		{"/icons/", http.StatusNotFound, ""},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		serveIcon(rec, httptest.NewRequest(http.MethodGet, c.path, nil))
		if rec.Code != c.status {
			t.Errorf("%s: durum %d, %d olmaliydi", c.path, rec.Code, c.status)
		}
		if c.contentType != "" && rec.Header().Get("Content-Type") != c.contentType {
			t.Errorf("%s: Content-Type %q, %q olmaliydi", c.path, rec.Header().Get("Content-Type"), c.contentType)
		}
	}
}
