package asr

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// FTR.NAB.MEM-0003 R3, R8: the health of the new service names the engine and the model.
func TestCheckHealthz(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(Health{OK: true, Engine: "whisper", Model: "large-v3-turbo"})
	}))
	defer srv.Close()
	h, err := New(srv.URL).Check(context.Background())
	if err != nil || !h.OK || h.Engine != "whisper" || h.Model != "large-v3-turbo" {
		t.Fatalf("%+v %v", h, err)
	}
}
