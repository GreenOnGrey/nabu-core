package whisper

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// FTR.NAB.MEM-0003 R3: the batch lane answers with the text, the segments and the engine.
func TestTranscribeLong(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/asr" || r.URL.Query().Get("output") != "json" {
			t.Errorf("request %s %v", r.URL.Path, r.URL.Query())
		}
		_ = json.NewEncoder(w).Encode(Transcript{Text: "привет", Language: "ru", Engine: "gigaam", Model: "v4_rnnt",
			Segments: []Segment{{Start: 0, End: 1.5, Text: "привет"}}})
	}))
	defer srv.Close()
	tr, err := New(srv.URL).TranscribeLong(context.Background(), strings.NewReader("audio"), "m.wav", "ru")
	if err != nil {
		t.Fatal(err)
	}
	if tr.Text != "привет" || len(tr.Segments) != 1 || tr.Engine != "gigaam" || tr.Segments[0].End != 1.5 {
		t.Fatalf("%+v", tr)
	}
}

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
