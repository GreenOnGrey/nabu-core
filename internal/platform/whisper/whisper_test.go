package whisper

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// VOC-12: the language of the user, unless the recognizer is sure of another one.
func TestLanguage(t *testing.T) {
	for _, c := range []struct {
		name, detect string
		status       int
		want         string
	}{
		{"another language, sure", `{"detected_language":"english","language_code":"en","confidence":0.93}`, 200, "en"},
		{"another language, unsure", `{"detected_language":"english","language_code":"en","confidence":0.31}`, 200, "ru"},
		{"no confidence in the answer", `{"detected_language":"german","language_code":"de"}`, 200, "de"},
		{"detection failed", `boom`, 500, "ru"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var asked string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/detect-language") {
					w.WriteHeader(c.status)
					_, _ = w.Write([]byte(c.detect))
					return
				}
				asked = r.URL.Query().Get("language")
				_, _ = w.Write([]byte(`{"text":" привет "}`))
			}))
			defer srv.Close()
			text, err := New(srv.URL).Transcribe(context.Background(), strings.NewReader("ogg"), "v.ogg", "ru")
			if err != nil || text != "привет" || asked != c.want {
				t.Fatalf("text %q err %v language %q, want %q", text, err, asked, c.want)
			}
		})
	}
}

// VOC-17 (FTR.NAB.CHAT-0001 R22): the recognizer is checked by its health
// endpoint, which reports the readiness of the model.
func TestPingHealth(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { path = r.URL.Path }))
	defer srv.Close()
	if err := New(srv.URL).Ping(context.Background()); err != nil || path != "/health" {
		t.Fatalf("ping %v %q", err, path)
	}
}

// VOC-11: the three states of the recognizer in the settings.
func TestStatus(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer up.Close()
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(502) }))
	defer down.Close()
	for _, c := range []struct {
		name, url string
		client    *Client
		want      string
	}{
		{"not configured", "", nil, `"configured":false,"ok":false`},
		{"available", up.URL, New(up.URL), `"configured":true,"ok":true`},
		{"not answering", down.URL, New(down.URL), `"error":"whisper: 502 Bad Gateway"`},
	} {
		rec := httptest.NewRecorder()
		StatusHandler(c.url, c.client)(rec, httptest.NewRequest("GET", "/voice", nil))
		if !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("%s: %s", c.name, rec.Body.String())
		}
	}
}

// FTR.NAB.CHAT-0007 qa: STR-09. The stream of the recogniser is the lane address with the ws scheme.
func TestStreamURL(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", ""},
		{"http://asr.nabu.svc:9000", "ws://asr.nabu.svc:9000/asr/stream"},
		{"http://asr.nabu.svc:9000/", "ws://asr.nabu.svc:9000/asr/stream"},
		{"https://asr.example.org", "wss://asr.example.org/asr/stream"},
		{"::not a url::", ""},
	} {
		if got := New(c.in).StreamURL(); got != c.want {
			t.Errorf("StreamURL(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// STR-09: GET /voice names the state of dictation; without it the site records the voice the old way.
func TestStatusLanesStream(t *testing.T) {
	withStream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"engine":"whisper","model":"small","stream":{"ok":true,"engine":"gigaam","model":"v4_rnnt","languages":["en","ru"]}}`))
	}))
	defer withStream.Close()
	without := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"engine":"whisper","model":"small","stream":null}`))
	}))
	defer without.Close()

	for _, c := range []struct {
		name string
		srv  *httptest.Server
		want string
	}{
		{"dictation on", withStream, `"stream":{"configured":true,"engine":"gigaam","languages":["en","ru"],"model":"v4_rnnt","ok":true}`},
		{"dictation off", without, `"stream":{"configured":false,"languages":[]}`},
	} {
		rec := httptest.NewRecorder()
		StatusHandlerLanes(c.srv.URL, "", New(c.srv.URL), nil)(rec, httptest.NewRequest("GET", "/voice", nil))
		if !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("%s: %s", c.name, rec.Body.String())
		}
	}
}

// MET-ASR-03: the batch call has no timeout of its own; MEETING_ASR_TIMEOUT bounds it. A meeting of ten
// minutes takes longer than the two-minute backstop of a voice message, and cutting it puts it back in the
// queue for ever.
func TestLongCallOutlivesTheVoiceBackstop(t *testing.T) {
	c := New("http://asr-batch.nabu.svc:9000")
	if c.long.Timeout != 0 {
		t.Fatalf("the long client has a timeout of %s, want none", c.long.Timeout)
	}
	if c.http.Timeout == 0 {
		t.Fatal("the voice client lost its backstop")
	}
}
