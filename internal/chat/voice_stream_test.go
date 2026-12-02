package chat

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/platform/asr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// FTR.NAB.CHAT-0007 qa: STR-06, STR-07.

type fakeStream struct {
	url    string
	health *asr.Health
}

func (f fakeStream) StreamURL() string { return f.url }

func (f fakeStream) Check(context.Context) (*asr.Health, error) {
	if f.health == nil {
		return nil, errors.New("no health")
	}
	return f.health, nil
}

// recogniser is a stand-in of the stream of nabu-asr: it echoes every frame back.
func recogniser(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		for {
			typ, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if err := conn.Write(r.Context(), typ, data); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func streamServer(a *API, uid uuid.UUID) *httptest.Server {
	handler := httpx.Handler(a.voiceStream)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := &domain.Principal{UserID: uid}
		handler(w, r.WithContext(httpx.WithPrincipal(r.Context(), p)))
	}))
	return srv
}

// onStream is a stand whose recogniser serves dictation in ru and en.
func onStream(url string) fakeStream {
	return fakeStream{url: url, health: &asr.Health{OK: true, Stream: &asr.StreamHealth{
		OK: true, Engine: "gigaam", Model: "v4_rnnt", Languages: []string{"en", "ru"},
	}}}
}

func wsURL(srv *httptest.Server, path string) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http") + path
}

// STR-06: the frames of the browser reach the recogniser and its answers reach the browser.
func TestVoiceStreamProxiesFrames(t *testing.T) {
	asr := recogniser(t)
	srv := streamServer(&API{Stream: onStream(wsURL(asr, "/asr/stream"))}, uuid.New())
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL(srv, "/api/v1/voice/stream?language=ru"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")

	frame := []byte{0x01, 0x02, 0x03, 0x04}
	if err := conn.Write(ctx, websocket.MessageBinary, frame); err != nil {
		t.Fatalf("write: %v", err)
	}
	typ, got, err := conn.Read(ctx)
	if err != nil || typ != websocket.MessageBinary || string(got) != string(frame) {
		t.Fatalf("read %v %q %v", typ, got, err)
	}
}

// STR-06: the site and the API are two hosts; the origin of the site opens the dictation, another one does not.
func TestVoiceStreamChecksTheOrigin(t *testing.T) {
	asr := recogniser(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	allowed := streamServer(&API{Stream: onStream(wsURL(asr, "/asr/stream")),
		StreamOrigins: []string{"https://nabu.example.org/"}}, uuid.New())
	defer allowed.Close()
	conn, resp, err := websocket.Dial(ctx, wsURL(allowed, "/api/v1/voice/stream?language=ru"),
		&websocket.DialOptions{HTTPHeader: http.Header{"Origin": {"https://nabu.example.org"}}})
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("the site origin: status %v, err %v", resp, err)
	}
	conn.Close(websocket.StatusNormalClosure, "")

	refused := streamServer(&API{Stream: onStream(wsURL(asr, "/asr/stream")),
		StreamOrigins: []string{"https://nabu.example.org"}}, uuid.New())
	defer refused.Close()
	_, resp, err = websocket.Dial(ctx, wsURL(refused, "/api/v1/voice/stream?language=ru"),
		&websocket.DialOptions{HTTPHeader: http.Header{"Origin": {"https://other.example"}}})
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("another origin: status %v, err %v", resp, err)
	}
}

// STR-07: the dictation of a user is one at a time; the second handshake is refused before the upgrade.
func TestVoiceStreamRefusesSecondDictation(t *testing.T) {
	asr := recogniser(t)
	uid := uuid.New()
	srv := streamServer(&API{Stream: onStream(wsURL(asr, "/asr/stream"))}, uid)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL(srv, "/api/v1/voice/stream?language=ru"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "")

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/v1/voice/stream?language=ru", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429", resp.StatusCode)
	}
}

// R3: a language the dictation model does not serve is refused, and the site records the voice the old way.
func TestVoiceStreamRefusesAnotherLanguage(t *testing.T) {
	srv := streamServer(&API{Stream: onStream("ws://asr/asr/stream")}, uuid.New())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/v1/voice/stream?language=de")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status %d, want 422", resp.StatusCode)
	}
}

// R7: the audit row of a dictation carries the mark of the stream, numbers and the language, never the text.
func TestDictationArgs(t *testing.T) {
	var got map[string]any
	if err := json.Unmarshal([]byte(dictationArgs(12.5, 3200, "ru")), &got); err != nil {
		t.Fatalf("args: %v", err)
	}
	if got["stream"] != true || got["lane"] != "live" || got["seconds"] != 12.5 || got["bytes"] != float64(3200) || got["language"] != "ru" {
		t.Fatalf("args = %v", got)
	}
	if len(got) != 5 {
		t.Fatalf("args carry more than the row: %v", got)
	}
}

// R7: the end of a session is named the same way for the audit and for the metrics of the lane.
func TestClassifyStream(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, c := range []struct {
		name string
		ctx  context.Context
		err  error
		want string
	}{
		{"the user pressed stop", context.Background(), nil, streamOK},
		{"the browser went away", canceled, context.Canceled, streamClosed},
		{"the limit", context.Background(), context.DeadlineExceeded, streamTimeout},
		{"the lane is busy", context.Background(), websocket.CloseError{Code: websocket.StatusTryAgainLater, Reason: "all dictations of this replica are busy"}, streamBusy},
		{"no dictation engine", context.Background(), websocket.CloseError{Code: websocket.StatusTryAgainLater, Reason: "this deployment serves no dictation"}, streamUnavailable},
		{"the language", context.Background(), websocket.CloseError{Code: websocket.StatusPolicyViolation}, streamLanguage},
		{"a failure", context.Background(), errors.New("boom"), streamFailed},
	} {
		if got := classifyStream(c.ctx, c.err); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// STR-09: the site learns whether the stand serves dictation and in which languages; off — the composer
// records the voice as a file, as before (FTR.NAB.CHAT-0007 R3, R4).
func TestDictationState(t *testing.T) {
	on := &API{Stream: fakeStream{url: "ws://asr/asr/stream", health: &asr.Health{OK: true, Stream: &asr.StreamHealth{
		OK: true, Engine: "whisper", Model: "small", Languages: []string{"de", "en", "ru"},
	}}}}
	got := on.Dictation(context.Background())
	if !got.Enabled || len(got.Languages) != 3 {
		t.Fatalf("dictation = %+v, want enabled with three languages", got)
	}
	for _, off := range []*API{
		{Stream: nil},
		{Stream: fakeStream{url: "ws://asr/asr/stream"}},
		{Stream: fakeStream{url: "ws://asr/asr/stream", health: &asr.Health{OK: true}}},
	} {
		if state := off.Dictation(context.Background()); state.Enabled || len(state.Languages) != 0 {
			t.Fatalf("dictation = %+v, want disabled", state)
		}
	}
}

// R4: a stand without dictation refuses the stream, and the site records the voice as it does today.
func TestVoiceStreamRefusesWhenDictationIsOff(t *testing.T) {
	srv := streamServer(&API{Stream: fakeStream{url: "ws://asr/asr/stream"}}, uuid.New())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/v1/voice/stream?language=ru")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", resp.StatusCode)
	}
}
