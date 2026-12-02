package chat

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
)

// FTR.NAB.CHAT-0007 qa: STR-06.

// STR-06: the route of the live dictation is flat under /api/v1, next to /transcribe and the other routes of
// the chat API. The tests of voice_stream_test.go mount the handler on a bare mux, so they answer on any path;
// here the routes of the chat API are mounted on a router the way internal/app/app.go mounts them, and the
// path the site opens is what is checked.
func TestVoiceStreamRouteIsFlat(t *testing.T) {
	a := &API{Stream: onStream("ws://asr/asr/stream")}
	r := chi.NewRouter()
	r.Route("/api/v1", func(rr chi.Router) { a.Routes(rr, true) })
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	status := func(path string) int {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("get %s: %v", path, err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}

	// Without a session the handler answers 401 before the upgrade (in the app the auth middleware goes first).
	if got := status("/api/v1/voice/stream?language=ru"); got != http.StatusUnauthorized {
		t.Fatalf("GET /api/v1/voice/stream: %d, want 401", got)
	}
	// There is no /chat namespace in the API of Nabu.
	if got := status("/api/v1/chat/voice/stream?language=ru"); got != http.StatusNotFound {
		t.Fatalf("GET /api/v1/chat/voice/stream: %d, want 404", got)
	}
}
