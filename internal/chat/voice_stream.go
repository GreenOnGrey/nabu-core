// Live dictation of the site (FTR.NAB.CHAT-0007 R1, A1, A7): the browser sends PCM over a WebSocket to the
// api, which proxies it to the recogniser and audits the session. Voice messages of messengers and meetings
// keep their own paths (R5, R6).
package chat

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/ledger"
	"github.com/GreenOnGrey/nabu-core/internal/platform/asr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// StreamClient opens live dictation at the recogniser: its base address becomes the WebSocket address of
// the stream, and the health of the recogniser names the engine, the model and the languages. An empty
// address means the deployment serves no dictation (FTR.NAB.CHAT-0007 R4).
type StreamClient interface {
	StreamURL() string
	Check(ctx context.Context) (*asr.Health, error)
}

// Dictation is what the site learns about live dictation (FTR.NAB.CHAT-0007 R3, R4): whether the stand
// serves it and in which languages. Disabled — the composer records the voice as a file, as before.
type Dictation struct {
	Enabled   bool     `json:"enabled"`
	Languages []string `json:"languages"`
}

// dictation is the last answer of the recogniser: a page asks for it on every load, and the admin asks
// never; a health check per page would be a request per page for a value that changes on a deploy.
func (a *API) dictation(ctx context.Context) Dictation {
	if a.Stream == nil {
		return Dictation{Languages: []string{}}
	}
	a.dictationMu.Lock()
	defer a.dictationMu.Unlock()
	if time.Since(a.dictationAt) < dictationTTL {
		return a.dictationState
	}
	out := Dictation{Languages: []string{}}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	h, err := a.Stream.Check(ctx)
	if err == nil && h != nil && h.Stream != nil && h.Stream.OK {
		out.Enabled = true
		out.Languages = append(out.Languages, h.Stream.Languages...)
		if len(out.Languages) == 0 {
			out.Languages = []string{"ru", "en"}
		}
	}
	a.dictationState, a.dictationAt = out, time.Now()
	return out
}

// Dictation is the state of live dictation for the public config of the site (R3, R4).
func (a *API) Dictation(ctx context.Context) Dictation { return a.dictation(ctx) }

// The limits of one dictation: a frame is 100 ms of PCM, and a larger one is a client that lost the plot.
const (
	streamFrameLimit = 1 << 20
	streamDefaultMax = 5 * time.Minute
	// dictationTTL: the answer of the recogniser about its dictation lives this long.
	dictationTTL = 30 * time.Second
)

// The outcomes of a session: the result of the audit row and the class of a failure (R7).
const (
	streamOK          = "ok"
	streamClosed      = "closed"
	streamTimeout     = "timeout"
	streamUnavailable = "stream_unavailable"
	streamBusy        = "stream_busy"
	streamLanguage    = "language_unsupported"
	streamFailed      = "recognition_failed"
)

// streamInFlight counts the dictations of each user: one at a time, the second one is refused (R10).
type streamInFlight struct {
	mu sync.Mutex
	on map[uuid.UUID]struct{}
}

func (s *streamInFlight) take(uid uuid.UUID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, busy := s.on[uid]; busy {
		return false
	}
	if s.on == nil {
		s.on = map[uuid.UUID]struct{}{}
	}
	s.on[uid] = struct{}{}
	return true
}

func (s *streamInFlight) release(uid uuid.UUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.on, uid)
}

// voiceStream serves GET /api/v1/voice/stream: it accepts the WebSocket of the site, dials the stream
// of the recogniser and moves frames in both directions without touching them. The contract is
// tech/nabu-core.openapi.yaml of FTR.NAB.CHAT-0007.
func (a *API) voiceStream(w http.ResponseWriter, r *http.Request) error {
	p, err := httpx.MustPrincipal(r)
	if err != nil {
		return err
	}
	target := ""
	if a.Stream != nil {
		target = a.Stream.StreamURL()
	}
	if target == "" {
		return apperr.Unavailable(streamUnavailable, "live dictation is not configured")
	}
	state := a.dictation(r.Context())
	if !state.Enabled {
		return apperr.Unavailable(streamUnavailable, "live dictation is not configured")
	}
	lang := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("language")))
	if lang == "" && a.Users != nil {
		lang = a.Users.Language(r.Context(), p.UserID)
	}
	if lang != "" && len(state.Languages) > 0 && !slices.Contains(state.Languages, lang) {
		// The dictation engine does not serve the language: the site records the voice of R20 instead.
		return apperr.Unprocessable(streamLanguage, "live dictation does not serve the language")
	}
	if !a.voiceStreaming.take(p.UserID) {
		return apperr.New(http.StatusTooManyRequests, streamBusy, "a dictation of the user is already running")
	}
	defer a.voiceStreaming.release(p.UserID)

	// FTR.NAB.CHAT-0007 R1: the site and the API are two hosts; the library refuses an Origin that is not
	// the request host, so the origins of the site (CORS_ALLOWED_ORIGINS) are the patterns it allows.
	opts := &websocket.AcceptOptions{}
	for _, origin := range a.StreamOrigins {
		if origin = strings.TrimRight(origin, "/"); origin != "" {
			opts.OriginPatterns = append(opts.OriginPatterns, origin)
		}
	}
	client, err := websocket.Accept(w, r, opts)
	if err != nil {
		// Accept answered the handshake; there is nothing left to say on this connection.
		return nil
	}
	client.SetReadLimit(streamFrameLimit)

	started := time.Now()
	ctx := r.Context()
	asr, resp, err := websocket.Dial(ctx, target+"?language="+url.QueryEscape(lang), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		// The recogniser is down: the site records the voice the old way instead (R4).
		_ = client.Close(websocket.StatusTryAgainLater, streamUnavailable)
		a.auditDictation(ctx, p.UserID, 0, 0, lang, streamUnavailable)
		return nil
	}
	asr.SetReadLimit(streamFrameLimit)

	limit := time.Duration(a.MaxVoiceSeconds) * time.Second
	if limit <= 0 {
		limit = streamDefaultMax
	}
	sctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	var size int64
	g, gctx := errgroup.WithContext(sctx)
	g.Go(func() error {
		for {
			typ, data, err := client.Read(gctx)
			if err != nil {
				return err
			}
			if typ == websocket.MessageBinary {
				size += int64(len(data))
			}
			if err := asr.Write(gctx, typ, data); err != nil {
				return err
			}
		}
	})
	g.Go(func() error {
		for {
			typ, data, err := asr.Read(gctx)
			if err != nil {
				return err
			}
			if err := client.Write(gctx, typ, data); err != nil {
				return err
			}
		}
	})
	result := classifyStream(ctx, g.Wait())

	_ = asr.Close(websocket.StatusNormalClosure, "")
	_ = client.Close(websocket.StatusNormalClosure, "")
	a.auditDictation(ctx, p.UserID, time.Since(started).Seconds(), size, lang, result)
	return nil
}

// classifyStream names the end of a session: a session the user ended, a timeout, a refusal of the
// recogniser or a failure (FTR.NAB.CHAT-0007 R7).
func classifyStream(ctx context.Context, err error) string {
	if err == nil {
		return streamOK
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return streamTimeout
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) {
		return streamClosed
	}
	var closeErr websocket.CloseError
	if errors.As(err, &closeErr) {
		switch closeErr.Code {
		case websocket.StatusNormalClosure, websocket.StatusGoingAway:
			return streamClosed
		case websocket.StatusPolicyViolation:
			return streamLanguage
		case websocket.StatusTryAgainLater:
			if strings.Contains(closeErr.Reason, "busy") {
				return streamBusy
			}
			return streamUnavailable
		}
	}
	return streamFailed
}

// dictationArgs is the body of the audit row of a session: numbers and a language, never the audio or the
// text (FTR.NAB.CHAT-0007 R7).
func dictationArgs(seconds float64, size int64, lang string) string {
	args, _ := json.Marshal(map[string]any{
		"stream": true, "lane": "live", "seconds": seconds, "bytes": size, "language": lang,
	})
	return string(args)
}

// auditDictation writes the row of one dictation through the ledger of recognitions (R7): the same journal
// and the same columns as a voice message, with the mark of the stream.
func (a *API) auditDictation(ctx context.Context, uid uuid.UUID, audioSeconds float64, size int64, lang, result string) {
	if a.Ledger == nil {
		return
	}
	e := ledger.Entry{AgentKind: "personal", Agent: "nabu", UserID: &uid, Channel: "web", Tool: "asr.voice", Result: "ok"}
	if result != streamOK && result != streamClosed {
		class := result
		e.Result, e.Error = "error", &class
	}
	a.Ledger.Audit(ctx, e, dictationArgs(audioSeconds, size, lang), nil)
}
