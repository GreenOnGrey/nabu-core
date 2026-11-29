// Package whisper transcribes voice messages with a Whisper ASR web service.
package whisper

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Transcriber turns audio into text. language is the language of the user
// (en, ru, …): a hint — another language is still detected
// (FTR.NAB.CHAT-0001 R20). The caller bounds the time with ctx.
type Transcriber interface {
	Transcribe(ctx context.Context, audio io.Reader, filename, language string) (string, error)
}

// Segment is a part of a recording with its time on the tape (FTR.NAB.MEM-0003 R3).
type Segment struct {
	Start float64 `json:"start"`
	End   float64 `json:"end"`
	Text  string  `json:"text"`
}

// Transcript is the answer of the long-form recognition of a meeting: the text, the segments with timestamps and
// the engine that answered.
type Transcript struct {
	Text     string    `json:"text"`
	Segments []Segment `json:"segments"`
	Language string    `json:"language"`
	Engine   string    `json:"engine"`
	Model    string    `json:"model"`
	Duration float64   `json:"duration"`
}

// LongTranscriber recognizes a whole meeting from a stream: the batch lane of FTR.NAB.MEM-0003.
type LongTranscriber interface {
	TranscribeLong(ctx context.Context, audio io.Reader, filename, language string) (*Transcript, error)
}

// Health is the state of a lane of the recogniser.
type Health struct {
	OK     bool   `json:"ok"`
	Engine string `json:"engine"`
	Model  string `json:"model"`
	// Stream is the model of live dictation, absent when the lane serves none (FTR.NAB.CHAT-0007 R1).
	Stream *StreamHealth `json:"stream,omitempty"`
}

// StreamHealth is the dictation model of the lane: its engine, its checkpoint, its readiness and the
// languages it serves (FTR.NAB.CHAT-0007 R3).
type StreamHealth struct {
	OK        bool     `json:"ok"`
	Engine    string   `json:"engine"`
	Model     string   `json:"model"`
	Languages []string `json:"languages"`
}

// Client talks to onerahmet/openai-whisper-asr-webservice (POST /asr).
type Client struct {
	url string
	// http answers a voice message: seconds, so two minutes is a backstop of its own.
	http *http.Client
	// long answers a meeting (FTR.NAB.MEM-0003 R3): minutes of audio take tens of minutes on CPU, and the
	// caller bounds the call with MEETING_ASR_TIMEOUT; a timeout of its own would cut the meeting at two
	// minutes and put it back in the queue (v0.3.39).
	long *http.Client
}

// StreamURL is the WebSocket address of live dictation (FTR.NAB.CHAT-0007 R1): the address of the lane with
// the ws scheme and the path of the stream. Empty when the recogniser is not configured.
func (c *Client) StreamURL() string {
	if c.url == "" {
		return ""
	}
	u, err := url.Parse(c.url)
	if err != nil || u.Host == "" {
		return ""
	}
	if u.Scheme == "https" {
		u.Scheme = "wss"
	} else {
		u.Scheme = "ws"
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/asr/stream"
	u.RawQuery = ""
	return u.String()
}

// New creates a client for the service at baseURL.
func New(baseURL string) *Client {
	return &Client{
		url:  baseURL,
		http: &http.Client{Timeout: 2 * time.Minute, Transport: otelhttp.NewTransport(http.DefaultTransport)},
		long: &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)},
	}
}

// Transcribe sends the audio and returns the recognized text. The language
// of the user is used unless the recognizer is sure the speech is in another
// one (FTR.NAB.CHAT-0001 R20).
func (c *Client) Transcribe(ctx context.Context, audio io.Reader, filename, language string) (string, error) {
	if c.url == "" {
		return "", fmt.Errorf("whisper: WHISPER_URL is not configured")
	}
	data, err := io.ReadAll(audio)
	if err != nil {
		return "", err
	}
	raw, err := c.post(ctx, "/asr?"+query(c.language(ctx, data, filename, language)), data, filename)
	if err != nil {
		return "", err
	}
	var out struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		// Some versions return plain text.
		return strings.TrimSpace(string(raw)), nil
	}
	return strings.TrimSpace(out.Text), nil
}

// detectSure is the confidence from which a detected language wins over the
// language of the user.
const detectSure = 0.5

// language is the language to recognize in: the detected one when the
// recognizer is sure, otherwise the hint. A failed detection is not an error.
func (c *Client) language(ctx context.Context, data []byte, filename, hint string) string {
	raw, err := c.post(ctx, "/detect-language?encode=true", data, filename)
	if err != nil {
		return hint
	}
	var d struct {
		Code       string   `json:"language_code"`
		Confidence *float64 `json:"confidence"`
	}
	if json.Unmarshal(raw, &d) != nil || d.Code == "" || (d.Confidence != nil && *d.Confidence < detectSure) {
		return hint
	}
	return d.Code
}

// post sends the audio as the form field audio_file.
func (c *Client) post(ctx context.Context, path string, data []byte, filename string) ([]byte, error) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("audio_file", filename)
	if err != nil {
		return nil, err
	}
	if _, err := fw.Write(data); err != nil {
		return nil, err
	}
	if err := mw.Close(); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+path, &body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("whisper: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("whisper: %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	return raw, nil
}

// query is the query of /asr: transcription to JSON with decoding of the audio
// and the voice activity filter (silence is not recognized as words).
func query(language string) string {
	q := url.Values{"task": {"transcribe"}, "output": {"json"}, "encode": {"true"}, "vad_filter": {"true"}}
	if language != "" && len(language) <= 3 {
		q.Set("language", language)
	}
	return q.Encode()
}

// TranscribeLong recognizes a whole meeting from a stream (FTR.NAB.MEM-0003 R3): the audio is sent as it is read,
// the answer carries the segments with their time on the tape. The caller sets the timeout in ctx.
func (c *Client) TranscribeLong(ctx context.Context, audio io.Reader, filename, language string) (*Transcript, error) {
	if c.url == "" {
		return nil, fmt.Errorf("whisper: ASR_BATCH_URL is not configured")
	}
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		fw, err := mw.CreateFormFile("audio_file", filename)
		if err == nil {
			_, err = io.Copy(fw, audio)
		}
		if cerr := mw.Close(); err == nil {
			err = cerr
		}
		_ = pw.CloseWithError(err)
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+"/asr?"+query(language), pr)
	if err != nil {
		_ = pr.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := c.long.Do(req)
	if err != nil {
		return nil, fmt.Errorf("whisper: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("whisper: %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var out Transcript
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(&out); err != nil {
		return nil, fmt.Errorf("whisper: %w", err)
	}
	return &out, nil
}

// Check reads the health of the recogniser and the engine it runs (FTR.NAB.MEM-0003 R3, R8): the new service
// answers /healthz with the engine and the model, older images answer /health and only the status.
func (c *Client) Check(ctx context.Context) (*Health, error) {
	if c.url == "" {
		return nil, fmt.Errorf("whisper: the address is not configured")
	}
	for _, path := range []string{"/healthz", "/health"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+path, nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return nil, fmt.Errorf("whisper: %w", err)
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			if resp.StatusCode == http.StatusNotFound && path == "/healthz" {
				continue
			}
			return nil, fmt.Errorf("whisper: %s", resp.Status)
		}
		out := &Health{OK: true}
		_ = json.Unmarshal(body, out)
		out.OK = true
		return out, nil
	}
	return nil, fmt.Errorf("whisper: no health endpoint")
}

// Ping checks that the recognizer answers (FTR.NAB.CHAT-0001 R22): its health
// endpoint answers 503 while the model loads, 200 when it is ready.
func (c *Client) Ping(ctx context.Context) error {
	if c.url == "" {
		return fmt.Errorf("whisper: the address is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("whisper: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("whisper: %s", resp.Status)
	}
	return nil
}

// StatusHandler serves the state of the live lane of the recognizer for the settings of the administration
// (FTR.NAB.CHAT-0001 R22).
func StatusHandler(url string, c *Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		out := map[string]any{"configured": url != "" && c != nil, "ok": false}
		if url != "" && c != nil {
			out["url"] = url
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			if err := c.Ping(ctx); err != nil {
				out["error"] = err.Error()
			} else {
				out["ok"] = true
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}
}

// StatusHandlerLanes serves both lanes of the recogniser (FTR.NAB.MEM-0003 R3, R8): live for the voice messages and
// batch for the recordings of meetings, each with its engine and model.
func StatusHandlerLanes(liveURL, batchURL string, live, batch *Client) http.HandlerFunc {
	one := func(url string, c *Client, ctx context.Context) map[string]any {
		out := map[string]any{"configured": url != "" && c != nil, "ok": false}
		if url == "" || c == nil {
			return out
		}
		out["url"] = url
		h, err := c.Check(ctx)
		if err != nil {
			out["error"] = err.Error()
			return out
		}
		out["ok"], out["engine"], out["model"] = true, h.Engine, h.Model
		// FTR.NAB.CHAT-0007 R8: the site learns whether dictation is on, and in which languages.
		if h.Stream != nil {
			out["stream"] = map[string]any{"configured": true, "ok": h.Stream.OK,
				"engine": h.Stream.Engine, "model": h.Stream.Model, "languages": h.Stream.Languages}
		} else {
			out["stream"] = map[string]any{"configured": false, "languages": []string{}}
		}
		return out
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		liveOut := one(liveURL, live, ctx)
		batchOut := one(batchURL, batch, ctx)
		out := map[string]any{"configured": liveOut["configured"], "ok": liveOut["ok"], "live": liveOut, "batch": batchOut,
			"stream": liveOut["stream"]}
		if v, ok := liveOut["url"]; ok {
			out["url"] = v
		}
		if e, ok := liveOut["error"]; ok {
			out["error"] = e
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}
}
