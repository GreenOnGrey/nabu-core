//go:build integration

package itest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/clients"
	"github.com/GreenOnGrey/nabu-core/internal/engine"
	"github.com/GreenOnGrey/nabu-core/internal/ledger"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/kafka"
	"github.com/GreenOnGrey/nabu-core/internal/services"
)

func runServiceSetup(t *testing.T, suffix string) (*models.Service, *clients.Service, *services.Service, *clients.Created, string) {
	t.Helper()
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	signer := jwt.NewSigner("https://nabu.test", key)
	ms := &models.Service{Pool: pool, Box: box}
	conn, err := ms.Create(ctx, models.Input{Type: models.TypeOpenAICompatible, Name: "run-llm-" + suffix,
		BaseURL: "http://litellm:4000", APIKey: "sk-123456789", Models: models.Refs("gpt-x")})
	if err != nil {
		t.Fatal(err)
	}
	cs := &clients.Service{Pool: pool, Signer: signer}
	cl, err := cs.Create(ctx, clients.Input{Name: "run-client-" + suffix})
	if err != nil {
		t.Fatal(err)
	}
	agentName := "run-agent-" + suffix
	ss := &services.Service{Pool: pool, Models: ms, Signer: signer, Bus: &bus{}, Harnesses: []services.Harness{{Name: "pi"}}, PublicAPIURL: "http://api"}
	if _, err := ss.Save(ctx, nil, "", services.Config{Name: agentName,
		Model: models.Choice{ConnectionID: conn.ID, Model: "gpt-x"}, Clients: []string{cl.Name}}, true); err != nil {
		t.Fatal(err)
	}
	return ms, cs, ss, cl, agentName
}

// SVC-17: SSE of a run carries "at" with run_events.created_at for past and live events.
func TestRunEventsAt(t *testing.T) {
	ctx := context.Background()
	_, cs, ss, cl, agentName := runServiceSetup(t, strings.ReplaceAll(uuid.NewString()[:8], "-", ""))
	hub := events.NewHub()
	ss.Events = hub
	hc, err := cs.Load(ctx, cl.ID)
	if err != nil {
		t.Fatal(err)
	}
	st, err := ss.Start(ctx, hc, agentName, services.RunInput{Input: "do it"})
	if err != nil {
		t.Fatal(err)
	}
	ss.AppendEvent(ctx, st.RunID, "started", map[string]any{})
	past := time.Date(2026, 12, 18, 7, 13, 44, 123456000, time.UTC)
	if _, err := pool.Exec(ctx, `UPDATE run_events SET created_at = $2 WHERE run_id = $1 AND seq = 1`, st.RunID, past); err != nil {
		t.Fatal(err)
	}

	r := chi.NewRouter()
	ss.EventsRoute(r, hub, func(*http.Request) (uuid.UUID, bool) { return uuid.Nil, false })
	srv := httptest.NewServer(r)
	defer srv.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/client/v1/runs/"+st.RunID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+st.EventsToken)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	frame := func() (seq, typ, at string, data json.RawMessage) {
		t.Helper()
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "id: "):
				seq = line[4:]
			case strings.HasPrefix(line, "event: "):
				typ = line[7:]
			case strings.HasPrefix(line, "at: "):
				at = line[4:]
			case strings.HasPrefix(line, "data: "):
				data = json.RawMessage(line[6:])
			case line == "":
				if typ != "" {
					return seq, typ, at, data
				}
			}
		}
		t.Fatalf("the stream ended before a frame: %v", sc.Err())
		return
	}
	parseAt := func(s string) time.Time {
		t.Helper()
		tm, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatalf("at %q: %v", s, err)
		}
		return tm
	}

	seq, typ, at, _ := frame()
	if seq != "1" || typ != "started" || !parseAt(at).Equal(past) {
		t.Fatalf("past event: seq=%q type=%q at=%q", seq, typ, at)
	}
	ss.AppendEvent(ctx, st.RunID, "text_delta", map[string]any{"delta": "hi"})
	seq, typ, at, data := frame()
	if seq != "2" || typ != "text_delta" || !strings.Contains(string(data), "hi") {
		t.Fatalf("live event: seq=%q type=%q data=%s", seq, typ, data)
	}
	var created time.Time
	if err := pool.QueryRow(ctx, `SELECT created_at FROM run_events WHERE run_id = $1 AND seq = 2`, st.RunID).Scan(&created); err != nil {
		t.Fatal(err)
	}
	if !parseAt(at).Equal(created) || time.Since(created) > time.Minute {
		t.Fatalf("live event at %q, created_at %v", at, created)
	}
	ss.AppendEvent(ctx, st.RunID, "completed", map[string]any{"status": "succeeded"})
	if seq, typ, at, _ := frame(); seq != "3" || typ != "completed" || at == "" {
		t.Fatalf("completed event: seq=%q type=%q at=%q", seq, typ, at)
	}
}

// blockingRunOp is a service agent operator whose prompt waits for the
// context, used to stop a worker in the middle of a run.
type blockingRunOp struct {
	started chan struct{}
	once    sync.Once
}

func (o *blockingRunOp) Open(context.Context, agent.SessionRequest, func(context.Context) ([]byte, error)) (agent.SessionResponse, error) {
	return agent.SessionResponse{SessionID: "session"}, nil
}

func (o *blockingRunOp) Prompt(ctx context.Context, _ string, _ agent.PromptRequest, _ func(agent.Event)) error {
	o.once.Do(func() { close(o.started) })
	<-ctx.Done()
	return ctx.Err()
}

func (o *blockingRunOp) Abort(context.Context, string) error                     { return nil }
func (o *blockingRunOp) Patch(context.Context, string, agent.PatchRequest) error { return nil }
func (o *blockingRunOp) Snapshot(context.Context, string) ([]byte, error)        { return []byte(`{}`), nil }
func (o *blockingRunOp) Close(context.Context, string) error                     { return nil }
func (o *blockingRunOp) Compact(context.Context, string, string) (agent.CompactResponse, error) {
	return agent.CompactResponse{}, nil
}

// SVC-15: a worker stopped mid-run returns the run to queued and publishes a
// new Kafka message; a queued run whose wake message was lost is woken by the
// sweep.
func TestRunRequeueAndSweepWake(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	ms, cs, ss, cl, agentName := runServiceSetup(t, strings.ReplaceAll(uuid.NewString()[:8], "-", ""))
	signer := ss.Signer
	b := &bus{}
	ss.Bus = b
	hub := events.NewHub()
	ss.Events = hub
	hc, err := cs.Load(ctx, cl.ID)
	if err != nil {
		t.Fatal(err)
	}

	op := &blockingRunOp{started: make(chan struct{})}
	eng := &engine.Engine{
		Cfg:  engine.Config{TurnTimeout: time.Minute, TaskRunTimeout: time.Minute, SessionMaxAge: time.Hour},
		Pool: pool, Op: op, Models: ms,
		Catalog:  &catalog.Service{Pool: pool, Box: box, Signer: signer},
		Services: ss, Signer: signer, Events: hub, Bus: b,
		Ledger: &ledger.Ledger{Pool: pool}, S3: &mem{m: map[string][]byte{}},
	}

	st, err := ss.Start(ctx, hc, agentName, services.RunInput{Input: "stop mid-run"})
	if err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.msgs = nil
	b.mu.Unlock()
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		p, _ := json.Marshal(services.RunMessage{RunID: st.RunID})
		done <- eng.HandleRun(runCtx, nil, p)
	}()
	select {
	case <-op.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the run did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("HandleRun after cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HandleRun did not stop")
	}
	var status string
	var worker *string
	if err := pool.QueryRow(ctx, `SELECT status, worker_id FROM runs WHERE id = $1`, st.RunID).Scan(&status, &worker); err != nil {
		t.Fatal(err)
	}
	if status != "queued" || worker != nil {
		t.Fatalf("after a stopped worker: status=%s worker_id=%v", status, worker)
	}
	b.mu.Lock()
	msgs := append([]string(nil), b.msgs...)
	b.mu.Unlock()
	if len(msgs) != 1 || msgs[0] != kafka.TopicRuns+" "+`{"runId":"`+st.RunID.String()+`"}` {
		t.Fatalf("requeue wake messages: %v", msgs)
	}

	// The same run left queued without a wake message (e.g. the publish failed):
	// the sweep sends it again once the run has spent 30 seconds in the queue,
	// not merely because the run itself started long ago.
	if _, err := pool.Exec(ctx, `UPDATE runs SET started_at = now() - interval '1 minute' WHERE id = $1`, st.RunID); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.msgs = nil
	b.mu.Unlock()
	eng.SweepRuns(ctx)
	b.mu.Lock()
	msgs = append([]string(nil), b.msgs...)
	b.mu.Unlock()
	if len(msgs) != 0 {
		t.Fatalf("a freshly queued run was woken before 30 seconds: %v", msgs)
	}
	if _, err := pool.Exec(ctx, `UPDATE runs SET queued_at = now() - interval '1 minute' WHERE id = $1`, st.RunID); err != nil {
		t.Fatal(err)
	}
	eng.SweepRuns(ctx)
	b.mu.Lock()
	msgs = append([]string(nil), b.msgs...)
	b.mu.Unlock()
	if len(msgs) != 1 || !strings.Contains(msgs[0], st.RunID.String()) {
		t.Fatalf("sweep wake messages: %v", msgs)
	}
}
