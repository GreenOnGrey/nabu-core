//go:build integration

package itest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/channels"
	"github.com/GreenOnGrey/nabu-core/internal/chat"
	"github.com/GreenOnGrey/nabu-core/internal/clients"
	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/groups"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/services"
	"github.com/GreenOnGrey/nabu-core/internal/tasks"
)

// LIT-01, LIT-02, LIT-04, LIT-07 (FTR.NAB.CMN-0012 R1, R2): the connection
// flag reaches the Pi session request, a personal turn carries the user email
// only when the flag is on, and an email change reopens the session.
func TestIdentityHeadersPersonal(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	uid := newUser(t, "lit-"+uuid.NewString()[:6]+"@x.org")
	email := "lit-owner-" + uuid.NewString()[:6] + "@x.org"
	if _, err := pool.Exec(ctx, `UPDATE users SET email=$2 WHERE id=$1`, uid, email); err != nil {
		t.Fatal(err)
	}
	yes := true
	if _, err := r.ms.Update(ctx, r.text.ID, models.Patch{IdentityHeaders: &yes}); err != nil {
		t.Fatal(err)
	}
	conn, err := r.ms.Get(ctx, r.text.ID)
	if err != nil || !conn.IdentityHeaders {
		t.Fatalf("identityHeaders not saved: %+v %v", conn, err)
	}
	if _, err := r.api.Post(ctx, uid, nil, "привет", domain.ChannelWeb, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	r.drain()
	r.op.mu.Lock()
	first := r.op.opened[len(r.op.opened)-1]
	r.op.mu.Unlock()
	if !first.Model.SendUserEmail || first.LLMUserEmail != email {
		t.Fatalf("personal request: send=%v email=%q", first.Model.SendUserEmail, first.LLMUserEmail)
	}

	newEmail := "lit-new-" + uuid.NewString()[:6] + "@x.org"
	if _, err := pool.Exec(ctx, `UPDATE users SET email=$2 WHERE id=$1`, uid, newEmail); err != nil {
		t.Fatal(err)
	}
	if _, err := r.api.Post(ctx, uid, nil, "ещё", domain.ChannelWeb, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	r.drain()
	r.op.mu.Lock()
	second := r.op.opened[len(r.op.opened)-1]
	n := len(r.op.opened)
	r.op.mu.Unlock()
	if second.LLMUserEmail != newEmail || n < 2 {
		t.Fatalf("after email change: email=%q opened=%d", second.LLMUserEmail, n)
	}
}

// TAG-01 (FTR.NAB.CMN-0012 R6): GET /api/v1/me returns the group memberships
// of the user in display order.
func TestProfileGroupsMe(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	uid := newUser(t, "tag-"+uuid.NewString()[:6]+"@x.org")
	// create predictable names for assertions
	var g1, g2 uuid.UUID
	name1 := "Buh" + uuid.NewString()[:5]
	name2 := "Yur" + uuid.NewString()[:5]
	if err := pool.QueryRow(ctx, `INSERT INTO user_groups (name, position) VALUES ($1, 10) RETURNING id`, name1).Scan(&g1); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO user_groups (name, position) VALUES ($1, 5) RETURNING id`, name2).Scan(&g2); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO user_group_members (group_id, user_id) VALUES ($1,$3), ($2,$3)`, g1, g2, uid); err != nil {
		t.Fatal(err)
	}
	router := chi.NewRouter()
	router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			next.ServeHTTP(w, req.WithContext(httpx.WithPrincipal(req.Context(), &domain.Principal{UserID: uid})))
		})
	})
	router.Route("/api/v1", func(rr chi.Router) { r.api.Routes(rr, true) })
	srv := httptest.NewServer(router)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/v1/me")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /me: %s", resp.Status)
	}
	var me chat.Me
	if err := json.NewDecoder(resp.Body).Decode(&me); err != nil {
		t.Fatal(err)
	}
	if len(me.Groups) < 2 || me.Groups[0].Name != name2 || me.Groups[1].Name != name1 {
		t.Fatalf("groups order: %+v", me.Groups)
	}
	// TAG-04: a new membership is visible on the next GET /me without sign-in again
	var g3 uuid.UUID
	name3 := "New" + uuid.NewString()[:5]
	if err := pool.QueryRow(ctx, `INSERT INTO user_groups (name, position) VALUES ($1, 1) RETURNING id`, name3).Scan(&g3); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO user_group_members (group_id, user_id) VALUES ($1,$2)`, g3, uid); err != nil {
		t.Fatal(err)
	}
	resp2, err := http.Get(srv.URL + "/api/v1/me")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	var me2 chat.Me
	if err := json.NewDecoder(resp2.Body).Decode(&me2); err != nil {
		t.Fatal(err)
	}
	if len(me2.Groups) != 3 || me2.Groups[0].Name != name3 {
		t.Fatalf("new membership not visible: %+v", me2.Groups)
	}
}

// LIT-10 (FTR.NAB.CMN-0012 R3): a service run carries the initiator email in
// its Pi session request; a run without initiator carries none.
func TestIdentityHeadersServiceRun(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	signer := jwt.NewSigner("https://nabu.test", key)
	yes := true
	if _, err := r.ms.Update(ctx, r.text.ID, models.Patch{IdentityHeaders: &yes}); err != nil {
		t.Fatal(err)
	}
	cs := &clients.Service{Pool: pool, Signer: signer}
	cl, err := cs.Create(ctx, clients.Input{Name: "lit-client-" + uuid.NewString()[:6]})
	if err != nil {
		t.Fatal(err)
	}
	svcSvc := &services.Service{Pool: pool, Models: r.ms, Signer: signer, Bus: r.bus, Harnesses: []services.Harness{{Name: "pi"}}}
	r.eng.Services = svcSvc
	agentName := "lit-agent-" + uuid.NewString()[:6]
	if _, err := svcSvc.Save(ctx, nil, "", services.Config{Name: agentName, Instructions: "Summarize.",
		Model: models.Choice{ConnectionID: r.text.ID, Model: "text-1"}, Clients: []string{cl.Name}}, true); err != nil {
		t.Fatal(err)
	}
	hc, err := cs.Load(ctx, cl.ID)
	if err != nil {
		t.Fatal(err)
	}
	started, err := svcSvc.Start(ctx, hc, agentName, services.RunInput{Input: "invoice 42", Initiator: "d.director@corp.ru"})
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(services.RunMessage{RunID: started.RunID})
	if err := r.eng.HandleRun(ctx, nil, payload); err != nil {
		t.Fatal(err)
	}
	r.op.mu.Lock()
	last := r.op.opened[len(r.op.opened)-1]
	r.op.mu.Unlock()
	if last.LLMUserEmail != "d.director@corp.ru" || !last.Model.SendUserEmail {
		t.Fatalf("service request: send=%v email=%q", last.Model.SendUserEmail, last.LLMUserEmail)
	}
	started2, err := svcSvc.Start(ctx, hc, agentName, services.RunInput{Input: "no initiator"})
	if err != nil {
		t.Fatal(err)
	}
	payload2, _ := json.Marshal(services.RunMessage{RunID: started2.RunID})
	if err := r.eng.HandleRun(ctx, nil, payload2); err != nil {
		t.Fatal(err)
	}
	r.op.mu.Lock()
	last2 := r.op.opened[len(r.op.opened)-1]
	r.op.mu.Unlock()
	if last2.LLMUserEmail != "" {
		t.Fatalf("service request without initiator: %q", last2.LLMUserEmail)
	}
}

// LIT-05, LIT-09 (FTR.NAB.CMN-0012 R2, R3): a task run carries its owner's
// email; a group agent carries the owner's email rather than the group user's.
func TestIdentityHeadersTaskAndGroup(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	yes := true
	if _, err := r.ms.Update(ctx, r.text.ID, models.Patch{IdentityHeaders: &yes}); err != nil {
		t.Fatal(err)
	}
	uid := newUser(t, "lit-task-"+uuid.NewString()[:6]+"@x.org")
	email := "lit-task-owner-" + uuid.NewString()[:6] + "@x.org"
	if _, err := pool.Exec(ctx, `UPDATE users SET email=$2 WHERE id=$1`, uid, email); err != nil {
		t.Fatal(err)
	}
	ts := &tasks.Service{Pool: pool, Events: r.ev, Bus: r.bus, Rules: tasks.Rules{MinInterval: 15 * time.Minute, MaxActive: 20},
		Catchup: time.Hour, Tick: time.Second, MaxFailures: 3, DefaultTimezone: "UTC"}
	r.eng.Tasks = ts
	r.eng.Cfg.TaskRunTimeout = time.Minute
	in := tasks.CreateInput{Title: "Tea", Instruction: "say tea"}
	in.Schedule.Once = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	tk, err := ts.Create(ctx, uid, in, "web", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, `UPDATE scheduled_tasks SET next_run_at = now() - interval '1 minute' WHERE id = $1`, tk.ID)
	if n, err := ts.Due(ctx); err != nil || n != 1 {
		t.Fatalf("due %d %v", n, err)
	}
	var runID uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT id FROM task_runs WHERE task_id = $1`, tk.ID).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(tasks.RunMessage{RunID: runID, TaskID: tk.ID, UserID: uid})
	if err := r.eng.HandleTaskRun(ctx, nil, payload); err != nil {
		t.Fatal(err)
	}
	r.op.mu.Lock()
	taskReq := r.op.opened[len(r.op.opened)-1]
	r.op.mu.Unlock()
	if taskReq.LLMUserEmail != email {
		t.Fatalf("task request email: %q", taskReq.LLMUserEmail)
	}

	// group agent: the request carries the owner's email, not the technical user email
	r.eng.Groups = &groups.Service{Pool: pool, Users: repo()}
	var data uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO users (email, created_via) VALUES ($1, 'group') RETURNING id`, "grp-"+uuid.NewString()[:6]+"@groups.nabu").Scan(&data); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO group_agents (channel, external_chat_id, owner_id, data_user_id, skills) VALUES ('telegram', $1, $2, $3, '{}')`,
		"-100"+uuid.NewString()[:8], uid, data); err != nil {
		t.Fatal(err)
	}
	if err := r.api.Receive(ctx, channels.Inbound{UserID: data, Channel: domain.ChannelTelegram, Text: "group hi"}); err != nil {
		t.Fatal(err)
	}
	r.drain()
	r.op.mu.Lock()
	groupReq := r.op.opened[len(r.op.opened)-1]
	r.op.mu.Unlock()
	if groupReq.LLMUserEmail != email {
		t.Fatalf("group request email: %q", groupReq.LLMUserEmail)
	}
}
