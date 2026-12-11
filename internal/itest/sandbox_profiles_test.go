//go:build integration

package itest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/pkgsignals"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
	"github.com/GreenOnGrey/nabu-core/internal/sandboxprofile"
	"github.com/GreenOnGrey/nabu-core/internal/space"
)

func profilesService() *sandboxprofile.Service {
	return &sandboxprofile.Service{Pool: pool, Cfg: sandboxprofile.Config{
		Profiles:     map[string]string{"base": "ghcr.io/x/nabu-sandbox-base:v1", "documents": "ghcr.io/x/nabu-sandbox-documents:v1"},
		Defaults:     map[string]string{"personal": "documents", "group": "documents", "service": "base"},
		CustomImages: true, Prefixes: []string{"registry.local/nabu/"}, Version: "v1"}}
}

func cleanSandboxTables(t *testing.T) {
	t.Helper()
	for _, q := range []string{`DELETE FROM sandbox_assignments`, `DELETE FROM sandbox_profiles`, `DELETE FROM package_signals`,
		`DELETE FROM package_status`, `DELETE FROM package_status_log`, `DELETE FROM package_aliases WHERE NOT builtin`,
		`DELETE FROM sandbox_start_errors`} {
		if _, err := pool.Exec(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}
}

// FTR.NAB.CMN-0008 ASG-01, ASG-02, ASG-03, CUS-02, CUS-17: built-in profiles,
// defaults, assignments and custom profiles.
func TestSandboxProfiles(t *testing.T) {
	ctx := context.Background()
	cleanSandboxTables(t)
	ps := profilesService()
	if _, err := ps.SyncBuiltins(ctx); err != nil {
		t.Fatal(err)
	}
	uid := newUser(t, "profiles@example.com")
	p, err := ps.Resolve(ctx, sandboxprofile.Target{Kind: sandboxprofile.TargetPersonal, UserID: uid})
	if err != nil || p.Name != "documents" || p.Image != "ghcr.io/x/nabu-sandbox-documents:v1" {
		t.Fatalf("ASG-01: %+v %v", p, err)
	}
	if p, _ := ps.Resolve(ctx, sandboxprofile.Target{Kind: sandboxprofile.TargetService}); p.Name != "base" {
		t.Fatalf("ASG-01 service: %+v", p)
	}
	if err := ps.Create(ctx, "admin", "tools", "docker.io/library/python:3.12", ""); code(err) != "sandbox_image_registry_denied" {
		t.Fatalf("CUS-02: %v", err)
	}
	if err := ps.Create(ctx, "admin", "tools", "registry.local/nabu/tools:1", "Oracle client"); err != nil {
		t.Fatal(err)
	}
	if err := ps.Create(ctx, "admin", "tools", "registry.local/nabu/tools:2", ""); code(err) != "sandbox_profile_name_taken" {
		t.Fatalf("name taken: %v", err)
	}
	if err := ps.Assign(ctx, "admin", map[string]sandboxprofile.Assignment{"personal": {Profile: "tools"}}); code(err) != "sandbox_profile_not_ready" {
		t.Fatalf("ASG-03: %v", err)
	}
	// The probe passed (the worker's finish).
	inv, _ := json.Marshal(sandboxprofile.Manifest{Commands: []string{"sqlplus", "ffmpeg"}})
	if _, err := pool.Exec(ctx, `UPDATE sandbox_profiles SET state = 'ready', image_digest = 'sha256:abc', inventory = $1 WHERE name = 'tools'`, inv); err != nil {
		t.Fatal(err)
	}
	if err := ps.Assign(ctx, "admin", map[string]sandboxprofile.Assignment{"personal": {Profile: "tools"}}); err != nil {
		t.Fatal(err)
	}
	p, _ = ps.Resolve(ctx, sandboxprofile.Target{Kind: sandboxprofile.TargetPersonal, UserID: uid})
	if p.Name != "tools" || p.Image != "registry.local/nabu/tools@sha256:abc" {
		t.Fatalf("ASG-02: %+v", p)
	}
	if p, _ := ps.Resolve(ctx, sandboxprofile.Target{Kind: sandboxprofile.TargetGroup}); p.Name != "documents" {
		t.Fatalf("ASG-02 group untouched: %+v", p)
	}
	if err := ps.Delete(ctx, "tools"); code(err) != "sandbox_profile_in_use" {
		t.Fatalf("CUS-17: %v", err)
	}
	if err := ps.Delete(ctx, "base"); code(err) != "sandbox_profile_builtin" {
		t.Fatalf("built-in: %v", err)
	}
	// A refresh keeps the profile on its digest (R24).
	if err := ps.Refresh(ctx, "admin", "tools"); err != nil {
		t.Fatal(err)
	}
	if p, _ := ps.Resolve(ctx, sandboxprofile.Target{Kind: sandboxprofile.TargetPersonal, UserID: uid}); p.Image != "registry.local/nabu/tools@sha256:abc" {
		t.Fatalf("CUS-10: %+v", p)
	}
	m, err := ps.ManifestFor(ctx, sandboxprofile.Caller{UserID: uid})
	if err != nil || m.Description != "Oracle client" || m.Digest != "sha256:abc" {
		t.Fatalf("CUS-19: %+v %v", m, err)
	}
	u, _ := ps.AssignedTo(ctx, "documents")
	if u.Personal || !u.Group {
		t.Fatalf("assigned to %+v", u)
	}
}

// SIG-08, SIG-09, SIG-11, REQ-02, REQ-03, ADM-01, ADM-03, ADM-04, ADM-05: signals,
// statuses and the table of requests.
func TestPackageSignals(t *testing.T) {
	ctx := context.Background()
	cleanSandboxTables(t)
	ps := profilesService()
	ms, err := ps.SyncBuiltins(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The manifests of this run have no packages; give documents pandas.
	inv, _ := json.Marshal(sandboxprofile.Manifest{Python: []sandboxprofile.Package{{Name: "pandas", Version: "2.3.3"}}})
	if _, err := pool.Exec(ctx, `UPDATE sandbox_profiles SET inventory = $1 WHERE name = 'documents'`, inv); err != nil {
		t.Fatal(err)
	}
	_ = ms
	s := &pkgsignals.Service{Pool: pool, Profiles: ps}
	users := make([]uuid.UUID, 3)
	for i := range users {
		users[i] = newUser(t, "sig"+string(rune('a'+i))+"@example.com")
	}
	sig := func(subj uuid.UUID, eco, name, src string) string {
		r, err := s.Record(ctx, pkgsignals.Signal{Ecosystem: eco, Name: name, Source: src, Profile: "documents", AgentKind: "personal", Subject: subj.String()})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	// SIG-08: one signal a day.
	for i := 0; i < 50; i++ {
		sig(users[0], "python-module", "cv2", "auto")
	}
	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM package_signals WHERE name = 'cv2'`).Scan(&n)
	if n != 1 {
		t.Fatalf("SIG-08: %d", n)
	}
	// SIG-11: the agent's opencv-python and the automatic cv2 are one row.
	sig(users[1], "pypi", "Opencv_Python", "agent")
	sig(users[2], "pypi", "opencv-python", "agent")
	sig(users[0], "binary", "ffmpeg", "agent")
	rows, err := s.Table(ctx, pkgsignals.Filter{Days: 30})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Name != "opencv-python" || rows[0].Users != 3 || rows[0].BySource["auto"] != 1 || rows[0].BySource["agent"] != 2 {
		t.Fatalf("ADM-01, SIG-11: %+v", rows)
	}
	b, _ := json.Marshal(rows)
	for _, u := range users {
		if strings.Contains(string(b), u.String()) {
			t.Fatal("ADM-03: a user id in the table")
		}
	}
	// SIG-09: 20 requests of an agent a day.
	for i := 0; i < 19; i++ {
		sig(users[1], "pypi", "pkg"+string(rune('a'+i)), "agent")
	}
	if r := sig(users[1], "pypi", "one-too-many", "agent"); r != pkgsignals.ResultRateLimited {
		t.Fatalf("SIG-09: %s", r)
	}
	// REQ-02: pandas is in documents.
	if st, _ := s.StatusOf(ctx, "pypi", "pandas", "base"); st.Status != "available" || st.Profile != "documents" {
		t.Fatalf("REQ-02: %+v", st)
	}
	// ADM-04, REQ-03: a rejection needs a reason, the agent sees it.
	if err := s.SetStatus(ctx, "admin", "pypi", "opencv-python", "rejected", "", "", ""); code(err) != "sandbox_reject_note_required" {
		t.Fatalf("ADM-04: %v", err)
	}
	if err := s.SetStatus(ctx, "admin", "pypi", "opencv-python", "rejected", "", "", "too heavy"); err != nil {
		t.Fatal(err)
	}
	if st, _ := s.StatusOf(ctx, "pypi", "opencv-python", "documents"); st.Status != "rejected" || st.Note != "too heavy" {
		t.Fatalf("REQ-03: %+v", st)
	}
	// ADM-05: a profile that now has ffmpeg marks it added.
	if err := s.MarkAdded(ctx, sandboxprofile.Manifest{Name: "documents", Kind: "builtin", Version: "v2", Commands: []string{"ffmpeg"}}); err != nil {
		t.Fatal(err)
	}
	c, err := s.CardOf(ctx, "binary", "ffmpeg", 30)
	if err != nil || c.Status != "added" || c.Profile != "documents" || c.Version != "v2" || len(c.History) != 1 {
		t.Fatalf("ADM-05: %+v %v", c, err)
	}
	// ADM-13: a module mapped to a package that a profile has is added at once.
	sig(users[2], "python-module", "pandaz", "auto")
	if err := s.Map(ctx, "python-module", "pandaz", "pypi", "pandas"); err != nil {
		t.Fatal(err)
	}
	if c, err := s.CardOf(ctx, "pypi", "pandas", 30); err != nil || c.Status != "added" || c.Profile != "documents" {
		t.Fatalf("ADM-13: %+v %v", c, err)
	}
	// The tool answers an agent of a user with a sandbox.
	tool := s.Tool()
	out, err := tool.Handler(ctx, mcp.Grant{UserID: users[2]}, json.RawMessage(`{"ecosystem":"pypi","name":"pandas","reason":"tables"}`))
	if err != nil || !strings.Contains(out, `"available"`) {
		t.Fatalf("REQ-02 tool: %s %v", out, err)
	}
	if n, err := s.Purge(ctx); err != nil || n != 0 {
		t.Fatalf("purge %d %v", n, err)
	}
}

// SIG-14 (FTR.NAB.CMN-0008 R20, tech §7.10): a sandbox that could not fetch its
// working copy reports why; the reason is kept by the workspace of the caller, so
// the engine and the relay answer with it after the pod is gone.
func TestSandboxStartErrorSignal(t *testing.T) {
	ctx := context.Background()
	cleanSandboxTables(t)
	ps := profilesService()
	signer := jwt.NewSigner("https://nabu.test", key)
	s := &pkgsignals.Service{Pool: pool, Profiles: ps, Signer: signer,
		StartFailure: (&space.Sandboxes{Pool: pool}).RecordStartError} // as app.go wires it
	r := chi.NewRouter()
	s.InternalRoutes(r)
	hs := httptest.NewServer(r)
	defer hs.Close()

	send := func(tok string, reason, detail string) int {
		b, _ := json.Marshal(map[string]any{"profile": "base", "startError": map[string]any{"reason": reason, "detail": detail}})
		req, _ := http.NewRequest(http.MethodPost, hs.URL+"/internal/v1/sandbox/signals", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	failure := func(workspace string) (string, string, bool) {
		reason, detail, ok, err := (&space.RelayStore{Pool: pool}).Failure(ctx, workspace)
		if err != nil {
			t.Fatal(err)
		}
		return reason, detail, ok
	}

	// a service run: the workspace is the one of the run
	owner := newUser(t, "start-run-"+uuid.NewString()[:6]+"@example.com")
	var runID uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO runs (agent, user_id, status, input) VALUES ('memory-collector', $1, 'running', '{}') RETURNING id`, owner).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	runToken := sandboxprofile.RunToken(signer, runID.String(), time.Hour)
	if code := send(runToken, "fetch_files", "the archive of the run is gone"); code != http.StatusNoContent {
		t.Fatalf("a start failure of a run: %d", code)
	}
	if reason, detail, ok := failure("run-" + runID.String()); !ok || reason != "fetch_files" || !strings.Contains(detail, "archive") {
		t.Fatalf("a start failure of a run: %q %q %v", reason, detail, ok)
	}
	// a reason the engine does not know is not kept
	if code := send(runToken, "something-else", "x"); code != http.StatusNoContent {
		t.Fatalf("an unknown reason: %d", code)
	}
	if reason, _, _ := failure("run-" + runID.String()); reason != "fetch_files" {
		t.Fatalf("an unknown reason replaced the known one: %q", reason)
	}

	// a personal sandbox: the workspace of the user
	uid := newUser(t, "start-"+uuid.NewString()[:6]+"@example.com")
	userToken := signer.Issue(jwt.Claims{Audience: jwt.AudSandbox, Subject: "sandbox", User: uid.String()}, time.Hour)
	if code := send(userToken, "fetch_files", "the space did not answer"); code != http.StatusNoContent {
		t.Fatalf("a start failure of a sandbox: %d", code)
	}
	if reason, _, ok := failure("sandbox-" + uid.String()); !ok || reason != "fetch_files" {
		t.Fatalf("a start failure of a sandbox: %q %v", reason, ok)
	}
	// a probe of a profile checks the image, it does not report a start
	if code := send(sandboxprofile.ProbeToken(signer, "base", time.Hour), "fetch_files", "x"); code != http.StatusForbidden {
		t.Fatalf("a probe reported a start failure: %d", code)
	}
}
