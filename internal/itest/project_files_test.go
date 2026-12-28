//go:build integration

package itest

// FTR.NAB.PRJ-0001 R8: project file changes carry the size of the current
// revision and plugin Space sections can label their top-level entries.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/space"
)

func TestProjectFileChangesAndSpaceEntryLabels(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "prj-files-"+uuid.NewString()[:8]+"@x.org")
	pid := uuid.New()
	entryID := uuid.New()
	revID := uuid.New()
	fullPath := ".projects/" + pid.String() + "/a.txt"
	if _, err := pool.Exec(ctx, `INSERT INTO space_file_entries (id, user_id, project_id, path, path_key, origin, readonly_for_agent)
		VALUES ($1, $2, $3, $4, $5, 'cloud', false)`, entryID, uid, pid, fullPath, strings.ToLower(fullPath)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO space_file_revisions (id, entry_id, blob_key, size, sha256, created_by)
		VALUES ($1, $2, 'test/blob', 42, decode('0000000000000000000000000000000000000000000000000000000000000000', 'hex'), 'web')`, revID, entryID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE space_file_entries SET current_revision_id = $1, readonly_for_agent = true, updated_at = now() WHERE id = $2`, revID, entryID); err != nil {
		t.Fatal(err)
	}

	signer := jwt.NewSigner("https://n", key)
	sp := &space.Service{Pool: pool, S3: &mem{m: map[string][]byte{}}, Signer: signer, Quota: 1 << 20, MaxFile: 1 << 20}
	router := chi.NewRouter()
	router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(httpx.WithPrincipal(r.Context(), &domain.Principal{UserID: uid})))
		})
	})
	router.Route("/api/v1", func(r chi.Router) { sp.ProjectFileRoutes(r) })
	srv := httptest.NewServer(router)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/v1/project-files/" + pid.String() + "/changes?cursor=")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("changes status = %d", resp.StatusCode)
	}
	var changes struct {
		Items []struct {
			Path string `json:"path"`
			Size int64  `json:"size"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&changes); err != nil {
		t.Fatal(err)
	}
	if len(changes.Items) != 1 || changes.Items[0].Path != "a.txt" || changes.Items[0].Size != 42 {
		t.Fatalf("changes = %+v", changes)
	}

	if _, err := sp.Put(ctx, uid, fullPath, strings.NewReader("hello"), 5, "system"); err != nil {
		t.Fatal(err)
	}
	manifest, err := sp.Manifest(ctx, uid)
	if err != nil || len(manifest) != 1 || !manifest[0].ReadOnly {
		t.Fatalf("manifest = %+v, err=%v", manifest, err)
	}
	internalRouter := chi.NewRouter()
	sp.InternalRoutes(internalRouter)
	internalSrv := httptest.NewServer(internalRouter)
	defer internalSrv.Close()
	sboxToken := signer.Issue(jwt.Claims{Audience: jwt.AudSandbox, Subject: "sandbox", User: uid.String()}, time.Hour)
	doInternal := func(method, path string) int {
		req, _ := http.NewRequest(method, internalSrv.URL+path, strings.NewReader("changed"))
		req.Header.Set("Authorization", "Bearer "+sboxToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if status := doInternal(http.MethodPut, "/internal/v1/spaces/"+uid.String()+"/objects?path="+fullPath); status != http.StatusForbidden {
		t.Fatalf("read-only project PUT = %d", status)
	}
	if status := doInternal(http.MethodDelete, "/internal/v1/spaces/"+uid.String()+"/objects?path="+fullPath); status != http.StatusForbidden {
		t.Fatalf("read-only project DELETE = %d", status)
	}
	sp.ExtraSectionsForUser = func(context.Context, uuid.UUID) []space.SectionDef {
		return []space.SectionDef{{Key: "projects", Root: ".projects", LabelKey: "space.blocks.projects", ReadOnly: true, EntryLabels: "/internal/v1/projects/names"}}
	}
	sp.ExtraSectionEntryLabels = func(_ context.Context, _ uuid.UUID, section string, entries []string) map[string]string {
		if section != "projects" || len(entries) == 0 {
			return nil
		}
		return map[string]string{entries[0]: "Квартальный отчёт"}
	}
	items, err := sp.Tree(ctx, uid, "projects", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Name != pid.String() || items[0].Label != "Квартальный отчёт" {
		t.Fatalf("tree = %+v", items)
	}
}

// FTR.NAB.PRJ-0001 R8–R11, R14 (qa PRJ-80): the sandbox uploads and deletes
// a project file through /objects; the entry and revision must follow so
// /changes and the browser sync see the agent's change.
func TestSandboxProjectObjectsUpdateRevisions(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "prj-agent-"+uuid.NewString()[:8]+"@x.org")
	pid := uuid.New()
	fullPath := ".projects/" + pid.String() + "/nested/weather.txt"
	signer := jwt.NewSigner("https://n", key)
	sp := &space.Service{Pool: pool, S3: &mem{m: map[string][]byte{}}, Signer: signer, Quota: 1 << 20, MaxFile: 1 << 20}
	internal := chi.NewRouter()
	sp.InternalRoutes(internal)
	internalSrv := httptest.NewServer(internal)
	defer internalSrv.Close()
	sboxToken := signer.Issue(jwt.Claims{Audience: jwt.AudSandbox, Subject: "sandbox", User: uid.String()}, time.Hour)
	doObject := func(method, body string) int {
		t.Helper()
		req, _ := http.NewRequest(method, internalSrv.URL+"/internal/v1/spaces/"+uid.String()+"/objects?path="+url.QueryEscape(fullPath), strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+sboxToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if status := doObject(http.MethodPut, "sunny"); status != http.StatusOK {
		t.Fatalf("agent project PUT = %d", status)
	}
	var entryID uuid.UUID
	var revID *uuid.UUID
	var origin string
	var readOnly bool
	if err := pool.QueryRow(ctx, `SELECT id, current_revision_id, origin, readonly_for_agent FROM space_file_entries
		WHERE user_id = $1 AND path_key = $2`, uid, strings.ToLower(fullPath)).Scan(&entryID, &revID, &origin, &readOnly); err != nil {
		t.Fatal(err)
	}
	if revID == nil || origin != "cloud" || readOnly {
		t.Fatalf("entry after agent write: rev=%v origin=%s readOnly=%v", revID, origin, readOnly)
	}
	var size int64
	var createdBy string
	if err := pool.QueryRow(ctx, `SELECT size, created_by FROM space_file_revisions WHERE id = $1`, *revID).Scan(&size, &createdBy); err != nil {
		t.Fatal(err)
	}
	if size != 5 || createdBy != "agent" {
		t.Fatalf("revision after agent write: size=%d by=%s", size, createdBy)
	}

	api := chi.NewRouter()
	api.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(httpx.WithPrincipal(r.Context(), &domain.Principal{UserID: uid})))
		})
	})
	api.Route("/api/v1", func(r chi.Router) { sp.ProjectFileRoutes(r) })
	apiSrv := httptest.NewServer(api)
	defer apiSrv.Close()
	changesOf := func() []struct {
		Path              string     `json:"path"`
		Size              int64      `json:"size"`
		CurrentRevisionID *uuid.UUID `json:"currentRevisionId"`
		Deleted           bool       `json:"deleted"`
	} {
		t.Helper()
		resp, err := http.Get(apiSrv.URL + "/api/v1/project-files/" + pid.String() + "/changes?cursor=")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var page struct {
			Items []struct {
				Path              string     `json:"path"`
				Size              int64      `json:"size"`
				CurrentRevisionID *uuid.UUID `json:"currentRevisionId"`
				Deleted           bool       `json:"deleted"`
			} `json:"items"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
			t.Fatal(err)
		}
		return page.Items
	}
	items := changesOf()
	if len(items) != 1 || items[0].Path != "nested/weather.txt" || items[0].Size != 5 || items[0].Deleted ||
		items[0].CurrentRevisionID == nil || *items[0].CurrentRevisionID != *revID {
		t.Fatalf("changes after agent write = %+v", items)
	}

	if status := doObject(http.MethodPut, "sunny day"); status != http.StatusOK {
		t.Fatalf("agent project update = %d", status)
	}
	items = changesOf()
	if len(items) != 1 || items[0].Size != 9 || items[0].Deleted || items[0].CurrentRevisionID == nil || *items[0].CurrentRevisionID == *revID {
		t.Fatalf("changes after agent update = %+v", items)
	}
	firstRev := *revID
	secondRev := *items[0].CurrentRevisionID
	if status := doObject(http.MethodDelete, ""); status != http.StatusNoContent {
		t.Fatalf("agent project DELETE = %d", status)
	}
	items = changesOf()
	if len(items) != 1 || !items[0].Deleted || items[0].CurrentRevisionID == nil || *items[0].CurrentRevisionID != secondRev {
		t.Fatalf("changes after agent delete = %+v", items)
	}
	if firstRev == secondRev {
		t.Fatal("update did not create a new revision")
	}
	var deletedAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT deleted_at FROM space_file_entries WHERE id = $1`, entryID).Scan(&deletedAt); err != nil || deletedAt == nil {
		t.Fatalf("entry tombstone: %v err=%v", deletedAt, err)
	}
}
