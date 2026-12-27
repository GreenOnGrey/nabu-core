//go:build integration

package itest

// FTR.NAB.PRJ-0001 R8: project file changes carry the size of the current
// revision and plugin Space sections can label their top-level entries.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
	if _, err := pool.Exec(ctx, `UPDATE space_file_entries SET current_revision_id = $1, updated_at = now() WHERE id = $2`, revID, entryID); err != nil {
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
