//go:build integration

package itest

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/space"
)

// newContext creates a published context item.
func newContext(t *testing.T, cat *catalog.Service, name string, meta *catalog.ContextMeta) *catalog.Item {
	t.Helper()
	ctx := context.Background()
	published := true
	it, err := cat.Save(ctx, nil, catalog.Input{Type: "context", Name: name + "-" + uuid.NewString()[:8],
		Source: &catalog.Source{Kind: "git", Repo: "https://git.example/team/context.git"}, Context: meta, Published: &published})
	if err != nil {
		t.Fatalf("context item: %v", err)
	}
	return it
}

// FTR.NAB.CMN-0011 qa CTX-32: the short address of a context repository is
// stored as the full one — the clone, the display and the snapshot see one form.
func TestContextShortRepoAddress(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	cat := &catalog.Service{Pool: pool, Box: box}
	for repo, want := range map[string]string{
		"owner/name":                 "https://github.com/owner/name",
		"gitlab.company/dwh/ai-main": "https://gitlab.company/dwh/ai-main",
		"https://gitlab.company/x/y": "https://gitlab.company/x/y",
	} {
		it, err := cat.Save(ctx, nil, catalog.Input{Type: "context", Name: "ctx-" + uuid.NewString()[:8],
			Source: &catalog.Source{Kind: "git", Repo: repo}})
		if err != nil {
			t.Fatalf("%s: %v", repo, err)
		}
		if it.Source.Repo != want {
			t.Fatalf("%s: the item keeps %s, want %s", repo, it.Source.Repo, want)
		}
		var stored string
		if err := pool.QueryRow(ctx, `SELECT source->>'repo' FROM catalog_items WHERE id = $1`, it.ID).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if stored != want {
			t.Fatalf("%s: the database keeps %s, want %s", repo, stored, want)
		}
	}
}

// FTR.NAB.CMN-0011 qa CTX-19, CTX-20: one context per user; the second connection
// is refused, the replacement keeps one row, and the database holds the invariant.
func TestContextConnectSingle(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	cat := &catalog.Service{Pool: pool, Box: box}
	first := newContext(t, cat, "ctx-first", nil)
	second := newContext(t, cat, "ctx-second", nil)
	uid := newUser(t, "ctx-"+uuid.NewString()[:8]+"@x.org")

	if _, err := cat.Connect(ctx, uid, first.ID, "", false); err != nil {
		t.Fatalf("the first context: %v", err)
	}
	_, err := cat.Connect(ctx, uid, second.ID, "", false)
	if !hasCode(err, "context_exists") {
		t.Fatalf("the second context must be refused, got %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM user_connections WHERE user_id = $1 AND item_type = 'context'`, uid).Scan(&n); err != nil || n != 1 {
		t.Fatalf("one context row: %d %v", n, err)
	}
	if _, err := cat.Connect(ctx, uid, second.ID, "", true); err != nil {
		t.Fatalf("replace: %v", err)
	}
	var item uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT item_id FROM user_connections WHERE user_id = $1 AND item_type = 'context'`, uid).Scan(&item); err != nil {
		t.Fatal(err)
	}
	if item != second.ID {
		t.Fatalf("the connected context is %s, want %s", item, second.ID)
	}
	// The trigger fills item_type for every path: a direct insert of a second
	// context breaks the unique index, not only the API.
	third := newContext(t, cat, "ctx-third", nil)
	if _, err := pool.Exec(ctx, `INSERT INTO user_connections (user_id, item_id) VALUES ($1, $2)`, uid, third.ID); err == nil {
		t.Fatal("a second context row was inserted")
	}
}

// FTR.NAB.CMN-0011 qa CTX-21: the required connections a context declares and the
// user has not connected are named in the item of the catalog.
func TestContextForUserMissingConnections(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	cat := &catalog.Service{Pool: pool, Box: box}
	meta := &catalog.ContextMeta{SkillsPath: "skills", InstructionsPath: "AGENTS.md",
		Connections: []catalog.ContextLink{
			{Name: "greenplum", Required: true, Purpose: "витрины Гринплама"},
			{Name: "tableau", Required: false, Purpose: "каталог дашбордов"},
		}}
	it := newContext(t, cat, "ctx-links", meta)
	uid := newUser(t, "ctx-links-"+uuid.NewString()[:8]+"@x.org")

	items, err := cat.ForUser(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, u := range items {
		if u.ID != it.ID {
			continue
		}
		found = true
		if len(u.MissingConnections) != 1 || u.MissingConnections[0].Name != "greenplum" {
			t.Fatalf("missing: %+v", u.MissingConnections)
		}
	}
	if !found {
		t.Fatal("the context is not in the catalog of the user")
	}
	// An optional connection is never reported.
	for _, u := range items {
		for _, m := range u.MissingConnections {
			if m.Name == "tableau" {
				t.Fatal("an optional connection must not be reported")
			}
		}
	}
}

// FTR.NAB.CMN-0011 qa CTX-16, CTX-18: the tree of a snapshot lands in the space
// under context/, is replaced as a whole and is removed with the context.
func TestSpaceContextTree(t *testing.T) {
	ctx := context.Background()
	sp := &space.Service{Pool: pool, S3: &mem{m: map[string][]byte{}}, Signer: jwt.NewSigner("https://n", key), Quota: 1 << 20, MaxFile: 1 << 20}
	uid := newUser(t, "ctx-space-"+uuid.NewString()[:8]+"@x.org")
	bundle := tarGz(t, map[string]string{"AGENTS.md": "card", "knowledge/README.md": "kb"})
	ref := &catalog.ContextRef{Name: "analytics", Hash: "sha256:" + strings.Repeat("a", 64), SkillsPath: "skills"}
	if err := sp.EnsureContext(ctx, uid, ref, bundle); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	files, _ := sp.Manifest(ctx, uid)
	paths := map[string]bool{}
	for _, f := range files {
		paths[f.Path] = true
	}
	for _, want := range []string{".context/AGENTS.md", ".context/knowledge/README.md"} {
		if !paths[want] {
			t.Fatalf("%s is not in the space: %v", want, paths)
		}
	}
	// The same snapshot is not written twice.
	if err := sp.EnsureContext(ctx, uid, ref, bundle); err != nil {
		t.Fatal(err)
	}
	if files, _ := sp.Manifest(ctx, uid); len(files) != 2 {
		t.Fatalf("the tree was written again: %d files", len(files))
	}
	// Another snapshot replaces the whole tree: the removed file is gone.
	next := tarGz(t, map[string]string{"AGENTS.md": "card v2"})
	ref2 := &catalog.ContextRef{Name: "analytics", Hash: "sha256:" + strings.Repeat("b", 64), SkillsPath: "skills"}
	if err := sp.EnsureContext(ctx, uid, ref2, next); err != nil {
		t.Fatal(err)
	}
	files, _ = sp.Manifest(ctx, uid)
	if len(files) != 1 {
		t.Fatalf("the old tree stays: %+v", files)
	}
	for _, f := range files {
		if f.Path == ".context/knowledge/README.md" {
			t.Fatal("a file of the previous snapshot is still there")
		}
	}
	if err := sp.DropContext(ctx, uid); err != nil {
		t.Fatal(err)
	}
	if files, _ := sp.Manifest(ctx, uid); len(files) != 0 {
		t.Fatalf("the tree is not removed: %+v", files)
	}
}
