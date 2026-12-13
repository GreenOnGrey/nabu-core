//go:build integration

package itest

// FTR.NAB.SPC-0001 qa SPX-01, SPX-10, SPX-14, SPX-18, SPX-28: the four
// sections, the delivered and personal skills and the retention.

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/space"
)

func TestSpaceSectionsAndTree(t *testing.T) {
	ctx := context.Background()
	sp := &space.Service{Pool: pool, S3: &mem{m: map[string][]byte{}}, Signer: jwt.NewSigner("https://n", key), Quota: 1 << 20, MaxFile: 1 << 20}
	uid := newUser(t, "spc-tree-"+uuid.NewString()[:8]+"@x.org")
	for p, body := range map[string]string{
		".pi-output/old.log":           "out",
		"uploads/report.md":            "other",
		".context/AGENTS.md":           "card",
		".skills/analytics/a/SKILL.md": "skill",
		".skills/own/mine/SKILL.md":    "own",
	} {
		if _, err := sp.Put(ctx, uid, p, strings.NewReader(body), int64(len(body)), "system"); err != nil {
			t.Fatalf("put %s: %v", p, err)
		}
	}
	totals, err := sp.SectionTotals(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	if totals["output"].Files != 1 || totals["other"].Files != 1 || totals["context"].Files != 1 || totals["skills"].Files != 2 {
		t.Fatalf("totals: %+v", totals)
	}
	other, err := sp.Tree(ctx, uid, "other", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(other) != 1 || other[0].Name != "uploads" || !other[0].IsDir {
		t.Fatalf("other tree: %+v", other)
	}
	skills, err := sp.Tree(ctx, uid, "skills", ".skills", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(skills) != 2 {
		t.Fatalf("skills tree: %+v", skills)
	}
	if _, err := sp.DeleteTree(ctx, uid, ".context", true, false); err == nil {
		t.Fatal("the user deleted .context")
	} else if e, ok := apperr.As(err); !ok || e.Code != "space_section_read_only" {
		t.Fatalf("wrong refusal: %v", err)
	}
	if n, err := sp.DeleteTree(ctx, uid, ".pi-output", true, false); err != nil || n != 1 {
		t.Fatalf("delete output: %d %v", n, err)
	}
}

func TestSpaceSkillsAndRetention(t *testing.T) {
	ctx := context.Background()
	sp := &space.Service{Pool: pool, S3: &mem{m: map[string][]byte{}}, Signer: jwt.NewSigner("https://n", key), Quota: 1 << 20, MaxFile: 1 << 20}
	uid := newUser(t, "spc-skills-"+uuid.NewString()[:8]+"@x.org")

	if err := sp.SaveOwnSkill(ctx, uid, "meeting-notes", "Meeting notes", "# Meeting notes", "user", false); err != nil {
		t.Fatal(err)
	}
	if err := sp.SaveOwnSkill(ctx, uid, "meeting-notes", "Again", "# Again", "user", false); err == nil {
		t.Fatal("overwrite without the flag")
	}
	if err := sp.SaveOwnSkill(ctx, uid, "meeting-notes", "Again", "# Again", "user", true); err != nil {
		t.Fatal(err)
	}
	own, err := sp.OwnSkills(ctx, uid)
	if err != nil || len(own) != 1 || !own[0].Valid || own[0].Description != "Again" {
		t.Fatalf("own skills: %+v %v", own, err)
	}
	hash, names, _, err := sp.OwnSkillsBundle(ctx, uid)
	if err != nil || hash == "" || len(names) != 1 {
		t.Fatalf("own bundle: %q %v %v", hash, names, err)
	}
	_ = hash

	// A delivered skill of a context lands in .skills/<item>/<skill>.
	bundle := tarGz(t, map[string]string{"skills/ch-sql/SKILL.md": "sql", "AGENTS.md": "card"})
	ref := &catalog.ContextRef{Name: "analytics", Hash: "sha256:" + strings.Repeat("c", 64), SkillsPath: "skills", Names: []string{"ch-sql"}}
	if err := sp.EnsureContext(ctx, uid, ref, bundle); err != nil {
		t.Fatal(err)
	}
	if err := sp.EnsureSkills(ctx, uid, ref.Name, ref.Hash, ref.SkillsPath, ref.Names, bundle); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sp.Open(ctx, uid, ".skills/analytics/ch-sql/SKILL.md"); err != nil {
		t.Fatalf("delivered skill: %v", err)
	}
	if _, _, err := sp.Open(ctx, uid, ".context/skills/ch-sql/SKILL.md"); err == nil {
		t.Fatal("the skills are still inside .context")
	}

	// Retention removes an old .pi-output file.
	if _, err := sp.Put(ctx, uid, ".pi-output/old.log", strings.NewReader("x"), 1, "agent"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE space_files SET modified_at = now() - interval '8 days' WHERE user_id = $1 AND path = '.pi-output/old.log'`, uid); err != nil {
		t.Fatal(err)
	}
	r, err := sp.Cleanup(ctx, space.Retention{PiOutputDays: 7, OtherFileDays: 30, BundleDays: 1}, []string{"output"}, false)
	if err != nil || r.Total.Files != 1 {
		t.Fatalf("cleanup: %+v %v", r, err)
	}
	if _, _, err := sp.Open(ctx, uid, ".pi-output/old.log"); err == nil {
		t.Fatal("the old output stayed")
	}
}
