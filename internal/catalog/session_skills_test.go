package catalog

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"strings"
	"testing"
)

// FTR.NAB.CMN-0011 R5, qa CTX-33: a skill of a context lives under the skills
// path of its snapshot; a skill item keeps SKILL.md at the root.
func TestSkillOfPath(t *testing.T) {
	cases := []struct {
		name, prefix, want string
		ok                 bool
	}{
		{"a/SKILL.md", "", "a", true},
		{"a/b/SKILL.md", "", "", false},
		{"SKILL.md", "", "", false},
		{"a/README.md", "", "", false},
		{"skills/a/SKILL.md", "skills", "a", true},
		{"skills/SKILL.md", "skills", "", false},
		{"skills/a/b/SKILL.md", "skills", "", false},
		{"other/a/SKILL.md", "skills", "", false},
		{"tools/skills/a/SKILL.md", "tools/skills", "a", true},
	}
	for _, c := range cases {
		got, ok := skillOfPath(c.name, c.prefix)
		if got != c.want || ok != c.ok {
			t.Fatalf("%q with prefix %q: %q %v, want %q %v", c.name, c.prefix, got, ok, c.want, c.ok)
		}
	}
}

// FTR.NAB.CMN-0011 qa CTX-33: skillsPrefix is the directory of the skills of a
// context inside its snapshot, whatever form the administrator wrote the path
// in — the same shape the merge of the session strips.
func TestSkillsPrefix(t *testing.T) {
	cases := map[string]string{
		``:                              "",
		`{`:                             "",
		`{"skillsPath":""}`:             "",
		`{"skillsPath":"skills"}`:       "skills",
		`{"skillsPath":"skills/"}`:      "skills",
		`{"skillsPath":"./skills"}`:     "skills",
		`{"skillsPath":"tools/skills"}`: "tools/skills",
	}
	for meta, want := range cases {
		if got := skillsPrefix(contextMeta([]byte(meta))); got != want {
			t.Fatalf("%s: %q, want %q", meta, got, want)
		}
	}
}

func testSkillBundle(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	tw := tar.NewWriter(gz)
	for n, body := range files {
		_ = tw.WriteHeader(&tar.Header{Name: n, Mode: 0o644, Size: int64(len(body)), Typeflag: tar.TypeReg})
		_, _ = tw.Write([]byte(body))
	}
	_ = tw.Close()
	_ = gz.Close()
	return b.Bytes()
}

// FTR.NAB.SPC-0001 qa SPX-44: the merged session bundle is content-addressed and cached, but a
// retention sweep may remove the object from S3. The next session must put it
// back instead of handing the operator a hash that cannot be fetched.
func TestSessionSkillsRestoresMissingMergedBundle(t *testing.T) {
	ctx := context.Background()
	store := &memStorage{m: map[string][]byte{}}
	s := &Service{S3: store}
	first := testSkillBundle(t, map[string]string{"alpha/SKILL.md": "alpha " + t.Name()})
	second := testSkillBundle(t, map[string]string{"beta/SKILL.md": "beta " + t.Name()})
	h1, err := s.StoreBundle(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := s.StoreBundle(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	m := &SessionMCP{
		Skills:         []string{"alpha", "beta"},
		SkillSnapshots: map[string]string{"alpha": h1, "beta": h2},
	}
	merged, names, err := s.SessionSkills(ctx, m)
	if err != nil || merged == "" || strings.Join(names, ",") != "alpha,beta" {
		t.Fatalf("merged snapshot: %q %v %v", merged, names, err)
	}
	key := "skills/" + strings.TrimPrefix(merged, "sha256:") + ".tar.gz"
	if _, ok := store.m[key]; !ok {
		t.Fatalf("merged bundle %s was not stored", key)
	}
	delete(store.m, key) // the hourly sweep removed the unreferenced object
	again, names, err := s.SessionSkills(ctx, m)
	if err != nil || again != merged || strings.Join(names, ",") != "alpha,beta" {
		t.Fatalf("second snapshot: %q %v %v", again, names, err)
	}
	if _, ok := store.m[key]; !ok {
		t.Fatalf("the missing merged bundle %s was not restored", key)
	}
}
