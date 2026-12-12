package catalog

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"

	"github.com/GreenOnGrey/nabu-core/internal/platform/storage"
)

// memStorage is the object store of the tests.
type memStorage struct{ m map[string][]byte }

func (m *memStorage) Put(_ context.Context, key string, r io.Reader, _ int64, _ string) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.m[key] = b
	return nil
}
func (m *memStorage) Get(_ context.Context, key string) (io.ReadCloser, error) {
	b, ok := m.m[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func (m *memStorage) Delete(_ context.Context, key string) error { delete(m.m, key); return nil }
func (m *memStorage) List(context.Context, string) ([]storage.Object, error) {
	return nil, nil
}

// tarNames lists the files of a bundle.
func tarNames(t *testing.T, bundle []byte) []string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(bundle))
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var out []string
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, h.Name)
	}
	sort.Strings(out)
	return out
}

func write(t *testing.T, root, rel, body string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// FTR.NAB.CMN-0011 qa CTX-04, CTX-09: the snapshot is the whole tree without
// the exclusions and without .git; the size and the number of files are
// measured.
func TestPackContextExcludes(t *testing.T) {
	root := t.TempDir()
	write(t, root, "AGENTS.md", "card")
	write(t, root, "skills/ch-sql/SKILL.md", "skill")
	write(t, root, "knowledge/README.md", "kb")
	write(t, root, "evals/tasks/t01.toml", "trap")
	write(t, root, "tools/check.py", "check")
	write(t, root, ".git/config", "repo")
	write(t, root, ".gitlab-ci.yml", "ci")
	write(t, root, ".gitignore", "ignore")
	write(t, root, ".github/workflows/ci.yml", "workflow")

	bundle, size, count, err := PackContext(root, []string{"evals/", "tools"})
	if err != nil {
		t.Fatal(err)
	}
	got := tarNames(t, bundle)
	want := []string{"AGENTS.md", "knowledge/README.md", "skills/ch-sql/SKILL.md"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("bundle: %v, want %v", got, want)
	}
	if count != 3 || size == 0 {
		t.Fatalf("count %d size %d, want 3 files and a size", count, size)
	}
	// The same tree packs to the same bytes: the hash does not change by itself.
	again, _, _, err := PackContext(root, []string{"evals/", "tools"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bundle, again) {
		t.Fatal("the bundle is not deterministic")
	}
}

// FTR.NAB.CMN-0011 qa CTX-04: an exclusion may name a path that is not there —
// a rename in the repository must not break the synchronization.
func TestPackContextMissingExclusion(t *testing.T) {
	root := t.TempDir()
	write(t, root, "AGENTS.md", "card")
	if _, _, _, err := PackContext(root, []string{"missing/"}); err != nil {
		t.Fatalf("an exclusion without a path is not an error: %v", err)
	}
}

// FTR.NAB.CMN-0011 qa CTX-10: a snapshot over the number of files is refused.
func TestPackContextFileLimit(t *testing.T) {
	root := t.TempDir()
	for i := 0; i <= ContextMaxFiles; i++ {
		write(t, root, filepath.Join("many", strconv.Itoa(i%100), strconv.Itoa(i)+".txt"), "x")
	}
	if _, _, _, err := PackContext(root, nil); err == nil {
		t.Fatal("the limit of files must be an error")
	}
}

// FTR.NAB.CMN-0011 R1: an exclusion is a path or a mask.
func TestExcludedByMask(t *testing.T) {
	cases := []struct {
		rel   string
		mask  string
		match bool
	}{
		{"drafts/a.md", "drafts/", true},
		{"drafts/a.md", "drafts", true},
		{"drafts/a.md", "*.md", false}, // a mask matches the whole relative path
		{"a.md", "*.md", true},
		{"drafts/a.sql", "drafts/*.sql", true},
		{"drafts/sub/a.sql", "drafts/*.sql", false},
		// A hidden file or directory is never delivered.
		{".git/config", "", true},
		{".gitlab-ci.yml", "", true},
		{".github/workflows/ci.yml", "", true},
		{"a/.hidden", "", true},
		{"a/b.txt", "", false},
	}
	for _, c := range cases {
		if got := excludedBy(c.rel, []string{c.mask}); got != c.match {
			t.Fatalf("%q with %q: %v, want %v", c.rel, c.mask, got, c.match)
		}
	}
}

// FTR.NAB.CMN-0011 R8: context.yaml declares the connections and the extra
// exclusions; the rest of the file is ignored.
func TestParseContextYAML(t *testing.T) {
	doc := `# Манифест контекста
format: 1

connections:
  clickhouse:
    required: true
    purpose: SQL к ClickHouse
  greenplum:
    required: true
    purpose: "витрины, которых нет в ClickHouse"
  tableau:
    required: false
    purpose: каталог дашбордов

exclude:
  - evals/
  - tools/
`
	got, err := ParseContextYAML([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Connections) != 3 {
		t.Fatalf("connections: %+v", got.Connections)
	}
	by := map[string]ContextLink{}
	for _, c := range got.Connections {
		by[c.Name] = c
	}
	if !by["greenplum"].Required || by["greenplum"].Purpose != "витрины, которых нет в ClickHouse" {
		t.Fatalf("greenplum: %+v", by["greenplum"])
	}
	if by["tableau"].Required {
		t.Fatalf("tableau must be optional: %+v", by["tableau"])
	}
	if strings.Join(got.Exclude, ",") != "evals/,tools/" {
		t.Fatalf("exclude: %v", got.Exclude)
	}
	// A broken document is an error of the synchronization, not a silent empty list.
	if _, err := ParseContextYAML([]byte("connections:\n  x: 1\n")); err == nil {
		t.Fatal("a malformed connection must be an error")
	}
}

// FTR.NAB.CMN-0011 R8, qa CTX-35: a manifest that also names the tools of a
// server — a nested list under a connection — is read as a whole: the list did
// not belong to the format and failed the whole file, so the card kept no
// connections and the user saw no warning about the missing ones.
func TestParseContextYAMLNestedTools(t *testing.T) {
	doc := `# Манифест контекста. Читает Nabu после синхронизации.
format: 1

connections:
  clickhouse:
    required: true
    purpose: SQL к ClickHouse — основной кластер platon
    tools:
      - run_query
      - list_databases

  gitlab:
    required: false
    purpose: "своя витрина в DWH"
    tools: []
    retries:
      count: 2

exclude:
  - evals/
  - tools/
`
	got, err := ParseContextYAML([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Connections) != 2 {
		t.Fatalf("connections: %+v", got.Connections)
	}
	by := map[string]ContextLink{}
	for _, c := range got.Connections {
		by[c.Name] = c
	}
	if !by["clickhouse"].Required || by["clickhouse"].Purpose != "SQL к ClickHouse — основной кластер platon" {
		t.Fatalf("clickhouse: %+v", by["clickhouse"])
	}
	if by["gitlab"].Required || by["gitlab"].Purpose != "своя витрина в DWH" {
		t.Fatalf("gitlab: %+v", by["gitlab"])
	}
	if strings.Join(got.Exclude, ",") != "evals/,tools/" {
		t.Fatalf("exclude: %v", got.Exclude)
	}
}

// FTR.NAB.CMN-0011 R1, CTX-03, CTX-32: the paths of a context stay inside the
// repository, and the address is kept in full whatever form it came in.
func TestValidContext(t *testing.T) {
	base := func() *Item {
		return &Item{Type: "context", Name: "ctx", Source: Source{Kind: "git", Repo: "https://gitlab.company/dwh/ai-main.git"}}
	}
	it := base()
	if err := validContext(it); err != nil {
		t.Fatalf("a valid context: %v", err)
	}
	if it.Source.Ref != "main" || it.Context.SkillsPath != "skills" || it.Context.InstructionsPath != "AGENTS.md" {
		t.Fatalf("defaults: %+v %+v", it.Source, it.Context)
	}
	for _, c := range []struct{ repo, want string }{
		{"owner/name", "https://github.com/owner/name"},
		{"owner/name.git", "https://github.com/owner/name.git"},
		{"owner//name", "https://github.com/owner/name"},
		{"owner/./name", "https://github.com/owner/name"},
		{".github/workflows", "https://github.com/.github/workflows"},
		{"gitlab.company/dwh/ai-main", "https://gitlab.company/dwh/ai-main"},
		{"gitlab.local:8443/team/context/", "https://gitlab.local:8443/team/context"},
		{"https://gitlab.company/x/y", "https://gitlab.company/x/y"},
		{"https://gitlab.company/x/y/", "https://gitlab.company/x/y/"},
	} {
		short := base()
		short.Source.Repo = c.repo
		if err := validContext(short); err != nil {
			t.Fatalf("%s: %v", c.repo, err)
		}
		if short.Source.Repo != c.want {
			t.Fatalf("%s: got %s, want %s", c.repo, short.Source.Repo, c.want)
		}
	}
	for _, repo := range []string{"owner", "../x/y", "owner/../y", "owner/../../y", "ssh://git@gitlab.company/x/y",
		"https://", "https://github.com", "https:/x/y", "https://gitlab.company/x/y?ref=main", ""} {
		bad := base()
		bad.Source.Repo = repo
		err := validContext(bad)
		if err == nil {
			t.Fatalf("%q must be refused", repo)
		}
		if apperr.CodeOf(err) != "invalid_source" {
			t.Fatalf("%q: %v", repo, err)
		}
	}
	abs := base()
	abs.Context = &ContextMeta{SkillsPath: "/etc"}
	if err := validContext(abs); err == nil {
		t.Fatal("an absolute skills path must be refused")
	}
	up := base()
	up.Context = &ContextMeta{InstructionsPath: "../AGENTS.md"}
	if err := validContext(up); err == nil {
		t.Fatal("a path leaving the repository must be refused")
	}
}

// FTR.NAB.CMN-0011 qa CTX-09: the skills directories are kebab-case with SKILL.md.
func TestContextSkills(t *testing.T) {
	root := t.TempDir()
	write(t, root, "skills/ch-sql/SKILL.md", "a")
	write(t, root, "skills/metric-movement/SKILL.md", "b")
	names, err := ContextSkills(root, "skills")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(names, ",") != "ch-sql,metric-movement" {
		t.Fatalf("names: %v", names)
	}
	write(t, root, "skills/My Skill/SKILL.md", "c")
	if _, err := ContextSkills(root, "skills"); err == nil {
		t.Fatal("a non-kebab directory must be an error")
	}
	write(t, root, "skills/no-file/README.md", "d")
	if _, err := ContextSkills(root, "skills"); err == nil {
		t.Fatal("a directory without SKILL.md must be an error")
	}
	if names, err := ContextSkills(root, ""); err != nil || len(names) != 0 {
		t.Fatalf("an empty skills path means no skills: %v %v", names, err)
	}
}

// FTR.NAB.CMN-0011 qa CTX-08: the files of the environment and the keys are
// never delivered.
func TestForbiddenFiles(t *testing.T) {
	for _, name := range []string{".env", ".mcp.env", "repo/key.pem", "id_rsa", "cert.p12", "store.keystore"} {
		if !forbidden(name) {
			t.Fatalf("%s must be forbidden", name)
		}
	}
	for _, name := range []string{"knowledge/README.md", "skills/ch-sql/SKILL.md", "context.yaml"} {
		if forbidden(name) {
			t.Fatalf("%s must be delivered", name)
		}
	}
}

// FTR.NAB.CMN-0011 R4: the card is read from the snapshot; a missing one is
// not an error.
func TestContextCard(t *testing.T) {
	store := &memStorage{m: map[string][]byte{}}
	save := func(name, body string) {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		b := []byte(body)
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(b)), ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(b); err != nil {
			t.Fatal(err)
		}
		_ = tw.Close()
		_ = gz.Close()
		_ = store.Put(context.Background(), "skills/"+strings.Repeat("a", 64)+".tar.gz", bytes.NewReader(buf.Bytes()), int64(buf.Len()), "application/gzip")
	}
	s := &Service{S3: store}
	hash := "sha256:" + strings.Repeat("a", 64)
	save("AGENTS.md", "Ты — аналитик.")
	if got := s.ContextCard(context.Background(), hash, "AGENTS.md"); got != "Ты — аналитик." {
		t.Fatalf("card: %q", got)
	}
	if got := s.ContextCard(context.Background(), hash, "docs/CARD.md"); got != "" {
		t.Fatalf("a missing card must be empty, got %q", got)
	}
	if got := s.ContextCard(context.Background(), "sha256:"+strings.Repeat("b", 64), "AGENTS.md"); got != "" {
		t.Fatalf("an unknown snapshot must be empty, got %q", got)
	}
}
