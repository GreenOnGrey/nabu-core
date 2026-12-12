package catalog

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

// The bounds of a context snapshot and of its card (FTR.NAB.CMN-0011 R3).
const (
	ContextMaxBytes     = 64 << 20
	ContextMaxFiles     = 5000
	ContextCardMaxBytes = 10240
)

// ContextLink is a connection a context declares in context.yaml (R8).
type ContextLink struct {
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Purpose  string `json:"purpose,omitempty"`
}

// ContextMeta is what an administrator set and what the last synchronization
// measured (tech §2.1). It lives in catalog_items.context_meta.
type ContextMeta struct {
	SkillsPath       string        `json:"skillsPath"`
	InstructionsPath string        `json:"instructionsPath"`
	Exclude          []string      `json:"exclude"`
	SizeBytes        int64         `json:"sizeBytes,omitempty"`
	Files            int           `json:"files,omitempty"`
	Connections      []ContextLink `json:"connections,omitempty"`
}

// DefaultContextMeta is the layout of a repository a context expects.
func DefaultContextMeta() ContextMeta {
	return ContextMeta{SkillsPath: "skills", InstructionsPath: "AGENTS.md", Exclude: []string{}}
}

// normalizeExclude cleans the exclusion entries: no "./", no leading slash; a
// trailing slash marks a directory.
func normalizeExclude(in []string) []string {
	out := make([]string, 0, len(in))
	for _, e := range in {
		e = strings.TrimSpace(filepath.ToSlash(e))
		e = strings.TrimPrefix(e, "./")
		dir := strings.HasSuffix(e, "/")
		e = strings.Trim(e, "/")
		if e == "" {
			continue
		}
		if dir {
			e += "/"
		}
		out = append(out, e)
	}
	return out
}

// normalizeContext fills the defaults and cleans the paths.
func normalizeContext(m *ContextMeta) *ContextMeta {
	if m == nil {
		d := DefaultContextMeta()
		return &d
	}
	m.SkillsPath = strings.TrimSpace(m.SkillsPath)
	m.InstructionsPath = strings.TrimSpace(m.InstructionsPath)
	m.Exclude = normalizeExclude(m.Exclude)
	return m
}

// checkContextPath rejects an absolute path and a path that leaves the repository.
func checkContextPath(field, p string) error {
	if p == "" {
		return nil
	}
	if strings.HasPrefix(p, "/") {
		return apperr.Unprocessable("context_path_invalid", "the path must be relative").With("field", field)
	}
	clean := path.Clean(p)
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return apperr.Unprocessable("context_path_invalid", "the path must stay inside the repository").With("field", field)
	}
	return nil
}

// fullRepoAddress brings the address of a context repository to the full form
// (FTR.NAB.CMN-0011 tech §3.1, decision 11): `owner/repo` is GitHub, a first
// segment with a dot or a port names the host of the company git — the short
// form is the input, the full address is what the item keeps. A ready URL is
// left as it is.
func fullRepoAddress(repo string) (string, error) {
	repo = strings.TrimSpace(repo)
	if strings.HasPrefix(repo, "https://") || strings.HasPrefix(repo, "http://") {
		u, err := url.Parse(repo)
		if err != nil || u.Host == "" || strings.Trim(u.Path, "/") == "" || u.RawQuery != "" || u.Fragment != "" {
			return "", errRepoAddress
		}
		return repo, nil
	}
	if repo == "" || strings.Contains(repo, "://") {
		return "", errRepoAddress
	}
	clean := path.Clean(strings.TrimRight(repo, "/"))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.Contains(clean, "/../") {
		return "", errRepoAddress
	}
	host, rest, ok := strings.Cut(clean, "/")
	if !ok || host == "" || strings.HasSuffix(host, ":") || rest == "" {
		return "", errRepoAddress
	}
	if looksLikeHost(host) {
		return "https://" + clean, nil
	}
	return "https://github.com/" + clean, nil
}

// looksLikeHost — the first segment of a short address names a host, not the
// owner of a GitHub repository: it has a port, or a dot that is not the dot of a
// path of its own (`.github/workflows` stays a GitHub path, an invalid one).
func looksLikeHost(s string) bool {
	if strings.HasSuffix(s, ":") {
		return false
	}
	if strings.Contains(s, ":") {
		return true
	}
	return strings.Contains(s, ".") && !strings.HasPrefix(s, ".") && !strings.HasSuffix(s, ".")
}

// errRepoAddress — the address names neither a repository of GitHub nor a host.
var errRepoAddress = apperr.Unprocessable("invalid_source", "the repository address must be owner/repo, host/group/repo or a full http(s) URL").With("field", "source")

// validContext checks the type-specific rules of a context item (R1, R3, R8).
func validContext(it *Item) error {
	if it.Source.Kind != "git" || strings.TrimSpace(it.Source.Repo) == "" {
		return apperr.Unprocessable("invalid_source", "a context needs a git repository").With("field", "source")
	}
	repo, err := fullRepoAddress(it.Source.Repo)
	if err != nil {
		return err
	}
	it.Source.Repo = repo
	if it.Source.Ref == "" {
		it.Source.Ref = "main"
	}
	it.Context = normalizeContext(it.Context)
	if err := checkContextPath("context.skillsPath", it.Context.SkillsPath); err != nil {
		return err
	}
	if err := checkContextPath("context.instructionsPath", it.Context.InstructionsPath); err != nil {
		return err
	}
	for i := range it.Context.Exclude {
		if err := checkContextPath("context.exclude", it.Context.Exclude[i]); err != nil {
			return err
		}
	}
	it.Mode = nil
	it.Source.Path = "" // a context always takes the whole repository
	if it.Exposure == "" {
		it.Exposure = "deferred"
	}
	return nil
}

// excludedBy reports whether a repository path is excluded. A hidden file or
// directory — a name that starts with a dot — is never delivered: .git,
// .github/, .gitlab-ci.yml and the like are the machinery of the repository,
// not the context of a team. An entry with a trailing slash is a directory
// prefix, without it — the path itself or a directory of that name; a mask
// matches one path of the tree.
func excludedBy(rel string, exclude []string) bool {
	for _, seg := range strings.Split(rel, "/") {
		if strings.HasPrefix(seg, ".") {
			return true
		}
	}
	for _, e := range exclude {
		if strings.HasSuffix(e, "/") {
			if strings.HasPrefix(rel, e) {
				return true
			}
			continue
		}
		if rel == e || strings.HasPrefix(rel, e+"/") {
			return true
		}
		// A mask matches one path of the tree: «*.md», «drafts/*.sql» (R1).
		if strings.ContainsAny(e, "*?[") {
			if ok, _ := path.Match(e, rel); ok {
				return true
			}
		}
	}
	return false
}

// PackContext builds a deterministic tar.gz of the repository tree without the
// excluded paths and returns it with the total size and the number of files
// (arch A2, tech §5).
func PackContext(root string, exclude []string) (bundle []byte, size int64, count int, err error) {
	var files []string
	err = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if excludedBy(rel, exclude) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		files = append(files, rel)
		return nil
	})
	if err != nil {
		return nil, 0, 0, err
	}
	if len(files) > ContextMaxFiles {
		return nil, 0, 0, apperr.Unprocessable("context_snapshot_too_large",
			fmt.Sprintf("the snapshot has %d files, the limit is %d", len(files), ContextMaxFiles))
	}
	sort.Strings(files)
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.ModTime = time.Unix(0, 0)
	tw := tar.NewWriter(gz)
	for _, rel := range files {
		b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			return nil, 0, 0, err
		}
		size += int64(len(b))
		if size > ContextMaxBytes {
			return nil, 0, 0, apperr.Unprocessable("context_snapshot_too_large",
				fmt.Sprintf("the snapshot is over %d MB", ContextMaxBytes>>20))
		}
		count++
		if err := tw.WriteHeader(&tar.Header{Name: rel, Mode: 0o644, Size: int64(len(b)),
			ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg}); err != nil {
			return nil, 0, 0, err
		}
		if _, err := tw.Write(b); err != nil {
			return nil, 0, 0, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, 0, 0, err
	}
	if err := gz.Close(); err != nil {
		return nil, 0, 0, err
	}
	return buf.Bytes(), size, count, nil
}

// forbiddenFiles are the files a context never delivers (R3).
var forbiddenFiles = []string{".env", ".mcp.env", "*.pem", "*.key", "*.p12", "id_rsa*", "*.keystore", "*.pfx"}

func forbidden(rel string) bool {
	base := path.Base(rel)
	for _, p := range forbiddenFiles {
		if ok, _ := path.Match(p, base); ok {
			return true
		}
	}
	return false
}

// ContextSkills lists the skill directories under skillsPath: every one is
// kebab-case and holds SKILL.md (R3, R5).
func ContextSkills(root, skillsPath string) ([]string, error) {
	if skillsPath == "" {
		return []string{}, nil
	}
	dir := filepath.Join(root, filepath.FromSlash(skillsPath))
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, apperr.Unprocessable("context_skills_invalid", "the skills path is not in the repository")
	}
	if err != nil {
		return nil, err
	}
	names := []string{}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if !skillDir.MatchString(e.Name()) {
			return nil, apperr.Unprocessable("context_skills_invalid",
				fmt.Sprintf("the skill directory %q is not lower-case words with dashes", e.Name()))
		}
		if _, err := os.Stat(filepath.Join(dir, e.Name(), "SKILL.md")); err != nil {
			return nil, apperr.Unprocessable("context_skills_invalid",
				fmt.Sprintf("the skill directory %q has no SKILL.md", e.Name()))
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

// ContextYAML is the subset of context.yaml a context declares: the
// connections with their purpose and extra exclusions (R8).
type ContextYAML struct {
	Connections []ContextLink
	Exclude     []string
}

// ParseContextYAML reads context.yaml: `connections:` with a map of names and
// `required`/`purpose` under them, `exclude:` as a list (or a list on one
// line). Anything else is ignored, including the fields of a connection this
// version does not know and their nested lists (`tools:` of a manifest that
// names the tools of a server).
func ParseContextYAML(b []byte) (ContextYAML, error) {
	var out ContextYAML
	var inConn, inExclude bool
	var cur *ContextLink
	for n, raw := range strings.Split(string(b), "\n") {
		line := strings.TrimRight(raw, " \t\r")
		if i := strings.Index(line, " #"); i >= 0 {
			line = line[:i]
		}
		if strings.TrimSpace(line) == "" || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		body := strings.TrimSpace(line)
		switch {
		case indent == 0 && strings.HasPrefix(body, "connections:"):
			inConn, inExclude, cur = true, false, nil
			continue
		case indent == 0 && strings.HasPrefix(body, "exclude:"):
			inConn, inExclude, cur = false, true, nil
			rest := strings.TrimSpace(strings.TrimPrefix(body, "exclude:"))
			if strings.HasPrefix(rest, "[") && strings.HasSuffix(rest, "]") {
				for _, v := range strings.Split(strings.Trim(rest, "[]"), ",") {
					if v = strings.Trim(strings.TrimSpace(v), `"'`); v != "" {
						out.Exclude = append(out.Exclude, v)
					}
				}
				inExclude = false
			}
			continue
		case indent == 0:
			inConn, inExclude, cur = false, false, nil
		}
		if inExclude && strings.HasPrefix(body, "- ") {
			if v := strings.Trim(strings.TrimSpace(body[2:]), `"'`); v != "" {
				out.Exclude = append(out.Exclude, v)
			}
			continue
		}
		if !inConn {
			continue
		}
		if indent == 2 {
			if !strings.HasSuffix(body, ":") {
				return out, fmt.Errorf("context.yaml: line %d: expected a connection name with a colon", n+1)
			}
			out.Connections = append(out.Connections, ContextLink{Name: strings.TrimSuffix(body, ":")})
			cur = &out.Connections[len(out.Connections)-1]
			continue
		}
		if indent != 4 || cur == nil || strings.HasPrefix(body, "- ") {
			continue // a nested list of a field, or content deeper than the fields
		}
		key, val, ok := strings.Cut(body, ":")
		if !ok {
			return out, fmt.Errorf("context.yaml: line %d: expected `key: value`", n+1)
		}
		val = strings.Trim(strings.TrimSpace(val), `"'`)
		switch strings.TrimSpace(key) {
		case "required":
			cur.Required = val == "true"
		case "purpose":
			cur.Purpose = val
		}
	}
	sort.SliceStable(out.Connections, func(i, j int) bool { return out.Connections[i].Name < out.Connections[j].Name })
	return out, nil
}

// SyncContext clones the repository of a context, checks the tree and stores
// the snapshot; a failed synchronization keeps the previous one (R2, R3).
func (s *Service) SyncContext(ctx context.Context, id uuid.UUID) (*Item, error) {
	it, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if it.Type != "context" || it.Source.Kind != "git" {
		return nil, apperr.Unprocessable("not_git", "the item is not a git context")
	}
	started := time.Now()
	fail := func(err error) (*Item, error) {
		metrics.ContextSync.WithLabelValues("error").Inc()
		metrics.ContextSyncSeconds.Observe(time.Since(started).Seconds())
		reason := err.Error()
		if len(reason) > 300 {
			reason = reason[len(reason)-300:]
		}
		_, _ = s.Pool.Exec(ctx, `UPDATE catalog_items SET status = 'error', status_reason = $2, updated_at = now() WHERE id = $1`, id, reason)
		return nil, err
	}
	dir, cleanup, err := s.cloneRepo(ctx, it, "contexts-git-")
	if err != nil {
		return fail(apperr.Unprocessable("sync_failed", "git clone failed: "+err.Error()))
	}
	defer cleanup()

	meta := normalizeContext(it.Context)
	exclude := append([]string{}, meta.Exclude...)
	var declared []ContextLink
	metaFile := filepath.Join(dir, "context.yaml")
	if meta.InstructionsPath != "" {
		// R8: the file lives at the root or next to the card
		if d := filepath.Dir(filepath.FromSlash(meta.InstructionsPath)); d != "." {
			if _, err := os.Stat(filepath.Join(dir, d, "context.yaml")); err == nil {
				metaFile = filepath.Join(dir, d, "context.yaml")
			}
		}
	}
	if b, err := os.ReadFile(metaFile); err == nil {
		// A malformed context.yaml is metadata, not content: the context keeps
		// working, only the declared connections are lost (qa CTX-22).
		if parsed, perr := ParseContextYAML(b); perr == nil {
			exclude = append(exclude, parsed.Exclude...)
			declared = parsed.Connections
		} else {
			slog.WarnContext(ctx, "context: context.yaml", "item", id, "err", perr)
		}
	}

	if meta.InstructionsPath != "" {
		st, err := os.Stat(filepath.Join(dir, filepath.FromSlash(meta.InstructionsPath)))
		if err != nil {
			return fail(apperr.Unprocessable("context_card_missing",
				"the card is not in the repository: "+meta.InstructionsPath))
		}
		if st.Size() > ContextCardMaxBytes {
			return fail(apperr.Unprocessable("context_card_too_large",
				fmt.Sprintf("the card is %d bytes, the limit is %d", st.Size(), ContextCardMaxBytes)))
		}
	}
	names, err := ContextSkills(dir, meta.SkillsPath)
	if err != nil {
		return fail(err)
	}
	bundle, size, count, err := PackContext(dir, exclude)
	if err != nil {
		return fail(err)
	}
	// A secret in the tree is a mistake of the repository: the snapshot is not accepted.
	var secret string
	if err := walkTar(bundle, func(name string, _ []byte) {
		if secret == "" && forbidden(name) {
			secret = name
		}
	}); err != nil {
		return fail(err)
	}
	if secret != "" {
		return fail(apperr.Unprocessable("context_secret_file",
			"the snapshot has a file of environment or keys: "+secret))
	}

	meta.Exclude = normalizeExclude(exclude)
	meta.Connections = declared
	meta.SizeBytes, meta.Files = size, count
	mb, _ := json.Marshal(meta)
	namesJSON, _ := json.Marshal(names)
	sum := sha256.Sum256(bundle)
	if err := s.S3.Put(ctx, "skills/"+hex.EncodeToString(sum[:])+".tar.gz", bytes.NewReader(bundle),
		int64(len(bundle)), "application/gzip"); err != nil {
		return fail(err)
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE catalog_items SET skills_snapshot = $2, skills = $3, context_meta = $4,
		synced_at = now(), status = 'ok', status_reason = NULL, updated_at = now() WHERE id = $1`,
		id, "sha256:"+hex.EncodeToString(sum[:]), namesJSON, mb); err != nil {
		return fail(err)
	}
	metrics.ContextSync.WithLabelValues("ok").Inc()
	metrics.ContextSyncSeconds.Observe(time.Since(started).Seconds())
	metrics.ContextSnapshotBytes.Set(float64(size))
	metrics.ContextSnapshotFiles.Set(float64(count))
	s.changed(ctx)
	return s.Get(ctx, id)
}

// ContextCard reads the instructions file of a snapshot (R4). A missing file
// is not an error: the context works without a card.
func (s *Service) ContextCard(ctx context.Context, hash, instructionsPath string) string {
	if hash == "" || instructionsPath == "" {
		return ""
	}
	b, err := s.Bundle(ctx, hash)
	if err != nil {
		return ""
	}
	card := ""
	if err := walkTar(b, func(name string, data []byte) {
		if card == "" && name == path.Clean(instructionsPath) {
			card = string(data)
		}
	}); err != nil {
		return ""
	}
	return strings.TrimSpace(card)
}

// ContextOf returns the context a user has connected, if any (R7).
func (s *Service) ContextOf(ctx context.Context, uid uuid.UUID) (*Item, error) {
	var id uuid.UUID
	err := s.Pool.QueryRow(ctx, `SELECT u.item_id FROM user_connections u JOIN catalog_items c ON c.id = u.item_id
		WHERE u.user_id = $1 AND u.item_type = 'context' AND c.published`, uid).Scan(&id)
	if postgres.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if s.Access != nil && !s.Access.ItemGranted(ctx, uid, id) {
		return nil, nil // the grant is gone: the context is not applied (R9)
	}
	return s.Get(ctx, id)
}
