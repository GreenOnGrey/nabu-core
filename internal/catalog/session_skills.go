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
	"io"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/storage"
)

// Skill is a skill a user may call explicitly (FTR.NAB.CHAT-0001 R4, R5,
// tech §2.1): a skill of a published skill item the user connected, or of the
// connected context (FTR.NAB.CMN-0011 R5).
type Skill struct {
	Name        string    `json:"name"`
	Description string    `json:"description"`
	ItemID      uuid.UUID `json:"itemId"`
	ItemTitle   string    `json:"itemTitle"`
	Source      string    `json:"source,omitempty"`
}

// skillsCache keeps what is read from snapshots: the descriptions of their
// skills and the merged snapshots of sessions.
type skillsCache struct {
	mu     sync.Mutex
	descr  map[string]map[string]string // snapshot hash and prefix → skill → description
	merged map[string]string            // the key of the parts → hash of the merged snapshot
}

var cache = &skillsCache{descr: map[string]map[string]string{}, merged: map[string]string{}}

// SkillsFor lists the skills of the user's sessions, by name; a name met in
// two items is taken from the first one by the item's name.
func (s *Service) SkillsFor(ctx context.Context, uid uuid.UUID) ([]Skill, error) {
	return s.skillsOf(ctx, uid, true, nil)
}

// GroupSkills lists the skills of a group agent: those the owner chose, within
// the owner's access (FTR.NAB.CMN-0007 R12, FTR.NAB.CHAT-0001 R6); uuid.Nil —
// an agent without an owner.
func (s *Service) GroupSkills(ctx context.Context, owner uuid.UUID, chosen []string) ([]Skill, error) {
	want := map[string]bool{}
	for _, n := range chosen {
		want[n] = true
	}
	return s.skillsOf(ctx, owner, false, want)
}

// skillsOf lists the skills of the items granted to uid: the connected ones,
// or all of them with only the names in want. A connected context is one of
// the items of the personal list (FTR.NAB.CMN-0011 R5); a group agent never
// gets the skills of a context (FTR.NAB.CMN-0007 R10).
func (s *Service) skillsOf(ctx context.Context, uid uuid.UUID, connected bool, want map[string]bool) ([]Skill, error) {
	rows, err := s.Pool.Query(ctx, `SELECT c.id, COALESCE(NULLIF(c.title,''), c.name), c.skills, c.skills_snapshot, c.context_meta
		FROM catalog_items c
		WHERE (c.type = 'skill' OR ($2 AND c.type = 'context')) AND c.published AND c.skills_snapshot IS NOT NULL
		  AND (NOT $2 OR EXISTS (SELECT 1 FROM user_connections u WHERE u.item_id = c.id AND u.user_id = $1)) ORDER BY c.name`, uid, connected)
	if err != nil {
		return nil, err
	}
	type item struct {
		id     uuid.UUID
		title  string
		names  []string
		snap   string
		prefix string
	}
	var items []item
	for rows.Next() {
		var it item
		var raw, ctxMeta []byte
		if err := rows.Scan(&it.id, &it.title, &raw, &it.snap, &ctxMeta); err != nil {
			rows.Close()
			return nil, err
		}
		_ = json.Unmarshal(raw, &it.names)
		it.prefix = skillsPrefix(contextMeta(ctxMeta))
		items = append(items, it)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := []Skill{}
	seen := map[string]bool{}
	g, err := s.granted(ctx, uid)
	if err != nil {
		return nil, err
	}
	for _, it := range items {
		if g != nil && !g[it.id] { // FTR.NAB.CMN-0007 R11
			continue
		}
		descr := s.skillDescriptions(ctx, it.snap, it.prefix)
		for _, n := range it.names {
			if seen[n] || (want != nil && !want[n]) {
				continue
			}
			seen[n] = true
			out = append(out, Skill{Name: n, Description: descr[n], ItemID: it.id, ItemTitle: it.title, Source: "catalog"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// contextMeta reads the metadata of a context item; nil without one.
func contextMeta(raw []byte) *ContextMeta {
	if len(raw) == 0 {
		return nil
	}
	meta := &ContextMeta{}
	if json.Unmarshal(raw, meta) != nil {
		return nil
	}
	return normalizeContext(meta)
}

// skillsPrefix is the directory of the skills of a context inside its
// snapshot (FTR.NAB.CMN-0011 A2): empty for a skill item, whose SKILL.md lies
// at the root of the snapshot. The path is cleaned: the administration accepts
// `skills/` and `./skills`, while the snapshot holds `skills`.
func skillsPrefix(meta *ContextMeta) string {
	if meta == nil || meta.SkillsPath == "" {
		return ""
	}
	return strings.TrimPrefix(path.Clean("/"+meta.SkillsPath), "/")
}

// skillDescriptions reads the description of every skill of a snapshot from
// the frontmatter of its SKILL.md; cached by the hash and the prefix, because
// one snapshot may be read as a skill item and as a context.
func (s *Service) skillDescriptions(ctx context.Context, hash, prefix string) map[string]string {
	key := hash + "\x00" + prefix
	cache.mu.Lock()
	d, ok := cache.descr[key]
	cache.mu.Unlock()
	if ok {
		return d
	}
	d = map[string]string{}
	b, err := s.Bundle(ctx, hash)
	if err != nil {
		return d
	}
	_ = walkTar(b, func(name string, data []byte) {
		if n, ok := skillOfPath(name, prefix); ok {
			d[n] = frontmatter(string(data), "description")
		}
	})
	cache.mu.Lock()
	cache.descr[key] = d
	cache.mu.Unlock()
	return d
}

// skillOfPath is the name of the skill whose SKILL.md lies at
// <prefix>/<name>/SKILL.md (prefix empty — at the root of the snapshot).
func skillOfPath(name, prefix string) (string, bool) {
	dir, file := path.Split(name)
	if file != "SKILL.md" {
		return "", false
	}
	dir = strings.Trim(dir, "/")
	if prefix != "" {
		rest, ok := strings.CutPrefix(dir, prefix+"/")
		if !ok {
			return "", false
		}
		dir = rest
	}
	if dir == "" || strings.Contains(dir, "/") {
		return "", false
	}
	return dir, true
}

// frontmatter returns a field of the YAML frontmatter of a Markdown file
// (one line; quotes removed).
func frontmatter(md, field string) string {
	md = strings.TrimPrefix(md, "\ufeff")
	if !strings.HasPrefix(md, "---") {
		return ""
	}
	end := strings.Index(md[3:], "\n---")
	if end < 0 {
		return ""
	}
	for _, line := range strings.Split(md[3:3+end], "\n") {
		k, v, ok := strings.Cut(line, ":")
		if ok && strings.TrimSpace(k) == field {
			v = strings.TrimSpace(v)
			return strings.Trim(v, `"'`)
		}
	}
	return ""
}

func walkTar(bundle []byte, fn func(name string, data []byte)) error {
	gz, err := gzip.NewReader(bytes.NewReader(bundle))
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if h.Typeflag != tar.TypeReg || h.Size > 16<<20 {
			continue
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			return err
		}
		fn(h.Name, data)
	}
}

// SessionSkills returns the snapshot of a session with skills from several
// items: one snapshot as is, several merged into one stored in S3 under its
// own hash, so the operator receives one bundle (FTR.NAB.CHAT-0001 R5). The
// names are deduplicated. A skill of a context lives in a subdirectory of the
// snapshot (FTR.NAB.CMN-0011 A2): the merged bundle strips that prefix, so
// the operator copies skills from the root as before.
func (s *Service) SessionSkills(ctx context.Context, m *SessionMCP) (string, []string, error) {
	type part struct {
		hash, prefix string
		names        []string
	}
	parts := map[string]*part{}
	var names []string
	seen := map[string]bool{}
	for _, n := range m.Skills {
		h := m.SkillSnapshots[n]
		if h == "" || seen[n] {
			continue
		}
		seen[n] = true
		names = append(names, n)
		prefix := m.SkillPrefixes[n]
		key := h + "\x00" + prefix
		if parts[key] == nil {
			parts[key] = &part{hash: h, prefix: prefix}
		}
		parts[key].names = append(parts[key].names, n)
	}
	if len(parts) == 0 {
		return "", nil, nil
	}
	sort.Strings(names)
	if len(parts) == 1 {
		for _, p := range parts {
			if p.prefix == "" {
				return p.hash, names, nil
			}
		}
	}
	keys := make([]string, 0, len(parts))
	for k := range parts {
		sort.Strings(parts[k].names)
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var keyb strings.Builder
	for _, k := range keys {
		p := parts[k]
		keyb.WriteString(p.hash + "#" + p.prefix + "=" + strings.Join(p.names, ",") + ";")
	}
	cache.mu.Lock()
	h, ok := cache.merged[keyb.String()]
	cache.mu.Unlock()
	if ok && s.bundleExists(ctx, h) {
		return h, names, nil
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.ModTime = time.Unix(0, 0)
	tw := tar.NewWriter(gz)
	type file struct {
		name string
		data []byte
	}
	var files []file
	for _, k := range keys {
		p := parts[k]
		b, err := s.Bundle(ctx, p.hash)
		if err != nil {
			return "", nil, err
		}
		want := map[string]bool{}
		for _, n := range p.names {
			want[n] = true
		}
		if err := walkTar(b, func(name string, data []byte) {
			rel := name
			if p.prefix != "" {
				if !strings.HasPrefix(name, p.prefix+"/") {
					return
				}
				rel = strings.TrimPrefix(name, p.prefix+"/")
			}
			if top, _, _ := strings.Cut(rel, "/"); want[top] {
				files = append(files, file{rel, data})
			}
		}); err != nil {
			return "", nil, err
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].name < files[j].name })
	for _, f := range files {
		if err := tw.WriteHeader(&tar.Header{Name: f.name, Mode: 0o644, Size: int64(len(f.data)), ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg}); err != nil {
			return "", nil, err
		}
		if _, err := tw.Write(f.data); err != nil {
			return "", nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return "", nil, err
	}
	if err := gz.Close(); err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(buf.Bytes())
	hash := "sha256:" + hex.EncodeToString(sum[:])
	if err := s.S3.Put(ctx, "skills/"+hex.EncodeToString(sum[:])+".tar.gz", bytes.NewReader(buf.Bytes()), int64(buf.Len()), "application/gzip"); err != nil {
		return "", nil, err
	}
	cache.mu.Lock()
	cache.merged[keyb.String()] = hash
	cache.mu.Unlock()
	return hash, names, nil
}

// bundleExists reports whether the content-addressed skills object is in S3.
func (s *Service) bundleExists(ctx context.Context, hash string) bool {
	if s.S3 == nil {
		return false
	}
	key := "skills/" + strings.TrimPrefix(hash, "sha256:") + ".tar.gz"
	if st, ok := s.S3.(storage.Statter); ok {
		_, err := st.Stat(ctx, key)
		return err == nil
	}
	rc, err := s.S3.Get(ctx, key)
	if err != nil {
		return false
	}
	_ = rc.Close()
	return true
}

// StoreBundle puts a session bundle under its sha256 and returns the hash.
// The engine uses it for the merge of the catalog and personal skills
// (FTR.NAB.SPC-0001 R5).
func (s *Service) StoreBundle(ctx context.Context, bundle []byte) (string, error) {
	sum := sha256.Sum256(bundle)
	hash := "sha256:" + hex.EncodeToString(sum[:])
	if err := s.S3.Put(ctx, "skills/"+hex.EncodeToString(sum[:])+".tar.gz", bytes.NewReader(bundle), int64(len(bundle)), "application/gzip"); err != nil {
		return "", err
	}
	return hash, nil
}

// MergeBundles combines two tar.gz snapshots; a name met twice is taken from
// the first bundle. The result is deterministic (sorted names, zero mtime).
func MergeBundles(first, second []byte) ([]byte, error) {
	files := map[string][]byte{}
	read := func(b []byte) error {
		if len(b) == 0 {
			return nil
		}
		gz, err := gzip.NewReader(bytes.NewReader(b))
		if err != nil {
			return err
		}
		defer gz.Close()
		tr := tar.NewReader(gz)
		for {
			h, err := tr.Next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if h.Typeflag != tar.TypeReg {
				continue
			}
			name := path.Clean(strings.TrimPrefix(h.Name, "./"))
			if name == "." || name == ".." || strings.HasPrefix(name, "../") {
				return errInvalidBundle
			}
			if _, ok := files[name]; ok {
				continue
			}
			data, err := io.ReadAll(io.LimitReader(tr, h.Size))
			if err != nil {
				return err
			}
			files[name] = data
		}
	}
	if err := read(first); err != nil {
		return nil, err
	}
	if err := read(second); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.ModTime = time.Unix(0, 0)
	tw := tar.NewWriter(gz)
	for _, n := range names {
		data := files[n]
		if err := tw.WriteHeader(&tar.Header{Name: n, Mode: 0o644, Size: int64(len(data)), ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg}); err != nil {
			return nil, err
		}
		if _, err := tw.Write(data); err != nil {
			return nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

var errInvalidBundle = errors.New("invalid skills bundle")
