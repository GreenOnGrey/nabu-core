// Sections of the personal space (FTR.NAB.SPC-0001): .pi-output,
// .context, .skills and the rest. The tree of a section, the removal of a
// folder and the retention of the snapshots live here.

package space

import (
	"context"
	"encoding/json"
	"net/http"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

const (
	// OutputDir is the full output of the tools of Pi.
	OutputDir = ".pi-output"
	// ContextDir is the read-only tree of the connected context.
	ContextDir = ".context"
	// SkillsDir holds delivered and personal skills.
	SkillsDir = ".skills"
	// OwnDir is the personal part of SkillsDir; only the user and the agent write there.
	OwnDir = SkillsDir + "/own"

	SectionOutput  = "output"
	SectionContext = "context"
	SectionSkills  = "skills"
	SectionOther   = "other"
)

// SectionInfo is the total of one section for GET /space.
type SectionInfo struct {
	Bytes int64 `json:"bytes"`
	Files int   `json:"files"`
}

// SectionDef is a plugin-declared Space section (FTR.NAB.PRJ-0001 R8).
type SectionDef struct {
	Key         string `json:"key"`
	Root        string `json:"root"`
	LabelKey    string `json:"labelKey"`
	Icon        string `json:"icon,omitempty"`
	Order       int    `json:"order,omitempty"`
	ReadOnly    bool   `json:"readOnly,omitempty"`
	EntryLabels string `json:"entryLabels,omitempty"`
}

func (s *Service) extraSections(ctx context.Context, uid *uuid.UUID) []SectionDef {
	if uid == nil {
		if s.AllExtraSections != nil {
			return s.AllExtraSections(ctx)
		}
		return nil
	}
	if s.ExtraSectionsForUser != nil {
		return s.ExtraSectionsForUser(ctx, *uid)
	}
	return nil
}

// SectionDefsForUser lists plugin Space sections granted to the user.
func (s *Service) SectionDefsForUser(ctx context.Context, uid uuid.UUID) []SectionDef {
	defs := s.extraSections(ctx, &uid)
	if defs == nil {
		return []SectionDef{}
	}
	return defs
}

func (s *Service) rootFor(ctx context.Context, section string, uid *uuid.UUID) (string, bool) {
	if root, ok := Root(section); ok {
		return root, true
	}
	for _, d := range s.extraSections(ctx, uid) {
		if d.Key == section {
			return d.Root, true
		}
	}
	return "", false
}

func (s *Service) sectionOfPath(ctx context.Context, p string, uid *uuid.UUID) (string, bool) {
	p = strings.TrimPrefix(path.Clean("/"+p), "/")
	if section, ok := SectionOf(p); ok {
		return section, true
	}
	for _, d := range s.extraSections(ctx, uid) {
		if p == d.Root || strings.HasPrefix(p, d.Root+"/") {
			return d.Key, true
		}
	}
	return SectionOther, false
}

func (s *Service) readOnlyPath(ctx context.Context, p string, uid *uuid.UUID) bool {
	p = strings.TrimPrefix(path.Clean("/"+p), "/")
	if ReadOnly(p) {
		return true
	}
	for _, d := range s.extraSections(ctx, uid) {
		if d.ReadOnly && (p == d.Root || strings.HasPrefix(p, d.Root+"/")) {
			return true
		}
	}
	return false
}

// Retention is the TTL of the space, in days; 0 means "do not clean".
type Retention struct {
	PiOutputDays  int `json:"piOutputDays"`
	OtherFileDays int `json:"otherFileDays"`
	BundleDays    int `json:"bundleDays"`
}

// DefaultRetention is what an installation without settings uses.
func DefaultRetention() Retention {
	return Retention{PiOutputDays: 7, OtherFileDays: 30, BundleDays: 1}
}

// valid reports whether every value is inside the contract bounds.
func (r Retention) valid() bool {
	return r.PiOutputDays >= 0 && r.PiOutputDays <= 90 &&
		r.OtherFileDays >= 0 && r.OtherFileDays <= 365 &&
		r.BundleDays >= 0 && r.BundleDays <= 90
}

// Retention reads the settings; a missing or broken value falls back to the default.
func (s *Service) Retention(ctx context.Context) Retention {
	r := DefaultRetention()
	var raw []byte
	if err := s.Pool.QueryRow(ctx, `SELECT value FROM settings WHERE key = 'space_retention'`).Scan(&raw); err == nil {
		var got Retention
		if json.Unmarshal(raw, &got) == nil && got.valid() {
			return got
		}
	}
	return r
}

// SetRetention validates and stores the settings.
func (s *Service) SetRetention(ctx context.Context, r Retention) (Retention, error) {
	if !r.valid() {
		return Retention{}, apperr.Unprocessable("invalid_setting", "the retention is outside its bounds")
	}
	raw, _ := json.Marshal(r)
	_, err := s.Pool.Exec(ctx, `INSERT INTO settings (key, value, updated_at) VALUES ('space_retention', $1, now())
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`, raw)
	return r, err
}

// Root is the path of a section; other has no own root.
func Root(section string) (string, bool) {
	switch section {
	case SectionOutput:
		return OutputDir, true
	case SectionContext:
		return ContextDir, true
	case SectionSkills:
		return SkillsDir, true
	case SectionOther:
		return "", true
	}
	return "", false
}

// SectionOf returns the section of a path and whether it is a system section.
func SectionOf(p string) (string, bool) {
	p = strings.TrimPrefix(path.Clean("/"+p), "/")
	switch {
	case p == OutputDir || strings.HasPrefix(p, OutputDir+"/"):
		return SectionOutput, true
	case p == ContextDir || strings.HasPrefix(p, ContextDir+"/"):
		return SectionContext, true
	case p == SkillsDir || strings.HasPrefix(p, SkillsDir+"/"):
		return SectionSkills, true
	}
	return SectionOther, false
}

// ReadOnly reports whether the path belongs to a system section the user
// cannot write or remove. The personal part .skills/own is not system.
func ReadOnly(p string) bool {
	p = strings.TrimPrefix(path.Clean("/"+p), "/")
	if p == ContextDir || strings.HasPrefix(p, ContextDir+"/") {
		return true
	}
	if p == SkillsDir || strings.HasPrefix(p, SkillsDir+"/") {
		return p != OwnDir && !strings.HasPrefix(p, OwnDir+"/")
	}
	return false
}

// TreeEntry is one child of a folder in GET /space/tree.
type TreeEntry struct {
	Name       string     `json:"name"`
	Label      string     `json:"label,omitempty"`
	Path       string     `json:"path"`
	IsDir      bool       `json:"isDir"`
	Size       int64      `json:"size"`
	Files      int        `json:"files"`
	ReadOnly   bool       `json:"readOnly"`
	ModifiedAt *time.Time `json:"modifiedAt,omitempty"`
	ModifiedBy string     `json:"modifiedBy,omitempty"`
}

// Tree lists the direct children of a folder of a section.
func (s *Service) Tree(ctx context.Context, uid uuid.UUID, section, p string, hidden bool) ([]TreeEntry, error) {
	uidCopy := uid
	root, ok := s.rootFor(ctx, section, &uidCopy)
	if !ok {
		return nil, apperr.BadRequest("invalid_section", "unknown section")
	}
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "/")
	if root != "" {
		if p == "" {
			p = root
		}
		if p != root && !strings.HasPrefix(p, root+"/") {
			return nil, apperr.BadRequest("invalid_path", "the path is outside the section")
		}
	}
	if p != "" {
		var err error
		p, err = CleanPath(p)
		if err != nil {
			return nil, err
		}
	}
	prefix := ""
	if p != "" {
		prefix = p + "/"
	}
	exclude := ""
	if section == SectionOther {
		exclude = ` AND path NOT LIKE '.pi-output/%' AND path NOT LIKE '.context/%' AND path NOT LIKE '.skills/%'`
		for _, d := range s.extraSections(ctx, &uidCopy) {
			exclude += " AND path NOT LIKE '" + d.Root + "/%'"
		}
	}
	rows, err := s.Pool.Query(ctx, `WITH f AS (
			SELECT path, size, modified_at, modified_by,
			       split_part(substr(path, length($3) + 1), '/', 1) AS name,
			       strpos(substr(path, length($3) + 1), '/') > 0 AS nested
			FROM space_files
			WHERE user_id = $1 AND path LIKE $2 || '%' AND path <> $2`+exclude+`
		)
		SELECT name, bool_or(nested), sum(size), count(*), max(modified_at),
		       (array_agg(modified_by ORDER BY modified_at DESC))[1]
		FROM f GROUP BY name ORDER BY bool_or(nested) DESC, name`, uid, prefix, prefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []TreeEntry{}
	for rows.Next() {
		var e TreeEntry
		var dir bool
		var modified *time.Time
		var by *string
		if err := rows.Scan(&e.Name, &dir, &e.Size, &e.Files, &modified, &by); err != nil {
			return nil, err
		}
		if strings.HasPrefix(e.Name, ".nabu-") {
			continue
		}
		if !hidden && strings.HasPrefix(e.Name, ".") {
			continue
		}
		e.IsDir = dir
		e.Path = prefix + e.Name
		e.ReadOnly = s.readOnlyPath(ctx, e.Path, &uidCopy)
		e.ModifiedAt = modified
		if by != nil {
			e.ModifiedBy = *by
		}
		if !dir {
			e.Files = 0
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if p == root && root != "" && s.ExtraSectionEntryLabels != nil && len(out) > 0 {
		names := make([]string, 0, len(out))
		for _, e := range out {
			names = append(names, e.Name)
		}
		labels := s.ExtraSectionEntryLabels(ctx, uid, section, names)
		for i := range out {
			out[i].Label = labels[out[i].Name]
		}
	}
	return out, nil
}

// SectionTotals returns the size and the number of files of every section.
func (s *Service) SectionTotals(ctx context.Context, uid uuid.UUID) (map[string]SectionInfo, error) {
	out := map[string]SectionInfo{
		SectionOutput: {}, SectionContext: {}, SectionSkills: {}, SectionOther: {},
	}
	for _, d := range s.extraSections(ctx, &uid) {
		out[d.Key] = SectionInfo{}
	}
	rows, err := s.Pool.Query(ctx, `SELECT path, size FROM space_files WHERE user_id = $1`, uid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var p string
		var size int64
		if err := rows.Scan(&p, &size); err != nil {
			return nil, err
		}
		section, _ := s.sectionOfPath(ctx, p, &uid)
		i := out[section]
		i.Bytes += size
		i.Files++
		out[section] = i
	}
	return out, rows.Err()
}

// DeleteTree removes a file or, with recursive, a folder. System sections
// are refused unless system is true (the server itself removes them).
func (s *Service) DeleteTree(ctx context.Context, uid uuid.UUID, p string, recursive, system bool) (int, error) {
	p, err := CleanPath(p)
	if err != nil {
		return 0, err
	}
	uidCopy := uid
	if s.readOnlyPath(ctx, p, &uidCopy) && !system {
		return 0, apperr.Forbidden("space_section_read_only", "the section is managed by Nabu")
	}
	rows, err := s.Pool.Query(ctx, `SELECT path FROM space_files WHERE user_id = $1 AND (path = $2 OR path LIKE $2 || '/%')`, uid, p)
	if err != nil {
		return 0, err
	}
	var paths []string
	for rows.Next() {
		var q string
		if rows.Scan(&q) == nil {
			paths = append(paths, q)
		}
	}
	rows.Close()
	if len(paths) == 0 {
		return 0, apperr.NotFound("not_found", "file not found")
	}
	sort.Strings(paths)
	if len(paths) > 1 && !recursive {
		return 0, apperr.Conflict("space_is_directory", "the path is a folder")
	}
	err = postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM space_files WHERE user_id = $1 AND (path = $2 OR path LIKE $2 || '/%')`, uid, p); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE spaces SET used_bytes = (SELECT COALESCE(sum(size),0) FROM space_files WHERE user_id = $1) WHERE user_id = $1`, uid)
		return err
	})
	if err != nil {
		return 0, err
	}
	for _, q := range paths {
		_ = s.S3.Delete(ctx, Key(uid, q))
	}
	s.deleteInSandbox(ctx, uid, p)
	s.changed(ctx, uid)
	return len(paths), nil
}

// deleteInSandbox asks a running workspace to remove the path too: a pull
// alone could upload a changed file back (tech §5.3).
func (s *Service) deleteInSandbox(ctx context.Context, uid uuid.UUID, p string) {
	if s.RelayURL == "" || s.HTTP == nil {
		return
	}
	id := WorkspaceID(uid)
	body, _ := json.Marshal(map[string]any{"path": p})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.RelayURL+"/internal/v1/workspaces/"+id+"/v1/fs/delete", strings.NewReader(string(body)))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.Signer.Issue(jwt.Claims{Audience: jwt.AudCall, Workspace: id}, time.Minute))
	resp, err := s.HTTP.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}

// RootRoutes mounts the tree, the folder deletion and the settings of the
// space; the existing /space/files endpoints stay for compatibility.
func (s *Service) TreeRoutes(r chi.Router) {
	r.Get("/space/tree", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		section := r.URL.Query().Get("section")
		if section == "" {
			section = SectionOther
		}
		items, err := s.Tree(r.Context(), p.UserID, section, r.URL.Query().Get("path"), r.URL.Query().Get("hidden") == "1")
		if err != nil {
			return err
		}
		var bytes int64
		var files int
		for _, i := range items {
			bytes += i.Size
			files += i.Files
		}
		httpx.JSON(w, 200, map[string]any{"items": items, "totalBytes": bytes, "totalFiles": files})
		return nil
	}))
}

// BundleRef is one current snapshot of the space; the cleaner keeps its bundle.
type BundleRef struct {
	UserID  uuid.UUID
	Section string
	Item    string
	Hash    string
}

// SectionHash returns the current hash of a section row; "" without a row.
func (s *Service) SectionHash(ctx context.Context, uid uuid.UUID, section, item string) string {
	var h string
	_ = s.Pool.QueryRow(ctx, `SELECT hash FROM space_sections WHERE user_id = $1 AND section = $2 AND item = $3`, uid, section, item).Scan(&h)
	return h
}

// setSection writes the current hash of a section row.
func (s *Service) setSection(ctx context.Context, tx pgx.Tx, uid uuid.UUID, section, item, hash string, meta any) error {
	raw, _ := json.Marshal(meta)
	_, err := tx.Exec(ctx, `INSERT INTO space_sections (user_id, section, item, hash, meta, updated_at)
		VALUES ($1,$2,$3,$4,$5,now())
		ON CONFLICT (user_id, section, item) DO UPDATE SET hash = EXCLUDED.hash, meta = EXCLUDED.meta, updated_at = now()`,
		uid, section, item, hash, raw)
	return err
}

// dropSection deletes a section row.
func (s *Service) dropSection(ctx context.Context, tx pgx.Tx, uid uuid.UUID, section, item string) error {
	_, err := tx.Exec(ctx, `DELETE FROM space_sections WHERE user_id = $1 AND section = $2 AND item = $3`, uid, section, item)
	return err
}

// BundleRefs lists the hashes the cleaner must keep.
func (s *Service) BundleRefs(ctx context.Context) ([]BundleRef, error) {
	rows, err := s.Pool.Query(ctx, `SELECT user_id, section, item, hash FROM space_sections`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BundleRef
	for rows.Next() {
		var b BundleRef
		if err := rows.Scan(&b.UserID, &b.Section, &b.Item, &b.Hash); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}
