// Personal skills of the space (FTR.NAB.SPC-0001 R5–R8): .skills/own/<name>/
// is a skill of Pi. The files belong to the user and the agent; the bundle
// for the session is built here and stored by its hash.

package space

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
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
)

var ownNameRe = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// OwnSkill is a personal skill of the space.
type OwnSkill struct {
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Valid       bool     `json:"valid"`
	Files       []string `json:"files,omitempty"`
}

// OwnSkillFile is SKILL.md of a personal skill.
type OwnSkillFile struct {
	Name         string   `json:"name"`
	Description  string   `json:"description"`
	Instructions string   `json:"instructions"`
	Files        []string `json:"files,omitempty"`
}

// OwnSkills lists the personal skills, including drafts without SKILL.md.
func (s *Service) OwnSkills(ctx context.Context, uid uuid.UUID) ([]OwnSkill, error) {
	rows, err := s.Pool.Query(ctx, `SELECT path FROM space_files WHERE user_id = $1 AND path LIKE '.skills/own/%' ORDER BY path`, uid)
	if err != nil {
		return nil, err
	}
	seen := map[string]*OwnSkill{}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			rows.Close()
			return nil, err
		}
		rel := strings.TrimPrefix(p, OwnDir+"/")
		parts := strings.SplitN(rel, "/", 2)
		if len(parts) != 2 || parts[0] == "" {
			continue
		}
		e := seen[parts[0]]
		if e == nil {
			e = &OwnSkill{Name: parts[0], Files: []string{}}
			seen[parts[0]] = e
		}
		e.Files = append(e.Files, parts[1])
		if parts[1] == "SKILL.md" {
			e.Valid = true
		}
	}
	rows.Close()
	out := make([]OwnSkill, 0, len(seen))
	for _, e := range seen {
		if e.Valid {
			if f, err := s.OwnSkill(ctx, uid, e.Name); err == nil {
				e.Description = f.Description
			}
		}
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// OwnSkill reads SKILL.md and the file list of a personal skill.
func (s *Service) OwnSkill(ctx context.Context, uid uuid.UUID, name string) (OwnSkillFile, error) {
	if !ownNameRe.MatchString(name) {
		return OwnSkillFile{}, apperr.Unprocessable("invalid_skill_name", "the skill name is not kebab-case")
	}
	rc, _, err := s.Open(ctx, uid, OwnDir+"/"+name+"/SKILL.md")
	if err != nil {
		return OwnSkillFile{}, apperr.NotFound("not_found", "the skill has no SKILL.md")
	}
	defer rc.Close()
	b, err := io.ReadAll(io.LimitReader(rc, 10<<10+1))
	if err != nil {
		return OwnSkillFile{}, err
	}
	if len(b) > 10<<10 {
		return OwnSkillFile{}, apperr.Unprocessable("skill_md_too_large", "SKILL.md is larger than 10 KB")
	}
	out := OwnSkillFile{Name: name, Instructions: string(b)}
	out.Description, _ = frontmatter(out.Instructions, "description")
	files, _ := s.Pool.Query(ctx, `SELECT path FROM space_files WHERE user_id = $1 AND path LIKE $2 ORDER BY path`, uid, OwnDir+"/"+name+"/%")
	if files != nil {
		for files.Next() {
			var p string
			if files.Scan(&p) == nil {
				out.Files = append(out.Files, strings.TrimPrefix(p, OwnDir+"/"+name+"/"))
			}
		}
		files.Close()
	}
	return out, nil
}

// SaveOwnSkill creates or replaces SKILL.md. A folder without SKILL.md is a
// draft and is created without overwrite; an existing SKILL.md needs it.
func (s *Service) SaveOwnSkill(ctx context.Context, uid uuid.UUID, name, description, instructions string, by string, overwrite bool) error {
	name = strings.TrimSpace(name)
	if !ownNameRe.MatchString(name) || len(name) > 64 {
		return apperr.Unprocessable("invalid_skill_name", "the skill name is lower-case words with dashes").With("field", "name")
	}
	description = strings.TrimSpace(description)
	if description == "" {
		return apperr.Unprocessable("invalid_skill_name", "the skill description is required").With("field", "description")
	}
	if len(description) > 1024 {
		description = description[:1024]
	}
	body := strings.TrimSpace(instructions)
	if body == "" {
		body = "# " + name
	}
	md := "---\nname: " + name + "\ndescription: " + description + "\n---\n\n" + body + "\n"
	if len(md) > 10<<10 {
		return apperr.Unprocessable("skill_md_too_large", "SKILL.md is larger than 10 KB")
	}
	var n int
	_ = s.Pool.QueryRow(ctx, `SELECT count(*) FROM space_files WHERE user_id = $1 AND path = $2`, uid, OwnDir+"/"+name+"/SKILL.md").Scan(&n)
	if n > 0 && !overwrite {
		return apperr.Conflict("skill_exists", "the skill already has SKILL.md")
	}
	if n == 0 {
		var skills int
		_ = s.Pool.QueryRow(ctx, `SELECT count(DISTINCT split_part(substr(path, length($2) + 1), '/', 1))
			FROM space_files WHERE user_id = $1 AND path LIKE $2 || '/%'`, uid, OwnDir).Scan(&skills)
		if skills >= 50 {
			return apperr.Unprocessable("skill_limit_exceeded", "the personal skills are limited to 50")
		}
	}
	_, err := s.Put(ctx, uid, OwnDir+"/"+name+"/SKILL.md", strings.NewReader(md), int64(len(md)), by)
	return err
}

// OwnSkillsBundle builds the tar.gz of .skills/own and stores it by hash.
// It returns "" when there are no valid personal skills; the draft folders
// stay in the space but are not delivered to Pi.
func (s *Service) OwnSkillsBundle(ctx context.Context, uid uuid.UUID) (hash string, names []string, bundle []byte, err error) {
	rows, err := s.Pool.Query(ctx, `SELECT path, sha256 FROM space_files WHERE user_id = $1 AND path LIKE $2 ORDER BY path`, uid, OwnDir+"/%")
	if err != nil {
		return "", nil, nil, err
	}
	type row struct {
		path, sha string
	}
	var all []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.path, &r.sha); err != nil {
			rows.Close()
			return "", nil, nil, err
		}
		all = append(all, r)
	}
	rows.Close()
	valid := map[string]bool{}
	for _, r := range all {
		rel := strings.TrimPrefix(r.path, OwnDir+"/")
		if strings.Count(rel, "/") == 1 && strings.HasSuffix(rel, "/SKILL.md") {
			valid[strings.TrimSuffix(rel, "/SKILL.md")] = true
		}
	}
	if len(valid) == 0 {
		_ = s.dropOwnSection(ctx, uid)
		return "", nil, nil, nil
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.ModTime = time.Unix(0, 0)
	tw := tar.NewWriter(gz)
	for _, r := range all {
		rel := strings.TrimPrefix(r.path, OwnDir+"/")
		skill := strings.SplitN(rel, "/", 2)[0]
		if !valid[skill] {
			continue
		}
		rc, _, err := s.Open(ctx, uid, r.path)
		if err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return "", nil, nil, err
		}
		b, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return "", nil, nil, err
		}
		if err := tw.WriteHeader(&tar.Header{Name: rel, Mode: 0o644, Size: int64(len(b)), ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg}); err != nil {
			return "", nil, nil, err
		}
		if _, err := tw.Write(b); err != nil {
			return "", nil, nil, err
		}
	}
	if err := tw.Close(); err != nil {
		return "", nil, nil, err
	}
	if err := gz.Close(); err != nil {
		return "", nil, nil, err
	}
	bundle = buf.Bytes()
	sum := sha256.Sum256(bundle)
	hash = "sha256:" + hex.EncodeToString(sum[:])
	for n := range valid {
		names = append(names, n)
	}
	sort.Strings(names)
	if err := s.S3.Put(ctx, "skills/"+hex.EncodeToString(sum[:])+".tar.gz", bytes.NewReader(bundle), int64(len(bundle)), "application/gzip"); err != nil {
		return "", nil, nil, err
	}
	if err := s.setOwnSection(ctx, uid, hash, names); err != nil {
		return "", nil, nil, err
	}
	return hash, names, bundle, nil
}

func (s *Service) setOwnSection(ctx context.Context, uid uuid.UUID, hash string, names []string) error {
	raw, _ := json.Marshal(sectionMeta{Skills: names})
	_, err := s.Pool.Exec(ctx, `INSERT INTO space_sections (user_id, section, item, hash, meta, updated_at)
		VALUES ($1,'own','',$2,$3,now()) ON CONFLICT (user_id, section, item)
		DO UPDATE SET hash = EXCLUDED.hash, meta = EXCLUDED.meta, updated_at = now()`, uid, hash, raw)
	return err
}

func (s *Service) dropOwnSection(ctx context.Context, uid uuid.UUID) error {
	_, err := s.Pool.Exec(ctx, `DELETE FROM space_sections WHERE user_id = $1 AND section = 'own' AND item = ''`, uid)
	return err
}

// frontmatter returns one field of the YAML frontmatter of a Markdown file.
func frontmatter(md, field string) (string, bool) {
	md = strings.TrimPrefix(md, "\ufeff")
	if !strings.HasPrefix(md, "---") {
		return "", false
	}
	end := strings.Index(md[3:], "\n---")
	if end < 0 {
		return "", false
	}
	for _, line := range strings.Split(md[3:3+end], "\n") {
		k, v, ok := strings.Cut(line, ":")
		if ok && strings.TrimSpace(k) == field {
			return strings.Trim(strings.TrimSpace(v), "\"'"), true
		}
	}
	return "", false
}

// ErrOwnSkill is a personal skill that cannot be read.
var ErrOwnSkill = errors.New("personal skill")
