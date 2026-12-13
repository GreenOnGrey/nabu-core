// The connected context and the delivered skills in a space
// (FTR.NAB.SPC-0001): the tree of a context is written under .context/, the
// skills of a context or of a skill item under .skills/<item>/<skill>/.
// Only the server writes them; the personal part .skills/own stays with the
// user (own.go).

package space

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

const contextMarker = ContextDir + "/.nabu-context.json"

type contextMarkerFile struct {
	Hash     string     `json:"hash"`
	SyncedAt *time.Time `json:"syncedAt,omitempty"`
}

type sectionMeta struct {
	Item     string     `json:"item,omitempty"`
	Skills   []string   `json:"skills,omitempty"`
	SyncedAt *time.Time `json:"syncedAt,omitempty"`
}

// EnsureContext replaces .context/ with the tree of the snapshot and drops
// the legacy context/ directory. The skills are delivered by EnsureSkills.
func (s *Service) EnsureContext(ctx context.Context, uid uuid.UUID, ref *catalog.ContextRef, bundle []byte) error {
	if ref == nil || ref.Hash == "" {
		return s.DropContext(ctx, uid)
	}
	if s.SectionHash(ctx, uid, "context", "") == ref.Hash {
		_ = s.DropLegacyContext(ctx, uid)
		return nil
	}
	files, err := contextFiles(bundle, ref.SkillsPath)
	if err != nil {
		return err
	}
	if _, err := s.DeleteTree(ctx, uid, ContextDir, true, true); err != nil && !isNotFound(err) {
		return err
	}
	_ = s.DropLegacyContext(ctx, uid)
	for name, data := range files {
		if _, err := s.Put(ctx, uid, ContextDir+"/"+name, bytes.NewReader(data), int64(len(data)), "system"); err != nil {
			return err
		}
	}
	meta := sectionMeta{Item: ref.Name, SyncedAt: ref.SyncedAt}
	err = postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		return s.setSection(ctx, tx, uid, "context", "", ref.Hash, meta)
	})
	if err != nil {
		return err
	}
	return nil
}

// EnsureSkills writes the selected skills of one catalog item under
// .skills/<item>/; a changed hash or a different set replaces the whole
// item directory. The personal own/ directory is never touched.
func (s *Service) EnsureSkills(ctx context.Context, uid uuid.UUID, item, hash, prefix string, names []string, bundle []byte) error {
	if item == "" || item == "own" {
		return nil
	}
	if hash == "" || len(names) == 0 {
		return s.DropSkills(ctx, uid, item)
	}
	if old := s.SectionHash(ctx, uid, "skills", item); old == hash && s.sectionNames(ctx, uid, item).equal(names) {
		return nil
	}
	files, err := skillFiles(bundle, prefix, names)
	if err != nil {
		return err
	}
	if _, err := s.DeleteTree(ctx, uid, SkillsDir+"/"+item, true, true); err != nil && !isNotFound(err) {
		return err
	}
	for name, data := range files {
		if _, err := s.Put(ctx, uid, SkillsDir+"/"+item+"/"+name, bytes.NewReader(data), int64(len(data)), "system"); err != nil {
			return err
		}
	}
	meta := sectionMeta{Item: item, Skills: names}
	return postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		return s.setSection(ctx, tx, uid, "skills", item, hash, meta)
	})
}

// DropContext removes .context/ and the skills delivered with the context.
func (s *Service) DropContext(ctx context.Context, uid uuid.UUID) error {
	item := s.sectionItem(ctx, uid, "context")
	if _, err := s.DeleteTree(ctx, uid, ContextDir, true, true); err != nil && !isNotFound(err) {
		return err
	}
	if err := s.DropLegacyContext(ctx, uid); err != nil {
		return err
	}
	if item != "" {
		if err := s.DropSkills(ctx, uid, item); err != nil {
			return err
		}
	}
	return postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		return s.dropSection(ctx, tx, uid, "context", "")
	})
}

// DropLegacyContext removes the context/ directory of the previous layout.
func (s *Service) DropLegacyContext(ctx context.Context, uid uuid.UUID) error {
	if _, err := s.DeleteTree(ctx, uid, "context", true, true); err != nil && !isNotFound(err) {
		return err
	}
	return nil
}

// DropSkills removes the delivered skills of one catalog item.
func (s *Service) DropSkills(ctx context.Context, uid uuid.UUID, item string) error {
	if item == "" || item == "own" {
		return nil
	}
	if _, err := s.DeleteTree(ctx, uid, SkillsDir+"/"+item, true, true); err != nil && !isNotFound(err) {
		return err
	}
	return postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		return s.dropSection(ctx, tx, uid, "skills", item)
	})
}

func (s *Service) sectionItem(ctx context.Context, uid uuid.UUID, section string) string {
	var raw []byte
	_ = s.Pool.QueryRow(ctx, `SELECT meta FROM space_sections WHERE user_id = $1 AND section = $2 AND item = ''`, uid, section).Scan(&raw)
	var m sectionMeta
	_ = json.Unmarshal(raw, &m)
	return m.Item
}

func (s *Service) sectionNames(ctx context.Context, uid uuid.UUID, item string) nameSet {
	var raw []byte
	_ = s.Pool.QueryRow(ctx, `SELECT meta FROM space_sections WHERE user_id = $1 AND section = 'skills' AND item = $2`, uid, item).Scan(&raw)
	var m sectionMeta
	_ = json.Unmarshal(raw, &m)
	return nameSet(m.Skills)
}

type nameSet []string

func (n nameSet) equal(other []string) bool {
	if len(n) != len(other) {
		return false
	}
	m := map[string]bool{}
	for _, s := range n {
		m[s] = true
	}
	for _, s := range other {
		if !m[s] {
			return false
		}
	}
	return true
}

func isNotFound(err error) bool {
	if e, ok := apperr.As(err); ok {
		return e.Status == 404
	}
	return false
}

// contextFiles reads the tree of the snapshot without the skills directory.
func contextFiles(bundle []byte, skillsPath string) (map[string][]byte, error) {
	prefix := strings.Trim(path.Clean("/"+skillsPath), "/")
	out := map[string][]byte{}
	err := walkBundle(bundle, func(name string, data []byte) error {
		if prefix != "" && (name == prefix || strings.HasPrefix(name, prefix+"/")) {
			return nil
		}
		out[name] = data
		return nil
	})
	return out, err
}

// skillFiles reads only the selected skill directories of a snapshot. prefix
// is the skills path inside the snapshot; empty for a skill item.
func skillFiles(bundle []byte, prefix string, names []string) (map[string][]byte, error) {
	prefix = strings.Trim(path.Clean("/"+prefix), "/")
	want := map[string]bool{}
	for _, n := range names {
		want[n] = true
	}
	out := map[string][]byte{}
	err := walkBundle(bundle, func(name string, data []byte) error {
		rel := name
		if prefix != "" {
			rest, ok := strings.CutPrefix(rel, prefix+"/")
			if !ok {
				return nil
			}
			rel = rest
		}
		skill, rest, ok := strings.Cut(rel, "/")
		if !ok || !want[skill] {
			return nil
		}
		out[skill+"/"+rest] = data
		return nil
	})
	return out, err
}

func walkBundle(bundle []byte, fn func(name string, data []byte) error) error {
	if len(bundle) == 0 {
		return nil
	}
	gz, err := gzip.NewReader(bytes.NewReader(bundle))
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("snapshot: %w", err)
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		name := path.Clean(strings.TrimPrefix(h.Name, "./"))
		if name == "." || name == ".." || strings.HasPrefix(name, "../") {
			return fmt.Errorf("snapshot: invalid path %q", h.Name)
		}
		data, err := io.ReadAll(io.LimitReader(tr, h.Size))
		if err != nil {
			return err
		}
		if err := fn(name, data); err != nil {
			return err
		}
	}
}
