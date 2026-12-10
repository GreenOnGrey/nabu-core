// The connected context in a space (FTR.NAB.CMN-0011 R6): the tree of a
// repository is written under context/ and read by the agent's file tools;
// only the platform writes it (arch A3–A5).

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

	"github.com/GreenOnGrey/nabu-core/internal/catalog"
)

// ContextDir is the read-only directory of the connected context.
const ContextDir = "context"

const contextMarker = ContextDir + "/.nabu-context.json"

// contextMarkerFile says which snapshot the copy came from.
type contextMarkerFile struct {
	Hash     string     `json:"hash"`
	SyncedAt *time.Time `json:"syncedAt,omitempty"`
}

// EnsureContext writes the tree of a snapshot into the space under context/
// when the marker names another hash: the old copy is removed first, so the
// tree is replaced as a whole (R6). An unreachable snapshot is not fatal: the
// session works without the files (tech §6).
func (s *Service) EnsureContext(ctx context.Context, uid uuid.UUID, hash string, syncedAt *time.Time, bundle []byte) error {
	if hash == "" {
		return nil
	}
	rc, _, err := s.Open(ctx, uid, contextMarker)
	if err == nil {
		var m contextMarkerFile
		_ = json.NewDecoder(io.LimitReader(rc, 4096)).Decode(&m)
		_ = rc.Close()
		if m.Hash == hash {
			return nil
		}
	}
	if err := s.DropContext(ctx, uid); err != nil {
		return err
	}
	gz, err := gzip.NewReader(bytes.NewReader(bundle))
	if err != nil {
		return fmt.Errorf("context bundle: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var total int64
	files := 0
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("context bundle: %w", err)
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		name := path.Clean(strings.TrimPrefix(h.Name, "/"))
		if name == "." || name == ".." || strings.HasPrefix(name, "../") {
			return fmt.Errorf("context bundle: invalid path %q", h.Name)
		}
		total += h.Size
		files++
		if total > catalog.ContextMaxBytes || files > catalog.ContextMaxFiles {
			return errors.New("context bundle: the snapshot is over its limits")
		}
		b, err := io.ReadAll(io.LimitReader(tr, h.Size))
		if err != nil {
			return err
		}
		if _, err := s.Put(ctx, uid, ContextDir+"/"+name, bytes.NewReader(b), int64(len(b)), "system"); err != nil {
			return err
		}
	}
	marker, _ := json.Marshal(contextMarkerFile{Hash: hash, SyncedAt: syncedAt})
	if _, err := s.Put(ctx, uid, contextMarker, bytes.NewReader(marker), int64(len(marker)), "system"); err != nil {
		return err
	}
	return nil
}

// DropContext removes the copy: the context is disconnected, replaced or
// revoked (R6, R7, R9).
func (s *Service) DropContext(ctx context.Context, uid uuid.UUID) error {
	rows, err := s.Pool.Query(ctx, `SELECT path FROM space_files WHERE user_id = $1 AND path LIKE $2`, uid, ContextDir+"/%")
	if err != nil {
		return err
	}
	var paths []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err == nil {
			paths = append(paths, p)
		}
	}
	rows.Close()
	for _, p := range paths {
		if err := s.Delete(ctx, uid, p); err != nil {
			return err
		}
	}
	return nil
}
