// Retention of the space (FTR.NAB.SPC-0001 R2, R9, R12): .pi-output and the
// other files by the TTL, and the orphaned bundles of skills.

package space

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
)

// CleanupItem is one category of a cleanup.
type CleanupItem struct {
	Kind  string `json:"kind"`
	Files int    `json:"files"`
	Bytes int64  `json:"bytes"`
}

// CleanupResult is the answer of the cleanup endpoint.
type CleanupResult struct {
	Items []CleanupItem `json:"items"`
	Total CleanupItem   `json:"total"`
}

// Cleanup removes the files of the selected categories. dryRun only counts.
func (s *Service) Cleanup(ctx context.Context, r Retention, categories []string, dryRun bool) (CleanupResult, error) {
	want := map[string]bool{}
	for _, c := range categories {
		want[c] = true
	}
	out := CleanupResult{Items: []CleanupItem{}}
	for _, kind := range []string{"output", "other", "bundles"} {
		if !want[kind] {
			continue
		}
		var item CleanupItem
		var err error
		switch kind {
		case "output":
			item, err = s.cleanupFiles(ctx, r.PiOutputDays, true, dryRun)
		case "other":
			item, err = s.cleanupFiles(ctx, r.OtherFileDays, false, dryRun)
		case "bundles":
			item, err = s.cleanupBundles(ctx, r.BundleDays, dryRun)
		}
		if err != nil {
			return out, err
		}
		item.Kind = kind
		out.Items = append(out.Items, item)
		out.Total.Files += item.Files
		out.Total.Bytes += item.Bytes
	}
	return out, nil
}

func (s *Service) cleanupFiles(ctx context.Context, days int, output, dryRun bool) (CleanupItem, error) {
	if days <= 0 {
		return CleanupItem{}, nil
	}
	cond := `path NOT LIKE '.pi-output/%' AND path NOT LIKE '.context/%' AND path NOT LIKE '.skills/%'`
	for _, d := range s.extraSections(ctx, nil) {
		cond += " AND path NOT LIKE '" + d.Root + "/%'"
	}
	if output {
		cond = `path LIKE '.pi-output/%'`
	}
	if dryRun {
		var item CleanupItem
		err := s.Pool.QueryRow(ctx, `SELECT count(*), COALESCE(sum(size),0) FROM space_files
			WHERE modified_at < now() - make_interval(days => $1) AND `+cond, days).Scan(&item.Files, &item.Bytes)
		return item, err
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return CleanupItem{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `DELETE FROM space_files
		WHERE modified_at < now() - make_interval(days => $1) AND `+cond+`
		RETURNING user_id, path, size`, days)
	if err != nil {
		return CleanupItem{}, err
	}
	var item CleanupItem
	users := map[uuid.UUID]bool{}
	type gone struct {
		uid  uuid.UUID
		path string
	}
	var paths []gone
	for rows.Next() {
		var uid uuid.UUID
		var p string
		var size int64
		if err := rows.Scan(&uid, &p, &size); err != nil {
			rows.Close()
			return CleanupItem{}, err
		}
		item.Files++
		item.Bytes += size
		users[uid] = true
		paths = append(paths, gone{uid, p})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return CleanupItem{}, err
	}
	for uid := range users {
		if _, err := tx.Exec(ctx, `UPDATE spaces SET used_bytes = (SELECT COALESCE(sum(size),0) FROM space_files WHERE user_id = $1) WHERE user_id = $1`, uid); err != nil {
			return CleanupItem{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return CleanupItem{}, err
	}
	for _, g := range paths {
		_ = s.S3.Delete(ctx, Key(g.uid, g.path))
	}
	return item, nil
}

func (s *Service) cleanupBundles(ctx context.Context, days int, dryRun bool) (CleanupItem, error) {
	if days <= 0 {
		return CleanupItem{}, nil
	}
	refs := map[string]bool{}
	rows, err := s.Pool.Query(ctx, `SELECT skills_snapshot FROM catalog_items WHERE skills_snapshot IS NOT NULL
		UNION SELECT hash FROM space_sections
		UNION SELECT skills_hash FROM harness_sessions WHERE closed_at IS NULL AND skills_hash <> ''`)
	if err != nil {
		return CleanupItem{}, err
	}
	for rows.Next() {
		var h string
		if rows.Scan(&h) == nil && h != "" {
			refs[h] = true
		}
	}
	rows.Close()
	objs, err := s.S3.List(ctx, "skills/")
	if err != nil {
		return CleanupItem{}, err
	}
	var item CleanupItem
	for _, o := range objs {
		if !strings.HasSuffix(o.Key, ".tar.gz") || time.Since(o.LastModified) < time.Duration(days)*24*time.Hour {
			continue
		}
		hash := "sha256:" + strings.TrimSuffix(strings.TrimPrefix(o.Key, "skills/"), ".tar.gz")
		if refs[hash] {
			continue
		}
		item.Files++
		item.Bytes += o.Size
		if !dryRun {
			if err := s.S3.Delete(ctx, o.Key); err != nil {
				return item, err
			}
		}
	}
	return item, nil
}

// CleanupAll is the daily pass of the cleaner: the space files of every user.
func (s *Service) CleanupAll(ctx context.Context) (CleanupResult, error) {
	return s.Cleanup(ctx, s.Retention(ctx), []string{"output", "other"}, false)
}

// SweepBundles is the hourly pass of the worker.
func (s *Service) SweepBundles(ctx context.Context) (CleanupResult, error) {
	r := s.Retention(ctx)
	item, err := s.cleanupBundles(ctx, r.BundleDays, false)
	item.Kind = "bundles"
	return CleanupResult{Items: []CleanupItem{item}, Total: item}, err
}

// Reconcile drops the sections whose item is no longer connected. The worker
// calls it every ten minutes (arch A4).
func (s *Service) Reconcile(ctx context.Context) error {
	// the legacy context/ of the previous layout
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT user_id FROM space_files WHERE path LIKE 'context/%'`)
	if err != nil {
		return err
	}
	var users []uuid.UUID
	for rows.Next() {
		var uid uuid.UUID
		if rows.Scan(&uid) == nil {
			users = append(users, uid)
		}
	}
	rows.Close()
	for _, uid := range users {
		_ = s.DropLegacyContext(ctx, uid)
	}
	// a context section without a connected context
	rows, err = s.Pool.Query(ctx, `SELECT s.user_id FROM space_sections s
		LEFT JOIN user_connections u ON u.user_id = s.user_id AND u.item_type = 'context'
		WHERE s.section = 'context' AND u.user_id IS NULL`)
	if err != nil {
		return err
	}
	users = users[:0]
	for rows.Next() {
		var uid uuid.UUID
		if rows.Scan(&uid) == nil {
			users = append(users, uid)
		}
	}
	rows.Close()
	for _, uid := range users {
		_ = s.DropContext(ctx, uid)
	}
	// a delivered skills section without a connected item
	rows, err = s.Pool.Query(ctx, `SELECT s.user_id, s.item FROM space_sections s
		LEFT JOIN catalog_items c ON c.name = s.item
		LEFT JOIN user_connections u ON u.user_id = s.user_id AND u.item_id = c.id
		WHERE s.section = 'skills' AND (c.id IS NULL OR u.user_id IS NULL)`)
	if err != nil {
		return err
	}
	type stale struct {
		uid  uuid.UUID
		item string
	}
	var list []stale
	for rows.Next() {
		var x stale
		if rows.Scan(&x.uid, &x.item) == nil {
			list = append(list, x)
		}
	}
	rows.Close()
	for _, x := range list {
		_ = s.DropSkills(ctx, x.uid, x.item)
	}
	return nil
}
