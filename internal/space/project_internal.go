package space

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// ProjectInternalRoutes serves internal project data for the projects plugin.
func (s *Service) ProjectInternalRoutes(r chi.Router) {
	r.Get("/internal/v1/projects/storage-usage", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		var total int64
		if err := s.Pool.QueryRow(r.Context(), `SELECT COALESCE(sum(size),0) FROM space_files WHERE path LIKE '.projects/%'`).Scan(&total); err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"bytesUsed": total})
		return nil
	}))
	r.Get("/internal/v1/projects/storage-usage/users", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		rows, err := s.Pool.Query(r.Context(), `SELECT user_id, COALESCE(sum(size),0) FROM space_files WHERE path LIKE '.projects/%' GROUP BY user_id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		out := map[string]int64{}
		for rows.Next() {
			var uid uuid.UUID
			var bytes int64
			if err := rows.Scan(&uid, &bytes); err != nil {
				return err
			}
			out[uid.String()] = bytes
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"users": out})
		return rows.Err()
	}))
	r.Get("/internal/v1/projects/{projectId}/file-state", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		uid, pid, err := projectInternalScope(r)
		if err != nil {
			return err
		}
		base := projectBase(pid.String())
		var mode, status string
		_ = s.Pool.QueryRow(r.Context(), `SELECT mode, status FROM project_workspace_state WHERE project_id = $1 AND user_id = $2`, pid, uid).Scan(&mode, &status)
		if mode == "" {
			mode, status = "read_only", "none"
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT f.path, f.size, f.modified_at,
			COALESCE(e.readonly_for_agent, false)
			FROM space_files f
			LEFT JOIN space_file_entries e ON e.user_id = f.user_id AND e.path_key = lower(f.path) AND e.deleted_at IS NULL
			WHERE f.user_id = $1 AND f.path LIKE $2 || '/%'`, uid, base)
		if err != nil {
			return err
		}
		defer rows.Close()
		files := []map[string]any{}
		for rows.Next() {
			var p string
			var size int64
			var modified any
			var readOnly bool
			if err := rows.Scan(&p, &size, &modified, &readOnly); err != nil {
				return err
			}
			rel := strings.TrimPrefix(p, base+"/")
			files = append(files, map[string]any{"path": rel, "name": rel, "isDir": false, "size": size, "readonlyForAgent": readOnly})
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"projectId": pid, "mountMode": mode, "mountStatus": status, "files": files})
		return rows.Err()
	}))
	r.Put("/internal/v1/projects/{projectId}/workspace-state", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		uid, pid, err := projectInternalScope(r)
		if err != nil {
			return err
		}
		var in struct {
			Mode          string `json:"mode"`
			Status        string `json:"status"`
			PausedByAdmin bool   `json:"pausedByAdmin"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
			return apperr.BadRequest("bad_request", "invalid JSON")
		}
		status := in.Status
		if in.PausedByAdmin || status == "" {
			status = "paused_by_admin"
		}
		if in.Mode == "" {
			in.Mode = "read_only"
		}
		_, err = s.Pool.Exec(r.Context(), `INSERT INTO project_workspace_state (project_id, user_id, mode, status, updated_at)
			VALUES ($1, $2, $3, $4, now()) ON CONFLICT (project_id) DO UPDATE SET mode = EXCLUDED.mode, status = EXCLUDED.status, updated_at = now()`, pid, uid, in.Mode, status)
		if err != nil {
			return err
		}
		// An unmounted project has no local files to protect; a mounted read-only
		// project protects its local files, while full access clears the lock.
		if status == "none" {
			_, err = s.Pool.Exec(r.Context(), `UPDATE space_file_entries SET readonly_for_agent = false
				WHERE user_id = $1 AND project_id = $2`, uid, pid)
		} else {
			_, err = s.Pool.Exec(r.Context(), `UPDATE space_file_entries SET readonly_for_agent = (origin = 'local' AND $3)
				WHERE user_id = $1 AND project_id = $2`, uid, pid, in.Mode != "full_access")
		}
		if err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))
	r.Delete("/internal/v1/projects/{projectId}/purge", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		uid, pid, err := projectInternalScope(r)
		if err != nil {
			return err
		}
		base := projectBase(pid.String())
		rows, err := s.Pool.Query(r.Context(), `DELETE FROM space_files WHERE user_id = $1 AND (path = $2 OR path LIKE $2 || '/%') RETURNING path`, uid, base)
		if err != nil {
			return err
		}
		var paths []string
		for rows.Next() {
			var p string
			if rows.Scan(&p) == nil {
				paths = append(paths, p)
			}
		}
		rows.Close()
		for _, p := range paths {
			_ = s.S3.Delete(r.Context(), Key(uid, p))
		}
		_, _ = s.Pool.Exec(r.Context(), `UPDATE spaces SET used_bytes = (SELECT COALESCE(sum(size),0) FROM space_files WHERE user_id = $1) WHERE user_id = $1`, uid)
		_, _ = s.Pool.Exec(r.Context(), `DELETE FROM conversations WHERE user_id = $1 AND project_id = $2`, uid, pid)
		_, _ = s.Pool.Exec(r.Context(), `DELETE FROM project_workspace_state WHERE project_id = $1`, pid)
		_, _ = s.Pool.Exec(r.Context(), `DELETE FROM space_file_entries WHERE user_id = $1 AND project_id = $2`, uid, pid)
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))
}

func projectInternalScope(r *http.Request) (uuid.UUID, uuid.UUID, error) {
	pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
	if err != nil {
		return uuid.Nil, uuid.Nil, apperr.NotFound("project_not_found", "project not found")
	}
	uid, err := uuid.Parse(r.URL.Query().Get("userId"))
	if err != nil {
		return uuid.Nil, uuid.Nil, apperr.BadRequest("bad_request", "userId is required")
	}
	return uid, pid, nil
}
