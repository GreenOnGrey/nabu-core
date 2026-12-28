// Project file API of the personal space (FTR.NAB.PRJ-0001 R8-R13).
package space

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

type projectFile struct {
	Path              string     `json:"path"`
	Name              string     `json:"name"`
	IsDir             bool       `json:"isDir"`
	Size              int64      `json:"size"`
	Revision          int64      `json:"revision"`
	CurrentRevisionID *uuid.UUID `json:"currentRevisionId,omitempty"`
	Origin            string     `json:"origin"`
	ReadonlyForAgent  bool       `json:"readonlyForAgent"`
	UpdatedAt         time.Time  `json:"updatedAt"`
	FileCount         int        `json:"fileCount,omitempty"`
	Deleted           bool       `json:"deleted,omitempty"`
	Conflict          bool       `json:"conflict,omitempty"`
}

type projectEntryState struct {
	EntryID   uuid.UUID
	Revision  *uuid.UUID
	Origin    string
	Readonly  bool
	Deleted   bool
	UpdatedAt time.Time
}

func projectBase(projectID string) string {
	return ".projects/" + projectID
}

func cleanProjectPath(raw string) (string, error) {
	p := strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	p = strings.TrimPrefix(p, "/")
	if p == "" {
		return "", nil
	}
	clean, err := CleanPath(p)
	if err != nil || clean != p {
		return "", apperr.Unprocessable("invalid_path", "invalid project file path")
	}
	return clean, nil
}

func (s *Service) projectEntry(ctx context.Context, uid uuid.UUID, fullPath string) (*projectEntryState, error) {
	var st projectEntryState
	err := s.Pool.QueryRow(ctx, `SELECT id, current_revision_id, origin, readonly_for_agent, deleted_at IS NOT NULL, updated_at
		FROM space_file_entries WHERE user_id = $1 AND path_key = $2`, uid, strings.ToLower(fullPath)).
		Scan(&st.EntryID, &st.Revision, &st.Origin, &st.Readonly, &st.Deleted, &st.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return &st, nil
}

// ProjectFileRoutes mounts the project file endpoints under /api/v1.
func (s *Service) ProjectFileRoutes(r chi.Router) {
	r.Get("/project-files/{projectId}/tree", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
		if err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil {
			return err
		}
		base := projectBase(pid.String())
		full := base
		if relPath != "" {
			full += "/" + relPath
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT path, size, modified_at FROM space_files
			WHERE user_id = $1 AND path LIKE $2 || '/%'`, p.UserID, full)
		if err != nil {
			return err
		}
		defer rows.Close()
		hidden := r.URL.Query().Get("showHidden") == "true"
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		type agg struct {
			projectFile
			files map[string]bool
		}
		entries := map[string]*agg{}
		var totalBytes int64
		var totalFiles int
		for rows.Next() {
			var filePath string
			var size int64
			var modified time.Time
			if err := rows.Scan(&filePath, &size, &modified); err != nil {
				return err
			}
			if !strings.HasPrefix(filePath, full+"/") {
				continue
			}
			rel := strings.TrimPrefix(filePath, full+"/")
			if !hidden && hasHiddenSegment(rel) {
				continue
			}
			if q != "" && !strings.Contains(strings.ToLower(rel), q) {
				continue
			}
			totalBytes += size
			totalFiles++
			parts := strings.Split(rel, "/")
			name := parts[0]
			entry := entries[name]
			if entry == nil {
				entry = &agg{projectFile: projectFile{Name: name, Path: joinRel(relPath, name), Origin: "cloud", UpdatedAt: modified}, files: map[string]bool{}}
				entries[name] = entry
			}
			if len(parts) == 1 {
				entry.IsDir = false
				entry.Size = size
				entry.UpdatedAt = modified
				entry.files[name] = true
				if st, err := s.projectEntry(r.Context(), p.UserID, filePath); err == nil {
					entry.Origin = st.Origin
					entry.ReadonlyForAgent = st.Readonly
					entry.CurrentRevisionID = st.Revision
					entry.Conflict = strings.Contains(strings.ToLower(name), "конфликт")
				}
			} else {
				entry.IsDir = true
				entry.Size += size
				entry.files[rel] = true
				if modified.After(entry.UpdatedAt) {
					entry.UpdatedAt = modified
				}
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		items := make([]projectFile, 0, len(entries))
		for _, e := range entries {
			if e.IsDir {
				e.FileCount = len(e.files)
			}
			items = append(items, e.projectFile)
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].IsDir != items[j].IsDir {
				return items[i].IsDir
			}
			return items[i].Name < items[j].Name
		})
		httpx.JSON(w, http.StatusOK, map[string]any{"items": items, "totalBytes": totalBytes, "totalFiles": totalFiles})
		return nil
	}))

	r.Put("/project-files/{projectId}/content", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
		if err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil || relPath == "" {
			if err != nil {
				return err
			}
			return apperr.Unprocessable("invalid_path", "path is required")
		}
		source := r.URL.Query().Get("source")
		if source == "" {
			source = "web"
		}
		base := projectBase(pid.String())
		fullPath := base + "/" + relPath
		state, _ := s.projectEntry(r.Context(), p.UserID, fullPath)
		if state != nil && state.Readonly && source != "sync" {
			return apperr.Forbidden("project_file_read_only", "the file is read-only for the agent and the web")
		}
		baseRevision := r.URL.Query().Get("baseRevision")
		if baseRevision != "" && (state == nil || state.Revision == nil || state.Revision.String() != baseRevision) {
			var current *projectFile
			if state != nil && state.Revision != nil {
				current = &projectFile{Path: relPath, CurrentRevisionID: state.Revision, Origin: state.Origin, ReadonlyForAgent: state.Readonly}
			}
			body := map[string]any{"error": map[string]any{"code": "file_revision_conflict", "message": "the file has a newer revision"}}
			if current != nil {
				body["current"] = current
			}
			httpx.JSON(w, http.StatusConflict, body)
			return nil
		}
		body := http.MaxBytesReader(w, r.Body, s.MaxFile)
		f, err := s.putWithoutNotify(r.Context(), p.UserID, fullPath, body, r.ContentLength, sourceActor(source))
		if err != nil {
			return err
		}
		origin := "cloud"
		if state != nil && state.Origin == "local" {
			origin = "local"
		} else if source == "sync" {
			origin = "local"
		}
		mode := "read_only"
		_ = s.Pool.QueryRow(r.Context(), `SELECT mode FROM project_workspace_state WHERE project_id = $1 AND user_id = $2`, pid, p.UserID).Scan(&mode)
		readonly := origin == "local" && mode != "full_access"
		revID, err := s.appendProjectRevision(r.Context(), p.UserID, pid, fullPath, f, origin, readonly, state, source)
		if err != nil {
			return err
		}
		s.changed(r.Context(), p.UserID)
		out := projectFileFromSpace(f)
		out.Path = relPath
		out.Origin = origin
		out.ReadonlyForAgent = readonly
		out.CurrentRevisionID = &revID
		httpx.JSON(w, http.StatusOK, out)
		return nil
	}))

	r.Get("/project-files/{projectId}/content", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
		if err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil || relPath == "" {
			if err != nil {
				return err
			}
			return apperr.Unprocessable("invalid_path", "path is required")
		}
		rc, f, err := s.Open(r.Context(), p.UserID, projectBase(pid.String())+"/"+relPath)
		if err != nil {
			return err
		}
		defer rc.Close()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.FormatInt(f.Size, 10))
		_, err = io.Copy(w, rc)
		return err
	}))

	r.Delete("/project-files/{projectId}/content", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
		if err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil || relPath == "" {
			if err != nil {
				return err
			}
			return apperr.Unprocessable("invalid_path", "path is required")
		}
		base := projectBase(pid.String())
		fullPath := base + "/" + relPath
		state, _ := s.projectEntry(r.Context(), p.UserID, fullPath)
		if state != nil && state.Readonly && r.URL.Query().Get("source") != "sync" {
			return apperr.Forbidden("project_file_read_only", "the file is read-only for the agent and the web")
		}
		baseRevision := r.URL.Query().Get("baseRevision")
		if baseRevision != "" && (state == nil || state.Revision == nil || state.Revision.String() != baseRevision) {
			return apperr.Conflict("file_revision_conflict", "the file has a newer revision")
		}
		if err := s.deleteWithoutNotify(r.Context(), p.UserID, fullPath); err != nil {
			return err
		}
		if state != nil {
			_, _ = s.Pool.Exec(r.Context(), `UPDATE space_file_entries SET deleted_at = now(), updated_at = now() WHERE id = $1`, state.EntryID)
		}
		s.changed(r.Context(), p.UserID)
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))

	r.Get("/project-files/{projectId}/changes", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
		if err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		base := projectBase(pid.String())
		var since time.Time
		if raw := r.URL.Query().Get("cursor"); raw != "" {
			if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
				since = parsed
			}
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT e.id, e.path, COALESCE(r.size, 0), e.origin, e.readonly_for_agent,
			e.current_revision_id, e.deleted_at IS NOT NULL, e.updated_at
			FROM space_file_entries e
			LEFT JOIN space_file_revisions r ON r.id = e.current_revision_id
			WHERE e.user_id = $1 AND e.project_id = $2 AND e.updated_at > $3
			ORDER BY e.updated_at LIMIT 500`, p.UserID, pid, since)
		if err != nil {
			return err
		}
		defer rows.Close()
		items := []projectFile{}
		cursor := r.URL.Query().Get("cursor")
		for rows.Next() {
			var id uuid.UUID
			var full string
			var size int64
			var origin string
			var ro, deleted bool
			var rev *uuid.UUID
			var updated time.Time
			if err := rows.Scan(&id, &full, &size, &origin, &ro, &rev, &deleted, &updated); err != nil {
				return err
			}
			rel := strings.TrimPrefix(full, base+"/")
			items = append(items, projectFile{
				Path: rel, Name: path.Base(rel), Size: size, Origin: origin, ReadonlyForAgent: ro,
				CurrentRevisionID: rev, Deleted: deleted, UpdatedAt: updated,
				Conflict: strings.Contains(strings.ToLower(rel), "конфликт"),
			})
			cursor = updated.Format(time.RFC3339Nano)
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"items": items, "cursor": cursor})
		return rows.Err()
	}))

	r.Get("/project-files/{projectId}/conflicts", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		if _, err := httpx.MustPrincipal(r); err != nil {
			return err
		}
		pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
		if err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT path FROM space_file_entries
			WHERE user_id = $1 AND project_id = $2 AND deleted_at IS NULL AND path ILIKE '%(конфликт%'`, mustPrincipalID(r), pid)
		if err != nil {
			return err
		}
		defer rows.Close()
		out := []map[string]any{}
		base := projectBase(pid.String())
		for rows.Next() {
			var p string
			if rows.Scan(&p) == nil {
				out = append(out, map[string]any{"path": strings.TrimPrefix(p, base+"/"), "kind": "conflict_copy"})
			}
		}
		httpx.JSON(w, http.StatusOK, out)
		return rows.Err()
	}))

	r.Post("/project-files/{projectId}/sync/lease", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		var in struct {
			ClientID string `json:"clientId"`
			Takeover bool   `json:"takeover"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil || in.ClientID == "" {
			return apperr.BadRequest("bad_request", "clientId is required")
		}
		pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
		if err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		now := time.Now()
		var existingClient string
		var expires time.Time
		err = s.Pool.QueryRow(r.Context(), `SELECT client_id, expires_at FROM project_sync_leases WHERE project_id = $1`, pid).Scan(&existingClient, &expires)
		if err == nil && existingClient != in.ClientID && expires.After(now) && !in.Takeover {
			return apperr.Conflict("sync_lease_busy", "another tab is syncing this project")
		}
		newExpiry := now.Add(2 * time.Minute)
		_, err = s.Pool.Exec(r.Context(), `INSERT INTO project_sync_leases (project_id, user_id, client_id, expires_at, updated_at)
			VALUES ($1, $2, $3, $4, now()) ON CONFLICT (project_id) DO UPDATE SET user_id = EXCLUDED.user_id, client_id = EXCLUDED.client_id,
			expires_at = EXCLUDED.expires_at, updated_at = now()`, pid, p.UserID, in.ClientID, newExpiry)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"projectId": pid, "clientId": in.ClientID, "expiresAt": newExpiry})
		return nil
	}))

	r.Post("/project-files/{projectId}/sync/complete", httpx.Handler(func(w http.ResponseWriter, _ *http.Request) error {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))
}

func mustPrincipalID(r *http.Request) uuid.UUID {
	p, _ := httpx.MustPrincipal(r)
	if p == nil {
		return uuid.Nil
	}
	return p.UserID
}

func (s *Service) upsertProjectEntry(ctx context.Context, uid, pid uuid.UUID, fullPath, origin string, readonly bool, state *projectEntryState) (uuid.UUID, *uuid.UUID, error) {
	if state == nil {
		var id uuid.UUID
		err := s.Pool.QueryRow(ctx, `INSERT INTO space_file_entries (user_id, project_id, path, path_key, origin, readonly_for_agent, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, now()) ON CONFLICT (user_id, path_key) DO UPDATE SET project_id = EXCLUDED.project_id,
			path = EXCLUDED.path, origin = EXCLUDED.origin, readonly_for_agent = EXCLUDED.readonly_for_agent, updated_at = now() RETURNING id`,
			uid, pid, fullPath, strings.ToLower(fullPath), origin, readonly).Scan(&id)
		return id, nil, err
	}
	_, err := s.Pool.Exec(ctx, `UPDATE space_file_entries SET project_id = $1, path = $2, origin = $3, readonly_for_agent = $4, updated_at = now() WHERE id = $5`,
		pid, fullPath, origin, readonly, state.EntryID)
	return state.EntryID, state.Revision, err
}

func (s *Service) appendProjectRevision(ctx context.Context, uid, pid uuid.UUID, fullPath string, f *File, origin string, readonly bool, state *projectEntryState, source string) (uuid.UUID, error) {
	entryID, oldRev, err := s.upsertProjectEntry(ctx, uid, pid, fullPath, origin, readonly, state)
	if err != nil {
		return uuid.Nil, err
	}
	sum, err := hex.DecodeString(f.SHA256)
	if err != nil {
		return uuid.Nil, err
	}
	var revID uuid.UUID
	err = s.Pool.QueryRow(ctx, `INSERT INTO space_file_revisions (entry_id, blob_key, size, sha256, base_revision_id, created_by)
		VALUES ($1, $2, $3, $4, $5, $6) RETURNING id`, entryID, Key(uid, fullPath), f.Size, sum, oldRev, source).Scan(&revID)
	if err != nil {
		return uuid.Nil, err
	}
	if _, err = s.Pool.Exec(ctx, `UPDATE space_file_entries SET current_revision_id = $1, deleted_at = NULL, updated_at = now() WHERE id = $2`, revID, entryID); err != nil {
		return uuid.Nil, err
	}
	return revID, nil
}

func sourceActor(source string) string {
	if source == "agent" {
		return "agent"
	}
	return "user"
}

func projectFileFromSpace(f *File) projectFile {
	return projectFile{Path: strings.TrimPrefix(f.Path, ".projects/"), Name: path.Base(f.Path), Size: f.Size, Origin: "cloud", UpdatedAt: f.ModifiedAt}
}

func joinRel(base, name string) string {
	if base == "" {
		return name
	}
	return base + "/" + name
}

func hasHiddenSegment(rel string) bool {
	for _, part := range strings.Split(rel, "/") {
		if strings.HasPrefix(part, ".") {
			return true
		}
	}
	return false
}
