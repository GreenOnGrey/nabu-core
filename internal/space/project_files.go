// Project file API of the personal space (FTR.NAB.PRJ-0001 R8-R13).
package space

import (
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
	Path             string    `json:"path"`
	Name             string    `json:"name"`
	IsDir            bool      `json:"isDir"`
	Size             int64     `json:"size"`
	Revision         int64     `json:"revision"`
	Origin           string    `json:"origin"`
	ReadonlyForAgent bool      `json:"readonlyForAgent"`
	UpdatedAt        time.Time `json:"updatedAt"`
	FileCount        int       `json:"fileCount,omitempty"`
}

func projectBase(projectID string) string {
	return ProjectsDir + "/" + projectID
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

// ProjectFileRoutes mounts the project file endpoints under /api/v1.
func (s *Service) ProjectFileRoutes(r chi.Router) {
	r.Get("/project-files/{projectId}/tree", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		if _, err := uuid.Parse(chi.URLParam(r, "projectId")); err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil {
			return err
		}
		base := projectBase(chi.URLParam(r, "projectId"))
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
			rel := strings.TrimPrefix(filePath, base+"/")
			if rel == "" || !strings.HasPrefix(filePath, full+"/") && full != "" {
				continue
			}
			if full != "" {
				rel = strings.TrimPrefix(filePath, full+"/")
			}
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
			if ro, ok := s.projectFileReadOnly(r, p.UserID, base, e.Path); ok {
				e.ReadonlyForAgent = ro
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
		if _, err := uuid.Parse(chi.URLParam(r, "projectId")); err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil || relPath == "" {
			if err != nil {
				return err
			}
			return apperr.Unprocessable("invalid_path", "path is required")
		}
		base := projectBase(chi.URLParam(r, "projectId"))
		if ro, ok := s.projectFileReadOnly(r, p.UserID, base, relPath); ok && ro && r.URL.Query().Get("source") != "sync" {
			return apperr.Forbidden("project_file_read_only", "the file is read-only for the agent and the web")
		}
		body := http.MaxBytesReader(w, r.Body, s.MaxFile)
		f, err := s.Put(r.Context(), p.UserID, base+"/"+relPath, body, r.ContentLength, "user")
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, projectFileFromSpace(f))
		return nil
	}))

	r.Get("/project-files/{projectId}/content", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		if _, err := uuid.Parse(chi.URLParam(r, "projectId")); err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil || relPath == "" {
			if err != nil {
				return err
			}
			return apperr.Unprocessable("invalid_path", "path is required")
		}
		rc, f, err := s.Open(r.Context(), p.UserID, projectBase(chi.URLParam(r, "projectId"))+"/"+relPath)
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
		if _, err := uuid.Parse(chi.URLParam(r, "projectId")); err != nil {
			return apperr.NotFound("project_not_found", "project not found")
		}
		relPath, err := cleanProjectPath(r.URL.Query().Get("path"))
		if err != nil || relPath == "" {
			if err != nil {
				return err
			}
			return apperr.Unprocessable("invalid_path", "path is required")
		}
		base := projectBase(chi.URLParam(r, "projectId"))
		if ro, ok := s.projectFileReadOnly(r, p.UserID, base, relPath); ok && ro && r.URL.Query().Get("source") != "sync" {
			return apperr.Forbidden("project_file_read_only", "the file is read-only for the agent and the web")
		}
		if err := s.Delete(r.Context(), p.UserID, base+"/"+relPath); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))

	r.Post("/project-files/{projectId}/sync/lease", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		if _, err := httpx.MustPrincipal(r); err != nil {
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
		httpx.JSON(w, http.StatusOK, map[string]any{"projectId": pid, "clientId": in.ClientID, "expiresAt": time.Now().Add(2 * time.Minute)})
		return nil
	}))

	r.Post("/project-files/{projectId}/sync/complete", httpx.Handler(func(w http.ResponseWriter, _ *http.Request) error {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))
}

func (s *Service) projectFileReadOnly(r *http.Request, uid uuid.UUID, base, rel string) (bool, bool) {
	var ro bool
	err := s.Pool.QueryRow(r.Context(), `SELECT readonly_for_agent FROM space_file_entries
		WHERE user_id = $1 AND path_key = $2 AND deleted_at IS NULL`, uid, strings.ToLower(base+"/"+rel)).Scan(&ro)
	return ro, err == nil
}

func projectFileFromSpace(f *File) projectFile {
	return projectFile{Path: strings.TrimPrefix(f.Path, ProjectsDir+"/"), Name: path.Base(f.Path), Size: f.Size, Origin: "cloud", UpdatedAt: f.ModifiedAt}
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
