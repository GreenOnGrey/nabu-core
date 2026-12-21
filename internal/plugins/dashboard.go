package plugins

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// FTR.NAB.DSH-0002: internal endpoints used by the dashboards plugin for
// sharing groups and the owner's time zone.
func (s *Service) dashboardRoutes(r chi.Router) {
	h := httpx.Handler
	r.Get("/users/{userId}/groups", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT g.id, g.name, g.builtin = 'all'
			FROM user_group_members m JOIN user_groups g ON g.id = m.group_id
			WHERE m.user_id = $1 ORDER BY g.position, lower(g.name)`, uid)
		if err != nil {
			return err
		}
		defer rows.Close()
		groups := []map[string]any{}
		for rows.Next() {
			var id uuid.UUID
			var name string
			var all bool
			if err := rows.Scan(&id, &name, &all); err != nil {
				return err
			}
			groups = append(groups, map[string]any{"id": id, "title": name, "isAllUsers": all})
		}
		if err := rows.Err(); err != nil {
			return err
		}
		httpx.JSON(w, 200, map[string]any{"groups": groups})
		return nil
	}))
	r.Get("/users/{userId}/profile", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		var tz string
		if err := s.Pool.QueryRow(r.Context(), `SELECT COALESCE(NULLIF(timezone,''),'UTC') FROM users WHERE id=$1`, uid).Scan(&tz); err != nil {
			return apperr.NotFound("not_found", "user not found")
		}
		httpx.JSON(w, 200, map[string]any{"timezone": tz})
		return nil
	}))
}
