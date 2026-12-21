package plugins

import (
	"encoding/json"
	"net/http"
	"strings"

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
	r.Post("/chat/users/{userId}/conversations", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		var in struct {
			Title string `json:"title"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		in.Title = strings.TrimSpace(in.Title)
		if in.Title == "" {
			in.Title = "Dashboard chat"
		}
		if s.ChatCreate == nil {
			return apperr.Unavailable("chat_unavailable", "chat bridge is not configured")
		}
		id, err := s.ChatCreate(r.Context(), uid, in.Title)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusCreated, map[string]any{"id": id, "title": in.Title})
		return nil
	}))
	r.Post("/chat/users/{userId}/conversations/{conversationId}/messages", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		conv, err := uuid.Parse(chi.URLParam(r, "conversationId"))
		if err != nil {
			return apperr.Unprocessable("invalid_conversation", "conversationId must be a UUID")
		}
		var in struct {
			Text    string          `json:"text"`
			Context json.RawMessage `json:"context"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if strings.TrimSpace(in.Text) == "" {
			return apperr.Unprocessable("invalid_text", "text is required")
		}
		if len(in.Context) > 16<<10 {
			return apperr.Unprocessable("context_too_large", "context is larger than 16 KB")
		}
		if s.ChatPost == nil {
			return apperr.Unavailable("chat_unavailable", "chat bridge is not configured")
		}
		id, err := s.ChatPost(r.Context(), uid, conv, in.Text, "web", in.Context)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusAccepted, map[string]any{"messageId": id})
		return nil
	}))
	r.Get("/chat/users/{userId}/messages/{messageId}/answer", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		msg, err := uuid.Parse(chi.URLParam(r, "messageId"))
		if err != nil {
			return apperr.Unprocessable("invalid_message", "messageId must be a UUID")
		}
		if s.ChatAnswer == nil {
			return apperr.Unavailable("chat_unavailable", "chat bridge is not configured")
		}
		status, text, errClass, errText, err := s.ChatAnswer(r.Context(), uid, msg)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"status": status, "text": text, "errorClass": errClass, "errorText": errText})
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
