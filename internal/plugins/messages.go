package plugins

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

func (s *Service) messageRoutes(r chi.Router) {
	r.Post("/messages", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		if _, err := s.Get(r.Context(), id); err != nil {
			return err
		}
		var in struct {
			UserId uuid.UUID       `json:"userId"`
			Title  string          `json:"title"`
			Text   string          `json:"text"`
			Card   json.RawMessage `json:"card"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if in.UserId == uuid.Nil {
			return apperr.Unprocessable("user_required", "userId is required")
		}
		if in.Text == "" {
			return apperr.Unprocessable("text_required", "text is required")
		}
		if s.PostMessage == nil {
			return apperr.Unavailable("message_delivery_unavailable", "message delivery is not configured")
		}
		if err := s.PostMessage(r.Context(), in.UserId, in.Title, in.Text, in.Card); err != nil {
			status := errorStatus(err)
			s.auditEvent(r.Context(), id, &in.UserId, false, "plugin.message", nil, map[string]any{"title": in.Title}, status, err.Error())
			return err
		}
		s.auditEvent(r.Context(), id, &in.UserId, false, "plugin.message", nil, map[string]any{"title": in.Title}, http.StatusCreated, "")
		httpx.JSON(w, http.StatusCreated, map[string]any{"ok": true})
		return nil
	}))
}

var _ = context.Background
