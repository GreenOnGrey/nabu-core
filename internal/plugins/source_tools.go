package plugins

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

func (s *Service) sourceToolRoutes(r chi.Router) {
	r.Post("/sources/{itemId}/tools/{tool}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		if _, err := s.Get(r.Context(), id); err != nil {
			return err
		}
		itemID, err := uuid.Parse(chi.URLParam(r, "itemId"))
		if err != nil {
			return apperr.BadRequest("invalid_id", "itemId is a UUID")
		}
		var in struct {
			UserId uuid.UUID       `json:"userId"`
			Args   json.RawMessage `json:"args"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if in.UserId == uuid.Nil {
			return apperr.Unprocessable("user_required", "userId is required")
		}
		if s.CallSource == nil {
			return apperr.Unavailable("source_unavailable", "source calls are not configured")
		}
		if len(in.Args) == 0 {
			in.Args = json.RawMessage(`{}`)
		}
		text, err := s.CallSource(r.Context(), in.UserId, itemID, chi.URLParam(r, "tool"), in.Args)
		if err != nil {
			return apperr.Unavailable("source_call_failed", err.Error())
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"text": text})
		return nil
	}))
}
