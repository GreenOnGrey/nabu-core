package plugins

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

func (s *Service) sourceRoutes(r chi.Router) {
	r.Get("/sources", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		if _, err := s.Get(r.Context(), id); err != nil {
			return err
		}
		if s.ListSources == nil {
			return apperr.Unavailable("sources_unavailable", "sources are not configured")
		}
		out, err := s.ListSources(r.Context())
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, out)
		return nil
	}))
	r.Patch("/sources/{itemId}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		if _, err := s.Get(r.Context(), id); err != nil {
			return err
		}
		item, err := uuid.Parse(chi.URLParam(r, "itemId"))
		if err != nil {
			return apperr.BadRequest("invalid_id", "itemId is a UUID")
		}
		var in struct {
			Adapter    *string `json:"adapter"`
			CommSource *bool   `json:"commSource"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if s.SetSource == nil {
			return apperr.Unavailable("sources_unavailable", "sources are not configured")
		}
		if err := s.SetSource(r.Context(), item, in.Adapter, in.CommSource); err != nil {
			return err
		}
		httpx.NoContent(w)
		return nil
	}))
}

var _ = context.Background
