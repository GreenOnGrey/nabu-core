package plugins

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

func (s *Service) meetingRoutes(r chi.Router) {
	r.Post("/meetings/transcribe", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		if _, err := s.Get(r.Context(), id); err != nil {
			return err
		}
		if s.TranscribeMeeting == nil {
			return apperr.Unavailable("asr_unavailable", "the recogniser is not configured")
		}
		r.Body = http.MaxBytesReader(w, r.Body, 100<<20)
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			return apperr.BadRequest("invalid_multipart", "send the recording as multipart form field audio_file")
		}
		file, head, err := r.FormFile("audio_file")
		if err != nil {
			return apperr.BadRequest("invalid_file", "the field audio_file is required")
		}
		defer file.Close()
		language := r.FormValue("language")
		if language == "" {
			language = "auto"
		}
		tr, err := s.TranscribeMeeting(r.Context(), file, head.Filename, language, r.FormValue("key"))
		if err != nil {
			return apperr.Unavailable("asr_failed", err.Error())
		}
		httpx.JSON(w, http.StatusOK, tr)
		return nil
	}))
}
