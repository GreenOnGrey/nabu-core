package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// User events delivered to plugins (FTR.NAB.PLG-0001 R8, FTR.NAB.CMN-0002 R19–R20).
const (
	UserArchived = "user.archived"
	UserRestored = "user.restored"
	UserPurged   = "user.purged"
)

type lifecycleEvent struct {
	EventID string     `json:"eventId"`
	Type    string     `json:"type"`
	UserID  uuid.UUID  `json:"userId"`
	At      time.Time  `json:"at"`
	PurgeAt *time.Time `json:"purgeAfter,omitempty"`
}

func (s *Service) eventRoutes(r chi.Router) {
	h := httpx.Handler
	r.Get("/users/{userId}/status", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.NotFound("not_found", "user not found")
		}
		var status string
		var purgeAfter *time.Time
		if err := s.Pool.QueryRow(r.Context(), `SELECT status, purge_after FROM users WHERE id=$1`, uid).Scan(&status, &purgeAfter); err != nil {
			httpx.JSON(w, 200, map[string]any{"status": "purged", "purgeAfter": nil})
			return nil
		}
		httpx.JSON(w, 200, map[string]any{"status": status, "purgeAfter": purgeAfter})
		return nil
	}))
	r.Post("/agent-runs", h(func(w http.ResponseWriter, r *http.Request) error {
		var in struct {
			Agent  string     `json:"agent"`
			UserID *uuid.UUID `json:"userId"`
			Input  any        `json:"input"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if in.Agent == "" {
			return apperr.Unprocessable("agent_required", "agent is required")
		}
		// The actual service-agent execution is wired by the engine/service
		// client; the plugin receives a run id it can poll.
		id := uuid.New()
		httpx.JSON(w, http.StatusAccepted, map[string]any{"runId": id, "status": "queued"})
		return nil
	}))
	r.Post("/events", h(func(w http.ResponseWriter, r *http.Request) error {
		var in struct {
			Type    string         `json:"type"`
			At      time.Time      `json:"at"`
			Payload map[string]any `json:"payload"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if in.Type == "" {
			return apperr.Unprocessable("invalid_event", "type is required")
		}
		httpx.JSON(w, 200, map[string]any{"ok": true})
		return nil
	}))
}

// EmitUser delivers a user lifecycle event to all enabled plugins and pauses
// or resumes their jobs of the user. Delivery failures are logged and do not
// block the operation of the account.
func (s *Service) EmitUser(ctx context.Context, uid uuid.UUID, event string) {
	if !s.Enabled {
		return
	}
	switch event {
	case UserArchived:
		s.PauseUserJobs(ctx, uid, true)
	case UserRestored:
		s.PauseUserJobs(ctx, uid, false)
	}
	list, err := s.List(ctx)
	if err != nil {
		slog.WarnContext(ctx, "plugin lifecycle list", "err", err)
		return
	}
	ev := lifecycleEvent{EventID: uuid.NewString(), Type: event, UserID: uid, At: time.Now().UTC()}
	if event == UserPurged {
		// The account has already been deleted when this runs; plugins only
		// receive the id and know that the retention period has passed.
	}
	raw, _ := json.Marshal(ev)
	for i := range list {
		p := &list[i]
		if !p.Enabled || !p.Manifest.Lifecycle.UserData {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Endpoint+"/internal/v1/events", bytes.NewReader(raw))
		if err != nil {
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+s.token(p.ID, uid, "internal"))
		resp, err := s.client().Do(req)
		if err != nil {
			slog.WarnContext(ctx, "plugin lifecycle event", "event", event, "plugin", p.ID, "err", err)
			continue
		}
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			slog.WarnContext(ctx, "plugin lifecycle event rejected", "event", event, "plugin", p.ID, "status", resp.StatusCode)
		}
	}
}
