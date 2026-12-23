package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/services"
)

// User events delivered to plugins (FTR.NAB.PLG-0001 R8, FTR.NAB.CMN-0002 R19–R20).
const (
	UserArchived = "user.archived"
	UserRestored = "user.restored"
	UserPurged   = "user.purged"
)

// runTokenTTL is the lifetime of the MCP tokens of a service-agent run: at
// least 10 minutes, and the agent timeout plus a queue/grace margin for long
// runs.
func runTokenTTL(timeoutSec int) time.Duration {
	ttl := 10 * time.Minute
	if timeoutSec > 0 {
		if d := time.Duration(timeoutSec)*time.Second + 5*time.Minute; d > ttl {
			ttl = d
		}
	}
	return ttl
}

// agentRunCallerMCP returns the MCP servers of a plugin service-agent run
// (FTR.NAB.DSH-0002 R8): the plugin's own MCP in service scope and the
// owner's read-only catalog MCP servers through the core proxy.
func (s *Service) agentRunCallerMCP(ctx context.Context, p *Plugin, uid *uuid.UUID, ttl time.Duration) []services.CallerMCP {
	var out []services.CallerMCP
	if uid != nil && p.Manifest.MCP.URL != "" && p.Endpoint != "" {
		out = append(out, services.CallerMCP{Name: p.ID, URL: strings.TrimRight(p.Endpoint, "/") + p.Manifest.MCP.URL,
			Headers: map[string]string{"Authorization": "Bearer " + s.tokenConvTTL(p.ID, *uid, "service", uuid.Nil, ttl)}})
	}
	if uid != nil && s.UserReadOnlyMCP != nil {
		if servers, err := s.UserReadOnlyMCP(ctx, *uid, "", ttl); err == nil {
			out = append(out, servers...)
		}
	}
	return out
}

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
	r.Post("/users/emails", h(func(w http.ResponseWriter, r *http.Request) error {
		var in struct {
			UserIDs []uuid.UUID `json:"userIds"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if len(in.UserIDs) > 500 {
			return apperr.Unprocessable("too_many_users", "at most 500 userIds are allowed")
		}
		emails := map[string]string{}
		if len(in.UserIDs) == 0 {
			httpx.JSON(w, http.StatusOK, map[string]any{"emails": emails})
			return nil
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT id, COALESCE(email,'') FROM users WHERE id = ANY($1)`, in.UserIDs)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id uuid.UUID
			var email string
			if err := rows.Scan(&id, &email); err != nil {
				return err
			}
			emails[id.String()] = email
		}
		if err := rows.Err(); err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"emails": emails})
		return nil
	}))
	r.Post("/agent-runs", h(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		p, err := s.Get(r.Context(), id)
		if err != nil {
			return err
		}
		var in struct {
			Agent          string     `json:"agent"`
			UserID         *uuid.UUID `json:"userId"`
			Input          any        `json:"input"`
			IdempotencyKey string     `json:"idempotencyKey"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if in.Agent == "" {
			return apperr.Unprocessable("agent_required", "agent is required")
		}
		allowed := false
		for _, a := range p.Manifest.ServiceAgents {
			if a == in.Agent {
				allowed = true
				break
			}
		}
		if !allowed {
			s.auditEvent(r.Context(), id, in.UserID, false, "plugin.agent_run", nil, map[string]any{"agent": in.Agent}, http.StatusForbidden, "plugin_agent_not_allowed")
			return apperr.Forbidden("plugin_agent_not_allowed", "the plugin is not allowed to call this service agent").With("agent", in.Agent)
		}
		if s.Services == nil {
			return apperr.Unavailable("agent_unavailable", "service agents are not configured")
		}
		clientID, err := s.ensurePluginClient(r.Context(), p)
		if err != nil {
			return err
		}
		inputText := ""
		switch v := in.Input.(type) {
		case string:
			inputText = v
		default:
			b, _ := json.Marshal(v)
			inputText = string(b)
		}
		initiator := ""
		if in.UserID != nil {
			_ = s.Pool.QueryRow(r.Context(), `SELECT COALESCE(email,'') FROM users WHERE id=$1`, *in.UserID).Scan(&initiator)
		}
		cl := &httpx.Client{ID: clientID, Name: "plugin:" + p.ID, Agents: p.Manifest.ServiceAgents, CanDelegate: true}
		timeoutSec := 0
		if s.Services != nil {
			if ag, err := s.Services.Get(r.Context(), in.Agent); err == nil {
				timeoutSec = ag.Limits.TimeoutSec
			}
		}
		started, err := s.Services.Start(r.Context(), cl, in.Agent, services.RunInput{Input: inputText, Initiator: initiator, IdempotencyKey: in.IdempotencyKey,
			CallerMCP: s.agentRunCallerMCP(r.Context(), p, in.UserID, runTokenTTL(timeoutSec))})
		if err != nil {
			status := 400
			if e, ok := apperr.As(err); ok {
				status = e.Status
			}
			s.auditEvent(r.Context(), id, in.UserID, false, "plugin.agent_run", nil, map[string]any{"agent": in.Agent}, status, err.Error())
			return err
		}
		s.auditEvent(r.Context(), id, in.UserID, false, "plugin.agent_run", nil, map[string]any{"agent": in.Agent, "runId": started.RunID}, http.StatusAccepted, "")
		httpx.JSON(w, http.StatusAccepted, map[string]any{"runId": started.RunID, "eventsUrl": started.EventsURL, "eventsToken": started.EventsToken, "status": "queued"})
		return nil
	}))
	r.Get("/agent-runs/{runId}", h(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		runID, err := uuid.Parse(chi.URLParam(r, "runId"))
		if err != nil {
			return apperr.NotFound("not_found", "run not found")
		}
		var status string
		var summary, errText *string
		err = s.Pool.QueryRow(r.Context(), `SELECT r.status, r.summary, r.error_text FROM runs r
			JOIN service_clients c ON c.id = r.client_id WHERE r.id=$1 AND c.name=$2`, runID, "plugin:"+id).Scan(&status, &summary, &errText)
		if err != nil {
			return apperr.NotFound("not_found", "run not found")
		}
		httpx.JSON(w, 200, map[string]any{"runId": runID, "status": status, "summary": summary, "error": errText})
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

// EmitUser stores a user lifecycle event for every enabled plugin that keeps
// user data and tries to deliver it once; a failed delivery is retried by TickEvents
// with backoff (FTR.NAB.PLG-0001 R8).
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
	raw, _ := json.Marshal(ev)
	for i := range list {
		p := &list[i]
		if !p.Enabled || !p.Manifest.Lifecycle.UserData {
			continue
		}
		if _, err := s.Pool.Exec(ctx, `INSERT INTO plugin_events (event_id, plugin_id, type, user_id, payload)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT (event_id, plugin_id) DO NOTHING`, ev.EventID, p.ID, event, uid, string(raw)); err != nil {
			slog.WarnContext(ctx, "plugin event enqueue", "event", event, "plugin", p.ID, "err", err)
		}
	}
	s.TickEvents(ctx)
}

// TickEvents delivers pending plugin lifecycle events with retries.
func (s *Service) TickEvents(ctx context.Context) {
	if !s.Enabled {
		return
	}
	rows, err := s.Pool.Query(ctx, `SELECT e.id, e.plugin_id, e.event_id, e.type, e.user_id, e.payload, e.attempts, p.endpoint, p.enabled, p.manifest
		FROM plugin_events e JOIN plugins p ON p.id = e.plugin_id
		WHERE e.delivered_at IS NULL AND e.next_attempt_at <= now() AND e.attempts < 10
		ORDER BY e.next_attempt_at LIMIT 50`)
	if err != nil {
		slog.WarnContext(ctx, "plugin events query", "err", err)
		return
	}
	type pending struct {
		id, eventID, userID uuid.UUID
		pluginID, typ       string
		payload             []byte
		attempts            int
		endpoint            string
		enabled             bool
		manifest            []byte
	}
	var list []pending
	for rows.Next() {
		var e pending
		if err := rows.Scan(&e.id, &e.pluginID, &e.eventID, &e.typ, &e.userID, &e.payload, &e.attempts, &e.endpoint, &e.enabled, &e.manifest); err != nil {
			rows.Close()
			return
		}
		list = append(list, e)
	}
	rows.Close()
	for _, e := range list {
		if !e.enabled {
			_, _ = s.Pool.Exec(ctx, `UPDATE plugin_events SET next_attempt_at = now() + interval '1 minute' WHERE id=$1`, e.id)
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint+"/internal/v1/events", bytes.NewReader(e.payload))
		if err != nil {
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+s.token(e.pluginID, e.userID, "internal"))
		resp, callErr := s.client().Do(req)
		if callErr == nil {
			resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				_, _ = s.Pool.Exec(ctx, `UPDATE plugin_events SET delivered_at = now(), last_error = NULL WHERE id=$1`, e.id)
				continue
			}
			callErr = errors.New("plugin returned " + resp.Status)
		}
		attempts := e.attempts + 1
		delay := time.Duration(1<<min(attempts, 8)) * time.Second
		_, _ = s.Pool.Exec(ctx, `UPDATE plugin_events SET attempts=$2, next_attempt_at=now() + $3::interval, last_error=$4 WHERE id=$1`,
			e.id, attempts, delay, callErr.Error())
		slog.WarnContext(ctx, "plugin event delivery failed", "event", e.typ, "plugin", e.pluginID, "err", callErr)
	}
}

// ensurePluginClient creates or updates the service client of a plugin: runs of
// service agents reference service_clients (FTR.NAB.PLG-0001 R6).
func (s *Service) ensurePluginClient(ctx context.Context, p *Plugin) (uuid.UUID, error) {
	name := "plugin:" + p.ID
	agents := p.Manifest.ServiceAgents
	if agents == nil {
		agents = []string{}
	}
	var id uuid.UUID
	secret := []byte(p.SecretHash)
	if len(secret) == 0 {
		secret = []byte(uuid.NewString())
	}
	err := s.Pool.QueryRow(ctx, `INSERT INTO service_clients (name, client_id, secret_hash, agents, can_delegate, enabled)
		VALUES ($1,$2,$3,$4,true,true)
		ON CONFLICT (name) DO UPDATE SET agents=EXCLUDED.agents, enabled=true
		RETURNING id`, name, "plugin-"+p.ID, secret, agents).Scan(&id)
	return id, err
}
