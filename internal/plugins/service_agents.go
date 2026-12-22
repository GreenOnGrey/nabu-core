package plugins

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/services"
)

// serviceAgentRoutes lets a plugin keep the model of its service agent in
// sync with the settings of the plugin (FTR.NAB.MEM-0004 R4).
func (s *Service) serviceAgentRoutes(r chi.Router) {
	r.Put("/service-agents/{name}/model", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := s.Get(r.Context(), chi.URLParam(r, "id"))
		if err != nil {
			return err
		}
		name := chi.URLParam(r, "name")
		allowed := false
		for _, a := range p.Manifest.ServiceAgents {
			if a == name {
				allowed = true
				break
			}
		}
		if !allowed {
			return apperr.Forbidden("plugin_agent_not_allowed", "the plugin is not allowed to change this service agent").With("agent", name)
		}
		var in struct {
			ConnectionID string `json:"connectionId"`
			Model        string `json:"model"`
			Thinking     string `json:"thinking"`
			TimeoutSec   int    `json:"timeoutSec"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		var model any
		if in.ConnectionID == "" && in.Model == "" {
			model = nil
		} else {
			if _, err := uuid.Parse(in.ConnectionID); err != nil {
				return apperr.Unprocessable("invalid_model", "connectionId must be a UUID")
			}
			if in.Model == "" {
				return apperr.Unprocessable("invalid_model", "model is required")
			}
			choice := map[string]any{"connectionId": in.ConnectionID, "model": in.Model}
			if in.Thinking != "" {
				choice["thinking"] = in.Thinking
			}
			model = choice
		}
		raw, _ := json.Marshal(model)
		tag, err := s.Pool.Exec(r.Context(), `UPDATE service_agents
			SET config = jsonb_set(jsonb_set(COALESCE(config, '{}'::jsonb), '{model}', $2::jsonb),
				'{limits,timeoutSec}', to_jsonb(CASE WHEN $3 > 0 THEN $3 ELSE COALESCE((config->'limits'->>'timeoutSec')::int, 300) END)),
				updated_at = now()
			WHERE name = $1`, name, string(raw), in.TimeoutSec)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return apperr.NotFound("not_found", "service agent not found")
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"ok": true})
		return nil
	}))
}

// pluginForServiceAgent finds an enabled plugin that declares the service agent.
func (s *Service) pluginForServiceAgent(ctx context.Context, name string) (*Plugin, error) {
	list, err := s.List(ctx)
	if err != nil {
		return nil, err
	}
	for i := range list {
		p := &list[i]
		if !p.Enabled || p.Status == "incompatible" {
			continue
		}
		for _, a := range p.Manifest.ServiceAgents {
			if a == name {
				return p, nil
			}
		}
	}
	return nil, nil
}

// ServiceAgentRuns returns the recent runs of a service agent executed by a
// plugin. ok is false when the agent does not belong to an enabled plugin.
func (s *Service) ServiceAgentRuns(ctx context.Context, name string, limit int) ([]services.Run, bool) {
	p, err := s.pluginForServiceAgent(ctx, name)
	if err != nil {
		slog.WarnContext(ctx, "plugin service agent lookup", "agent", name, "err", err)
		return nil, false
	}
	if p == nil {
		return nil, false
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	path := "/internal/v1/service-agent-runs/" + url.PathEscape(name) + "?limit=" + strconv.Itoa(limit)
	var out httpx.List[services.Run]
	if _, err := s.callJSON(ctx, p, http.MethodGet, path, nil, &out, s.Timeout); err != nil {
		slog.WarnContext(ctx, "plugin service agent runs", "agent", name, "plugin", p.ID, "err", err)
		return []services.Run{}, true
	}
	if out.Items == nil {
		out.Items = []services.Run{}
	}
	return out.Items, true
}

// ServiceAgentStats returns the weekly run counters of a service agent
// executed by a plugin. ok is false when the agent does not belong to an
// enabled plugin.
func (s *Service) ServiceAgentStats(ctx context.Context, name string) (runsWeek, failedWeek int, ok bool) {
	p, err := s.pluginForServiceAgent(ctx, name)
	if err != nil || p == nil {
		return 0, 0, false
	}
	var out struct {
		RunsWeek   int `json:"runsWeek"`
		FailedWeek int `json:"failedWeek"`
	}
	path := "/internal/v1/service-agent-stats/" + url.PathEscape(name)
	if _, err := s.callJSON(ctx, p, http.MethodGet, path, nil, &out, s.Timeout); err != nil {
		slog.WarnContext(ctx, "plugin service agent stats", "agent", name, "plugin", p.ID, "err", err)
		return 0, 0, true
	}
	return out.RunsWeek, out.FailedWeek, true
}
