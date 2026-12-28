package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
)

type toolCache struct {
	mu      sync.Mutex
	expires map[string]time.Time
	tools   map[string][]mcp.Tool
}

func (s *Service) cachedTools(plugin *Plugin) ([]mcp.Tool, bool) {
	s.cache.mu.Lock()
	defer s.cache.mu.Unlock()
	if s.cache.expires == nil {
		return nil, false
	}
	if t, ok := s.cache.expires[plugin.ID]; ok && time.Now().Before(t) {
		return s.cache.tools[plugin.ID], true
	}
	return nil, false
}

func (s *Service) storeTools(pluginID string, tools []mcp.Tool) {
	s.cache.mu.Lock()
	defer s.cache.mu.Unlock()
	if s.cache.tools == nil {
		s.cache.tools = map[string][]mcp.Tool{}
		s.cache.expires = map[string]time.Time{}
	}
	s.cache.tools[pluginID] = tools
	s.cache.expires[pluginID] = time.Now().Add(30 * time.Second)
}

// pluginTools loads tools/list from the MCP endpoint of a plugin.
func (s *Service) pluginTools(ctx context.Context, p *Plugin, uid uuid.UUID, scope string) ([]mcp.Tool, error) {
	if cached, ok := s.cachedTools(p); ok && scope != "service" {
		return cached, nil
	}
	if p.Manifest.MCP.URL == "" {
		return nil, nil
	}
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.Endpoint, "/")+p.Manifest.MCP.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", "Bearer "+s.token(p.ID, uid, scope))
	resp, err := s.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode >= 400 {
		return nil, errHTTP(resp.StatusCode)
	}
	var rpc struct {
		Result struct {
			Tools []struct {
				Name        string         `json:"name"`
				Description string         `json:"description"`
				InputSchema map[string]any `json:"inputSchema"`
				Annotations struct {
					ReadOnlyHint bool `json:"readOnlyHint"`
				} `json:"annotations"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &rpc); err != nil {
		return nil, err
	}
	out := make([]mcp.Tool, 0, len(rpc.Result.Tools))
	for _, t := range rpc.Result.Tools {
		t := t
		if t.Name == "" {
			continue
		}
		pid := p.ID
		name := t.Name
		out = append(out, mcp.Tool{
			Name:        t.Name,
			Description: t.Description,
			InputSchema: normalizeInputSchema(t.InputSchema),
			ReadOnly:    t.Annotations.ReadOnlyHint,
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				// Access is checked again on every call (FTR.NAB.PLG-0001 R4, R5).
				if s.Access == nil || !s.Access.PluginGranted(ctx, g.UserID, pid) {
					s.auditEvent(ctx, pid, &g.UserID, false, "tool.call", &pid, map[string]any{"tool": name}, http.StatusForbidden, "plugin_not_granted")
					return "", &mcp.ToolError{Msg: "plugin is not available"}
				}
				return s.callTool(ctx, pid, g.UserID, g.Conversation, name, args)
			},
		})
	}
	if scope != "service" {
		s.storeTools(p.ID, out)
	}
	return out, nil
}

// normalizeInputSchema guarantees an object inputSchema with properties for
// every plugin tool: MCP clients drop the whole server tool list when one tool
// has a null or malformed schema (FTR.NAB.PLG-0001 R5, qa PLG-35).
func normalizeInputSchema(schema map[string]any) map[string]any {
	out := make(map[string]any, len(schema)+2)
	for k, v := range schema {
		out[k] = v
	}
	out["type"] = "object"
	if _, ok := out["properties"].(map[string]any); !ok {
		out["properties"] = map[string]any{}
	}
	return out
}

type errHTTP int

func (e errHTTP) Error() string { return "HTTP " + http.StatusText(int(e)) }

// callTool invokes tools/call on the plugin MCP endpoint and audits the call.
func (s *Service) callTool(ctx context.Context, pluginID string, uid, conv uuid.UUID, name string, args json.RawMessage) (string, error) {
	p, err := s.Get(ctx, pluginID)
	if err != nil {
		return "", &mcp.ToolError{Msg: "plugin is not available"}
	}
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	reqBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": json.RawMessage(args)},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(p.Endpoint, "/")+p.Manifest.MCP.URL, bytes.NewReader(reqBody))
	if err != nil {
		return "", &mcp.ToolError{Msg: "plugin call failed"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	project := ""
	if conv != uuid.Nil && s.Pool != nil {
		var pid *uuid.UUID
		if err := s.Pool.QueryRow(ctx, `SELECT project_id FROM conversations WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL`, conv, uid).Scan(&pid); err == nil && pid != nil {
			project = pid.String()
		}
	}
	req.Header.Set("Authorization", "Bearer "+s.tokenConvProjectTTL(p.ID, uid, "user", conv, project, time.Minute))
	resp, err := s.client().Do(req)
	if err != nil {
		s.auditEvent(ctx, p.ID, &uid, false, name, &p.ID, json.RawMessage(args), http.StatusServiceUnavailable, err.Error())
		return "", &mcp.ToolError{Msg: "plugin service is unavailable"}
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 400 {
		s.auditEvent(ctx, p.ID, &uid, false, name, &p.ID, json.RawMessage(args), resp.StatusCode, resp.Status)
		return "", &mcp.ToolError{Msg: "plugin returned " + resp.Status}
	}
	var rpc struct {
		Result struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &rpc); err != nil {
		s.auditEvent(ctx, p.ID, &uid, false, name, &p.ID, json.RawMessage(args), http.StatusBadGateway, "invalid MCP response")
		return "", &mcp.ToolError{Msg: "plugin returned an invalid response"}
	}
	if rpc.Error != nil {
		s.auditEvent(ctx, p.ID, &uid, false, name, &p.ID, json.RawMessage(args), http.StatusBadGateway, rpc.Error.Message)
		return "", &mcp.ToolError{Msg: rpc.Error.Message}
	}
	var b strings.Builder
	for _, c := range rpc.Result.Content {
		if c.Type == "text" {
			b.WriteString(c.Text)
		}
	}
	out := b.String()
	if rpc.Result.IsError {
		s.auditEvent(ctx, p.ID, &uid, false, name, &p.ID, json.RawMessage(args), http.StatusBadRequest, out)
		return "", &mcp.ToolError{Msg: out}
	}
	s.auditEvent(ctx, p.ID, &uid, false, name, &p.ID, json.RawMessage(args), http.StatusOK, "")
	return out, nil
}

// MCPTools returns the tools of the enabled plugins granted to the session user.
func (s *Service) MCPTools(ctx context.Context, g mcp.Grant) []mcp.Tool {
	if !s.Enabled {
		return nil
	}
	list, err := s.List(ctx)
	if err != nil {
		slog.WarnContext(ctx, "plugin tools list", "err", err)
		return nil
	}
	seen := map[string]bool{}
	var out []mcp.Tool
	for i := range list {
		p := &list[i]
		if !p.Enabled || p.Status == "incompatible" || p.Manifest.MCP.URL == "" {
			continue
		}
		if s.Access == nil {
			continue
		}
		scope := "user"
		uid := g.UserID
		if g.Scope == mcp.ScopeMemoryRun {
			// A service run is started by a plugin through its own permission;
			// the plugin's tools are available to the collector without a group grant.
			scope = "service"
		} else if !s.Access.PluginGranted(ctx, uid, p.ID) {
			continue
		}
		tools, err := s.pluginTools(ctx, p, uid, scope)
		if err != nil {
			slog.WarnContext(ctx, "plugin tools", "plugin", p.ID, "err", err)
			continue
		}
		for _, t := range tools {
			if seen[t.Name] {
				slog.ErrorContext(ctx, "plugin tool conflict", "plugin", p.ID, "tool", t.Name)
				continue
			}
			seen[t.Name] = true
			out = append(out, t)
		}
	}
	return out
}
