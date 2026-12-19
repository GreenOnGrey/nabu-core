// Package mcp is a minimal Model Context Protocol server (Streamable HTTP with
// JSON responses): the built-in MCP of Nabu through which personal agents
// keep memory, look at their space and manage scheduled tasks
// (FTR.NAB.CMN-0001 arch §4.2, tech §3.2a). Each session gets a signed token;
// its claims are the grant.
package mcp

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
)

// ProtocolVersion is the MCP revision implemented.
const ProtocolVersion = "2025-06-18"

// Grant is what a session may do: always on behalf of one user.
type Grant struct {
	UserID       uuid.UUID
	Conversation uuid.UUID // the conversation of the session (uuid.Nil for task runs)
	Channel      string    // channel of the current message: the default delivery of tasks
	TaskID       uuid.UUID // set in task runs
	// Scope is empty for a session of a personal or a group agent and
	// ScopeMemoryRun for a run of the collector of communications, which gets
	// only the tools of that scope (FTR.NAB.CMN-0003 tech §5); RunID is its run.
	Scope string
	RunID uuid.UUID
}

// ScopeMemoryRun is the scope of the token of a collector run.
const ScopeMemoryRun = "memory-run"

// Tool is an MCP tool.
type Tool struct {
	Name        string
	Description string
	InputSchema map[string]any
	ReadOnly    bool
	// Scope is the scope of sessions the tool is for: a tool is offered only
	// to grants of its scope.
	Scope string
	// Available hides the tool from the sessions it is not for (nil — for
	// everybody): the tools of the memory of communications exist only for
	// users who switched it on (FTR.NAB.CMN-0003 R22, tech §5.2).
	Available func(ctx context.Context, g Grant) bool
	// Summary renders the step shown in the chat ("Memory: saved …").
	Handler func(ctx context.Context, g Grant, args json.RawMessage) (string, error)
}

func (t Tool) offered(ctx context.Context, g Grant) bool {
	return t.Scope == g.Scope && (t.Available == nil || t.Available(ctx, g))
}

// ToolError is a tool failure reported to the agent as isError content.
type ToolError struct{ Msg string }

func (e *ToolError) Error() string { return e.Msg }

// ToolProvider returns the dynamic tools of a session (plugins, FTR.NAB.PLG-0001 R5).
type ToolProvider func(ctx context.Context, g Grant) []Tool

// Server serves the tools.
type Server struct {
	tools     []Tool
	providers []ToolProvider
	signer    *jwt.Signer
	// Allowed reports whether the user may still use the agent (not blocked).
	Allowed func(ctx context.Context, userID uuid.UUID) bool
	// ChannelOf is the channel of the conversation's latest user message: the
	// default delivery channel of tasks created there.
	ChannelOf func(ctx context.Context, conv uuid.UUID) string
	// Hold keeps a call of a tool that changes data until the user confirms
	// it (FTR.NAB.CMN-0002 R9: mail topics); held — the answer to the agent.
	Hold func(ctx context.Context, g Grant, tool string, args json.RawMessage) (answer string, held bool)
}

func (s *Server) toolsFor(ctx context.Context, g Grant) []Tool {
	out := append([]Tool(nil), s.tools...)
	for _, p := range s.providers {
		out = append(out, p(ctx, g)...)
	}
	return out
}

// Execute runs a tool for a grant (a confirmed call, tech §6).
func (s *Server) Execute(ctx context.Context, g Grant, name string, args json.RawMessage) (string, bool, error) {
	for _, t := range s.toolsFor(ctx, g) {
		if t.Name == name && t.offered(ctx, g) {
			out, err := t.Handler(ctx, g, args)
			if err != nil {
				return err.Error(), true, nil
			}
			return out, false, nil
		}
	}
	return "", true, &ToolError{Msg: "unknown tool " + name}
}

// NewServer creates a server that accepts tokens of the signer.
func NewServer(signer *jwt.Signer) *Server { return &Server{signer: signer} }

// Register adds tools.
func (s *Server) Register(tools ...Tool) { s.tools = append(s.tools, tools...) }

// RegisterProvider adds a source of dynamic tools (FTR.NAB.PLG-0001 R5).
func (s *Server) RegisterProvider(p ToolProvider) { s.providers = append(s.providers, p) }

// Tools lists the registered tools.
func (s *Server) Tools() []Tool { return s.tools }

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// ServeHTTP handles POST /internal/v1/mcp.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	c, err := s.signer.Verify(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), jwt.AudMCP)
	if err != nil || c.Subject != "builtin" {
		http.Error(w, "invalid token", http.StatusUnauthorized)
		return
	}
	g := Grant{Channel: c.Channel}
	g.UserID, _ = uuid.Parse(c.User)
	g.Conversation, _ = uuid.Parse(c.Conversation)
	g.TaskID, _ = uuid.Parse(c.Task)
	g.RunID, _ = uuid.Parse(c.Run)
	if c.HasScope(ScopeMemoryRun) {
		g.Scope = ScopeMemoryRun
	}
	if g.Channel == "" && g.Conversation != uuid.Nil && s.ChannelOf != nil {
		g.Channel = s.ChannelOf(r.Context(), g.Conversation)
	}
	if g.UserID == uuid.Nil || (s.Allowed != nil && !s.Allowed(r.Context(), g.UserID)) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}
	var req request
	if err := json.Unmarshal(body, &req); err != nil {
		writeRPC(w, nil, nil, &rpcErr{Code: -32700, Message: "parse error"})
		return
	}
	if len(req.ID) == 0 {
		w.WriteHeader(http.StatusAccepted) // notification
		return
	}
	res, rerr := s.dispatch(r.Context(), g, req)
	writeRPC(w, req.ID, res, rerr)
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func writeRPC(w http.ResponseWriter, id json.RawMessage, result any, e *rpcErr) {
	w.Header().Set("Content-Type", "application/json")
	resp := map[string]any{"jsonrpc": "2.0", "id": id}
	if e != nil {
		resp["error"] = e
	} else {
		resp["result"] = result
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *Server) dispatch(ctx context.Context, g Grant, req request) (any, *rpcErr) {
	switch req.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &p)
		v := p.ProtocolVersion
		if v == "" {
			v = ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": v,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]string{"name": "nabu", "version": "1.0.0"},
			"instructions": "Nabu platform tools: the user's long-term memory (memory_*), the personal space (space_info) " +
				"and scheduled tasks (task_*). Save to memory only durable facts and preferences of the user.",
		}, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		list := []map[string]any{}
		for _, t := range s.toolsFor(ctx, g) {
			if !t.offered(ctx, g) {
				continue
			}
			item := map[string]any{"name": t.Name, "description": t.Description, "inputSchema": t.InputSchema}
			if t.ReadOnly {
				item["annotations"] = map[string]any{"readOnlyHint": true}
			}
			list = append(list, item)
		}
		return map[string]any{"tools": list}, nil
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, &rpcErr{Code: -32602, Message: "invalid params"}
		}
		if len(p.Arguments) == 0 {
			p.Arguments = json.RawMessage("{}")
		}
		for _, t := range s.toolsFor(ctx, g) {
			if t.Name != p.Name || !t.offered(ctx, g) {
				continue
			}
			if !t.ReadOnly && s.Hold != nil {
				if answer, held := s.Hold(ctx, g, t.Name, p.Arguments); held {
					return toolResult(answer, false), nil
				}
			}
			out, err := t.Handler(ctx, g, p.Arguments)
			if err != nil {
				code := apperr.CodeOf(err)
				if code == "" {
					code = "uncoded"
				}
				// R28: the code tells an administrator what the agent hit, and the count is what an alert watches
				slog.WarnContext(ctx, "mcp tool refused", "tool", t.Name, "code", code, "err", err)
				metrics.MCPToolRefused.WithLabelValues(t.Name, code).Inc()
				return toolResult(err.Error(), true), nil
			}
			return toolResult(out, false), nil
		}
		return nil, &rpcErr{Code: -32602, Message: "unknown tool " + p.Name}
	default:
		return nil, &rpcErr{Code: -32601, Message: "method not found"}
	}
}

func toolResult(text string, isErr bool) map[string]any {
	return map[string]any{"content": []map[string]string{{"type": "text", "text": text}}, "isError": isErr}
}

// Schema builds an object input schema from properties and required names.
func Schema(props map[string]any, required ...string) map[string]any {
	s := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}
