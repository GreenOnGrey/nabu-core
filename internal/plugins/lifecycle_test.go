package plugins

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/services"
)

// FTR.NAB.DSH-0002 R8: a plugin service-agent run gets the plugin MCP and the
// owner's read-only catalog MCP servers.
func TestAgentRunCallerMCPIncludesUserReadOnlyServers(t *testing.T) {
	s := &Service{Signer: jwt.NewSigner("https://nabu.test", []byte("0123456789abcdef0123456789abcdef"))}
	uid := uuid.New()
	called := false
	s.UserReadOnlyMCP = func(_ context.Context, got uuid.UUID, runID string, ttl time.Duration) ([]services.CallerMCP, error) {
		called = true
		if got != uid || runID != "" || ttl != 10*time.Minute {
			t.Fatalf("unexpected hook args: uid=%s runID=%q ttl=%s", got, runID, ttl)
		}
		return []services.CallerMCP{{Name: "jira", URL: "https://nabu.test/internal/v1/mcp-proxy/jira",
			Headers: map[string]string{"Authorization": "Bearer proxy-token"}}}, nil
	}
	p := &Plugin{ID: "dashboards", Endpoint: "http://dashboards:8080", Manifest: Manifest{MCP: MCPManifest{URL: "/mcp"}}}
	out := s.agentRunCallerMCP(context.Background(), p, &uid)
	if !called || len(out) != 2 {
		t.Fatalf("caller MCP: called=%v out=%+v", called, out)
	}
	if out[0].Name != "dashboards" || out[0].URL != "http://dashboards:8080/mcp" ||
		!strings.HasPrefix(out[0].Headers["Authorization"], "Bearer ") {
		t.Fatalf("plugin MCP: %+v", out[0])
	}
	if out[1].Name != "jira" || out[1].URL != "https://nabu.test/internal/v1/mcp-proxy/jira" ||
		out[1].Headers["Authorization"] != "Bearer proxy-token" {
		t.Fatalf("read-only MCP: %+v", out[1])
	}
}

func TestAgentRunCallerMCPWithoutUser(t *testing.T) {
	s := &Service{}
	called := false
	s.UserReadOnlyMCP = func(context.Context, uuid.UUID, string, time.Duration) ([]services.CallerMCP, error) {
		called = true
		return []services.CallerMCP{{Name: "jira"}}, nil
	}
	p := &Plugin{ID: "dashboards", Endpoint: "http://dashboards:8080", Manifest: Manifest{MCP: MCPManifest{URL: "/mcp"}}}
	if out := s.agentRunCallerMCP(context.Background(), p, nil); len(out) != 0 || called {
		t.Fatalf("without user: called=%v out=%+v", called, out)
	}
}
