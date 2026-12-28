package plugins

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
)

// FTR.NAB.PLG-0001 R5 (qa PLG-35): a plugin tool without inputSchema must not
// produce a null schema that breaks the whole Nabu MCP tool list.
func TestPluginToolsNormalizeInputSchema(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"tools":[
			{"name":"no_schema","description":"without schema"},
			{"name":"no_type","description":"without type","inputSchema":{"properties":{"q":{"type":"string"}}}},
			{"name":"wrong_type","description":"array schema","inputSchema":{"type":"array","items":{"type":"string"}}},
			{"name":"no_properties","description":"object without properties","inputSchema":{"type":"object"}},
			{"name":"full","description":"with schema","inputSchema":{"type":"object","properties":{"x":{"type":"string"}}}}
		]}}`))
	}))
	defer srv.Close()
	s := &Service{Signer: jwt.NewSigner("https://nabu", []byte("plugins-test-key"))}
	p := &Plugin{ID: "p", Endpoint: srv.URL, Manifest: Manifest{MCP: MCPManifest{URL: "/mcp"}}}
	tools, err := s.pluginTools(context.Background(), p, uuid.New(), "user")
	if err != nil {
		t.Fatal(err)
	}
	if len(tools) != 5 {
		t.Fatalf("tools = %d", len(tools))
	}
	for _, tool := range tools {
		if tool.InputSchema == nil || tool.InputSchema["type"] != "object" {
			t.Fatalf("%s schema = %#v", tool.Name, tool.InputSchema)
		}
		if _, ok := tool.InputSchema["properties"].(map[string]any); !ok {
			t.Fatalf("%s schema has no properties: %#v", tool.Name, tool.InputSchema)
		}
	}
	if got := tools[4].InputSchema["properties"].(map[string]any)["x"].(map[string]any)["type"]; got != "string" {
		t.Fatalf("provided schema changed: %#v", tools[4].InputSchema)
	}
}
