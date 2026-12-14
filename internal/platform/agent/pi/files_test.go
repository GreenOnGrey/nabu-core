package pi

import (
	"slices"
	"testing"

	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
)

func codemodeReq(codemode bool) agent.SessionRequest {
	return agent.SessionRequest{
		Model: agent.ModelSpec{Provider: "nabu-test", ModelID: "m", Thinking: "off",
			Models: []agent.ModelDef{{ID: "m", ContextWindow: 32000, MaxTokens: 4096, Input: []string{"text"}, Tools: true, Codemode: codemode}}},
	}
}

// MDL-19 (FTR.NAB.CHAT-0001 R8, FTR.NAB.CMN-0001 tech §9):
// codemode adds the tool to defaultTools and fixes the mode in settings.json.
func TestSettingsCodemode(t *testing.T) {
	req := codemodeReq(true)
	req.Workspace = &agent.Workspace{ID: "w"}
	s := SettingsJSON(req, "/opt/ext")
	tools, _ := s["defaultTools"].([]string)
	if !slices.Contains(tools, "codemode") || !slices.Contains(tools, "read") || !slices.Contains(tools, "ls") {
		t.Fatalf("workspace tools: %v", tools)
	}
	cm, ok := s["codemode"].(map[string]any)
	if !ok || cm["mode"] != "on" || cm["inlineBudget"] != 0 {
		t.Fatalf("codemode settings: %#v", s["codemode"])
	}

	// without a workspace only codemode is declared (no built-in tools, SVC-05)
	req.Workspace = nil
	if got := SettingsJSON(req, "")["defaultTools"]; !slices.Equal(got.([]string), []string{"codemode"}) {
		t.Fatalf("without workspace: %v", got)
	}

	// a tool probe keeps its ls and does not write the codemode settings
	req = req.WithProbeTools()
	probe := SettingsJSON(req, "")
	if got := probe["defaultTools"]; !slices.Equal(got.([]string), []string{"ls"}) {
		t.Fatalf("probe tools: %v", got)
	}
	if _, ok := probe["codemode"]; ok {
		t.Fatalf("probe codemode settings: %#v", probe["codemode"])
	}

	// off: the previous settings and no codemode mode
	off := codemodeReq(false)
	off.Workspace = &agent.Workspace{ID: "w"}
	s = SettingsJSON(off, "/opt/ext")
	if !slices.Equal(s["defaultTools"].([]string), CodeTools) {
		t.Fatalf("off tools: %v", s["defaultTools"])
	}
	if _, ok := s["codemode"]; ok {
		t.Fatalf("codemode settings with codemode off: %#v", s["codemode"])
	}
	off.Workspace = nil
	if got := SettingsJSON(off, "")["defaultTools"]; len(got.([]string)) != 0 {
		t.Fatalf("off without workspace: %v", got)
	}
}

// MDL-19: deferred catalog servers are exposed as codemode when the model has
// the flag; direct servers (nabu and service runs) stay direct.
func TestMCPExposureCodemode(t *testing.T) {
	exposureOf := func(codemode bool) (string, string, string) {
		req := codemodeReq(codemode)
		req.MCP = []agent.MCPServer{{Name: "nb", Exposure: "direct"}, {Name: "doc", Exposure: "deferred"}, {Name: "def", Exposure: ""}}
		servers := MCPJSON(req)["mcpServers"].(map[string]any)
		return servers["nb"].(map[string]any)["exposure"].(string),
			servers["doc"].(map[string]any)["exposure"].(string),
			servers["def"].(map[string]any)["exposure"].(string)
	}
	if d, doc, def := exposureOf(true); d != "direct" || doc != "codemode" || def != "codemode" {
		t.Fatalf("with codemode: %s %s %s", d, doc, def)
	}
	if d, doc, def := exposureOf(false); d != "direct" || doc != "deferred" || def != "deferred" {
		t.Fatalf("without codemode: %s %s %s", d, doc, def)
	}
}
