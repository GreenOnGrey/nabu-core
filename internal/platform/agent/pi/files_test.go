package pi

import (
	"encoding/json"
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

// FTR.NAB.PRJ-0001 R14 (qa PRJ-79): the workspace receives the project
// directory of a project topic separately from its root.
func TestWorkspaceProjectPathEnv(t *testing.T) {
	req := codemodeReq(false)
	req.Workspace = &agent.Workspace{ID: "w", URL: "http://relay/ws", Token: "tok", Root: "/work", ProjectPath: ".projects/abc"}
	env := Env(Layout{Root: "/tmp/session"}, req, Options{})
	if !slices.Contains(env, "NABU_WORKSPACE_PROJECT_PATH=.projects/abc") {
		t.Fatalf("project path env is missing: %v", env)
	}
	req.Workspace.ProjectPath = ""
	env = Env(Layout{Root: "/tmp/session"}, req, Options{})
	for _, item := range env {
		if len(item) >= len("NABU_WORKSPACE_PROJECT_PATH=") && item[:len("NABU_WORKSPACE_PROJECT_PATH=")] == "NABU_WORKSPACE_PROJECT_PATH=" {
			t.Fatalf("empty project path must not be passed: %s", item)
		}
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

// LIT-04, LIT-06, LIT-08 (FTR.NAB.CMN-0012 R1, R2): the provider gets the
// LiteLLM identity header from the session environment only when the
// connection forwards it and the session has an email.
func TestModelsJSONUserEmailHeaders(t *testing.T) {
	spec := agent.ModelSpec{Provider: "nabu-litellm", BaseURL: "http://litellm:4000/v1", API: "openai-completions",
		ModelID: "m", Models: []agent.ModelDef{{ID: "m"}}, SendUserEmail: true}
	req := agent.SessionRequest{Model: spec, LLMUserEmail: "i.ivanov@corp.ru", Secrets: agent.Secrets{LLMKey: "sk-test-0001"}}

	m := ModelsJSON(req.Model, req.LLMUserEmail)
	prov := m["providers"].(map[string]any)["nabu-litellm"].(map[string]any)
	headers, ok := prov["headers"].(map[string]string)
	if !ok || headers[agent.UserEmailHeader] != "${NABU_LLM_USER_EMAIL}" {
		t.Fatalf("headers: %#v", prov["headers"])
	}
	env := Env(NewLayout(t.TempDir(), ""), req, Options{Path: "/usr/bin"})
	if !slices.Contains(env, agent.UserEmailEnv+"=i.ivanov@corp.ru") {
		t.Fatalf("env: %v", env)
	}

	// the switch off, even with an email in the session: no header and no variable
	req.Model.SendUserEmail = false
	prov = ModelsJSON(req.Model, req.LLMUserEmail)["providers"].(map[string]any)["nabu-litellm"].(map[string]any)
	if _, ok := prov["headers"]; ok {
		t.Fatalf("header sent with the switch off: %#v", prov["headers"])
	}
	if env := Env(NewLayout(t.TempDir(), ""), req, Options{Path: "/usr/bin"}); slices.Contains(env, agent.UserEmailEnv+"=i.ivanov@corp.ru") {
		t.Fatalf("env sent with the switch off: %v", env)
	}

	// no email: no header even when the connection forwards identity
	req.Model.SendUserEmail = true
	prov = ModelsJSON(req.Model, "")["providers"].(map[string]any)["nabu-litellm"].(map[string]any)
	if _, ok := prov["headers"]; ok {
		t.Fatalf("header sent without email: %#v", prov["headers"])
	}
	if env := Env(NewLayout(t.TempDir(), ""), req, Options{Path: "/usr/bin"}); slices.Contains(env, agent.UserEmailEnv+"=") {
		t.Fatalf("empty env: %v", env)
	}
}

// LIT-01, LIT-04 (FTR.NAB.CMN-0012 R1): SendUserEmail survives the JSON
// request of worker → operator; without it the remote operator never sees the flag.
func TestSendUserEmailSurvivesSessionJSON(t *testing.T) {
	req := agent.SessionRequest{Model: agent.ModelSpec{Provider: "p", API: "openai-completions", BaseURL: "http://llm", ModelID: "m",
		SendUserEmail: true, Models: []agent.ModelDef{{ID: "m"}}}, LLMUserEmail: "i@corp.ru"}
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var back agent.SessionRequest
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if !back.Model.SendUserEmail || back.LLMUserEmail != "i@corp.ru" {
		t.Fatalf("decoded request: send=%v email=%q", back.Model.SendUserEmail, back.LLMUserEmail)
	}
}
