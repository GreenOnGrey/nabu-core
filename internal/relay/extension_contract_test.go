package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent/fakellm"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent/pi"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
	"github.com/GreenOnGrey/nabu-core/internal/workspace"
)

// RLY-09, RLY-08 (K): the nabu-workspace extension runs Pi's built-in tools in
// a workspace that is connected to the relay by its own WebSocket. Requires
// NABU_PI_CMD (a real pi).
func TestExtensionThroughRelay(t *testing.T) {
	cmd := strings.Fields(os.Getenv("NABU_PI_CMD"))
	if len(cmd) == 0 {
		t.Skip("NABU_PI_CMD is not set")
	}
	signer := jwt.NewSigner("https://nabu", []byte("contract-key"))
	srv := NewServer(Config{Pod: "self", WaitConnect: 10 * time.Second}, signer, &memStore{m: map[string]string{}})
	r := chi.NewRouter()
	srv.Routes(r)
	hs := httptest.NewServer(r)
	defer hs.Close()

	root := t.TempDir()
	ws := &workspace.Workspace{Root: root, Token: "local", Env: workspace.CommandEnv(root)}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := &Client{URL: "ws" + strings.TrimPrefix(hs.URL, "http") + "/v1/workspaces/connect",
		Token:       signer.Issue(jwt.Claims{Audience: jwt.AudWorkspace, Workspace: "run-k", Kind: "sandbox"}, time.Hour),
		WorkspaceID: "run-k", Kind: "sandbox", Handler: ws.Handler(), HandlerToken: "local"}
	go func() { _ = client.Run(ctx) }()

	steps := []fakellm.ToolCall{
		{Name: "write", Args: map[string]any{"path": "notes/a.txt", "content": "hello from the agent\n"}},
		{Name: "read", Args: map[string]any{"path": "notes/a.txt"}},
		{Name: "bash", Args: map[string]any{"command": "echo done> b.txt"}},
		{Name: "grep", Args: map[string]any{"pattern": "hello"}},
		{Name: "edit", Args: map[string]any{"path": "notes/a.txt", "edits": []map[string]string{{"oldText": "hello", "newText": "hi"}}}},
		{Name: "ls", Args: map[string]any{"path": "notes"}},
		// RLY-11: a path as the shell of the workspace shows it
		{Name: "read", Args: map[string]any{"path": filepath.Join(root, "notes", "a.txt")}},
		// RLY-10: truncated output: Pi saves it in full, the extension moves the file into the workspace
		{Name: "bash", Args: map[string]any{"command": "seq 1 200000"}},
		// RLY-14: the folder of Pi's output is not for the agent's own files
		{Name: "write", Args: map[string]any{"path": ".pi-output/build_deck.py", "content": "print(1)\n"}},
		{Name: "write", Args: map[string]any{"path": "/work/.pi-output/deck.md", "content": "# deck\n"}},
	}
	refused := map[int]bool{8: true, 9: true}
	llm := &fakellm.Server{Key: "sk-k", Script: func(r fakellm.Request) *fakellm.Reply {
		if n := r.ToolResults(); n < len(steps) {
			return &fakellm.Reply{ToolCalls: []fakellm.ToolCall{steps[n]}}
		}
		return &fakellm.Reply{Text: "finished"}
	}}
	lsrv := httptest.NewServer(llm)
	defer lsrv.Close()

	ext, _ := filepath.Abs(filepath.Join("..", "..", "pi-extensions", "nabu-workspace"))
	rt := pi.Runtime{Command: cmd, Options: pi.Options{Path: os.Getenv("PATH"), ExtensionDir: ext}}
	req := agent.SessionRequest{Kind: agent.KindRun,
		Model: agent.ModelSpec{Provider: "nabu-k", API: "openai-completions", BaseURL: lsrv.URL, ModelID: "m", Thinking: "off",
			Models: []agent.ModelDef{{ID: "m", ContextWindow: 100000, MaxTokens: 8000, Input: []string{"text"}}}},
		Secrets: agent.Secrets{LLMKey: "sk-k"},
		Workspace: &agent.Workspace{ID: "run-k", URL: hs.URL + "/internal/v1/workspaces/run-k", Root: "/work",
			Token: signer.Issue(jwt.Claims{Audience: jwt.AudCall, Workspace: "run-k"}, time.Hour)}}
	s, err := pi.Start(ctx, rt, t.TempDir(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var results []agent.Event
	if err := s.Prompt(ctx, agent.PromptRequest{Text: "do the task"}, func(e agent.Event) {
		if e.Type == agent.EventToolResult {
			results = append(results, e)
		}
		if e.Type == agent.EventError {
			t.Errorf("error event %+v", e)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if len(results) != len(steps) {
		t.Fatalf("tool results %d: %+v", len(results), results)
	}
	for i, r := range results {
		if r.IsError != refused[i] {
			t.Errorf("%s: error %v: %s", steps[i].Name, r.IsError, r.Summary)
		}
		if refused[i] && !strings.Contains(r.Summary, "output_dir_reserved") {
			t.Errorf("RLY-14: %s", r.Summary)
		}
	}
	if b, _ := os.ReadFile(filepath.Join(root, "notes", "a.txt")); string(b) != "hi from the agent\n" {
		t.Fatalf("a.txt = %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(root, "b.txt")); !strings.HasPrefix(string(b), "done") {
		t.Fatalf("bash did not run in the workspace: %q", b)
	}
	if !strings.Contains(results[6].Summary, "hi from the agent") {
		t.Fatalf("read by the absolute path: %s", results[6].Summary)
	}
	// RLY-13: the model sees the working directory of the workspace, not the local one of Pi.
	sys := ""
	for _, m := range llm.Requests()[0].Messages {
		if m.Role == "system" {
			sys += m.Text()
		}
	}
	if !strings.Contains(sys, "<cwd>\n/work\n</cwd>") || strings.Contains(sys, "/cwd\n") {
		t.Fatalf("working directory in the system prompt: %q", sys)
	}
	if !strings.Contains(sys, ".pi-output holds the full output of your tools") {
		t.Fatalf("RLY-14: the rule of .pi-output in the system prompt: %q", sys)
	}
	if _, err := os.Stat(filepath.Join(root, ".pi-output", "build_deck.py")); err == nil {
		t.Fatal("RLY-14: the agent's file was written to .pi-output")
	}
	full, _ := filepath.Glob(filepath.Join(root, ".pi-output", "pi-*"))
	if len(full) != 1 {
		t.Fatalf("full output %v", full)
	}
	if b, _ := os.ReadFile(full[0]); !strings.HasSuffix(strings.TrimSpace(string(b)), "200000") {
		t.Fatalf("full output is not complete: %d bytes", len(b))
	}
}

// RLY-12: the model calls a deferred MCP tool by its name before tool_search
// loaded it: the extension loads it, and the repeated call runs; a tool that
// does not exist stays an error. Requires NABU_PI_CMD.
func TestExtensionLoadsDeferredTool(t *testing.T) {
	cmd := strings.Fields(os.Getenv("NABU_PI_CMD"))
	if len(cmd) == 0 {
		t.Skip("NABU_PI_CMD is not set")
	}
	signer := jwt.NewSigner("https://nabu", []byte("contract-key"))
	tools := mcp.NewServer(signer)
	tools.Register(mcp.Tool{Name: "echo", Description: "Echoes the text.", ReadOnly: true,
		InputSchema: mcp.Schema(map[string]any{"text": map[string]any{"type": "string"}}, "text"),
		Handler: func(_ context.Context, _ mcp.Grant, args json.RawMessage) (string, error) {
			var a struct{ Text string }
			_ = json.Unmarshal(args, &a)
			return "echo: " + a.Text, nil
		}})
	// listed is closed when Pi asks the server for its tools: the handshake the
	// test waits for before prompting (below).
	var listedOnce sync.Once
	listed := make(chan struct{})
	msrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var req struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(body, &req)
		if req.Method == "tools/list" {
			tools.ServeHTTP(w, r)
			listedOnce.Do(func() { close(listed) })
			return
		}
		tools.ServeHTTP(w, r)
	}))
	defer msrv.Close()
	token := signer.Issue(jwt.Claims{Audience: jwt.AudMCP, Subject: "builtin", User: uuid.NewString()}, time.Hour)

	srv := NewServer(Config{Pod: "self", WaitConnect: 10 * time.Second}, signer, &memStore{m: map[string]string{}})
	r := chi.NewRouter()
	srv.Routes(r)
	hs := httptest.NewServer(r)
	defer hs.Close()
	root := t.TempDir()
	ws := &workspace.Workspace{Root: root, Token: "local", Env: workspace.CommandEnv(root)}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := &Client{URL: "ws" + strings.TrimPrefix(hs.URL, "http") + "/v1/workspaces/connect",
		Token:       signer.Issue(jwt.Claims{Audience: jwt.AudWorkspace, Workspace: "run-d", Kind: "sandbox"}, time.Hour),
		WorkspaceID: "run-d", Kind: "sandbox", Handler: ws.Handler(), HandlerToken: "local"}
	go func() { _ = client.Run(ctx) }()

	calls := []fakellm.ToolCall{
		{Name: "mcp__tools__echo", Args: map[string]any{"text": "hi"}},
		{Name: "mcp__tools__echo", Args: map[string]any{"text": "hi"}},
		{Name: "mcp__tools__nope", Args: map[string]any{}},
	}
	// probe answers the prompt that waits for the deferred server (below).
	const probe = "wait for the tools"
	llm := &fakellm.Server{Key: "sk-d", Script: func(r fakellm.Request) *fakellm.Reply {
		if r.LastUser() == probe {
			return &fakellm.Reply{Text: "ready"}
		}
		if n := r.ToolResults(); n < len(calls) {
			return &fakellm.Reply{ToolCalls: []fakellm.ToolCall{calls[n]}}
		}
		return &fakellm.Reply{Text: "finished"}
	}}
	lsrv := httptest.NewServer(llm)
	defer lsrv.Close()

	ext, _ := filepath.Abs(filepath.Join("..", "..", "pi-extensions", "nabu-workspace"))
	rt := pi.Runtime{Command: cmd, Options: pi.Options{Path: os.Getenv("PATH"), ExtensionDir: ext}}
	req := agent.SessionRequest{Kind: agent.KindRun,
		Model: agent.ModelSpec{Provider: "nabu-d", API: "openai-completions", BaseURL: lsrv.URL, ModelID: "m", Thinking: "off",
			Models: []agent.ModelDef{{ID: "m", ContextWindow: 100000, MaxTokens: 8000, Input: []string{"text"}}}},
		MCP:     []agent.MCPServer{{Name: "tools", URL: msrv.URL, HeaderNames: []string{"Authorization"}, Exposure: "deferred"}},
		Secrets: agent.Secrets{LLMKey: "sk-d", MCPHeaders: map[string]map[string]string{"tools": {"Authorization": "Bearer " + token}}},
		Workspace: &agent.Workspace{ID: "run-d", URL: hs.URL + "/internal/v1/workspaces/run-d",
			Token: signer.Issue(jwt.Claims{Audience: jwt.AudCall, Workspace: "run-d"}, time.Hour)}}
	s, err := pi.Start(ctx, rt, t.TempDir(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// A deferred server is not awaited at a prompt (mcp.md, Tool exposure), so
	// the model could call its tool before the server connected: the extension
	// cannot load a name that is not in getAllTools yet. Wait for the handshake
	// and one prompt: Pi processes the tool list before that prompt's request,
	// so the tools are registered when the test calls them.
	select {
	case <-listed:
	case <-time.After(30 * time.Second):
		t.Fatal("the MCP server was not asked for its tools")
	}
	if err := s.Prompt(ctx, agent.PromptRequest{Text: probe}, func(agent.Event) {}); err != nil {
		t.Fatal(err)
	}
	var steps []agent.Event
	if err := s.Prompt(ctx, agent.PromptRequest{Text: "echo hi"}, func(e agent.Event) {
		if e.Type == agent.EventToolResult {
			steps = append(steps, e)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if len(steps) != 3 || steps[0].IsError || steps[0].Summary != pi.ToolLoaded || steps[1].IsError ||
		!steps[2].IsError || steps[2].Summary == pi.ToolLoaded {
		t.Fatalf("steps in the chat: %+v", steps)
	}
	last := llm.Requests()[len(llm.Requests())-1]
	var got []string
	for _, m := range last.Messages {
		if m.Role == "tool" {
			got = append(got, m.Text())
		}
	}
	if len(got) != 3 || !strings.Contains(got[0], "is loaded now") || got[1] != "echo: hi" || !strings.Contains(got[2], "not found") {
		t.Fatalf("tool results seen by the model: %q", got)
	}
}

// MDL-19, CONV-16 (K): a model with codemode gets the codemode tool
// and a deferred MCP server exposed as codemode; the script calls the MCP tool
// with the parent id of the call, and a direct call of the tool is answered
// with the hint to call it in a codemode script. Requires NABU_PI_CMD.
func TestCodemodeExposureWithPi(t *testing.T) {
	cmd := strings.Fields(os.Getenv("NABU_PI_CMD"))
	if len(cmd) == 0 {
		t.Skip("NABU_PI_CMD is not set")
	}
	signer := jwt.NewSigner("https://nabu", []byte("contract-key"))
	tools := mcp.NewServer(signer)
	tools.Register(mcp.Tool{Name: "echo", Description: "Echoes the text.", ReadOnly: true,
		InputSchema: mcp.Schema(map[string]any{"text": map[string]any{"type": "string"}}, "text"),
		Handler: func(_ context.Context, _ mcp.Grant, args json.RawMessage) (string, error) {
			var a struct{ Text string }
			_ = json.Unmarshal(args, &a)
			return "echo: " + a.Text, nil
		}})
	var listedOnce sync.Once
	listed := make(chan struct{})
	msrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		var req struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(body, &req)
		if req.Method == "tools/list" {
			tools.ServeHTTP(w, r)
			listedOnce.Do(func() { close(listed) })
			return
		}
		tools.ServeHTTP(w, r)
	}))
	defer msrv.Close()
	token := signer.Issue(jwt.Claims{Audience: jwt.AudMCP, Subject: "builtin", User: uuid.NewString()}, time.Hour)

	srv := NewServer(Config{Pod: "self", WaitConnect: 10 * time.Second}, signer, &memStore{m: map[string]string{}})
	r := chi.NewRouter()
	srv.Routes(r)
	hs := httptest.NewServer(r)
	defer hs.Close()
	root := t.TempDir()
	ws := &workspace.Workspace{Root: root, Token: "local", Env: workspace.CommandEnv(root)}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := &Client{URL: "ws" + strings.TrimPrefix(hs.URL, "http") + "/v1/workspaces/connect",
		Token:       signer.Issue(jwt.Claims{Audience: jwt.AudWorkspace, Workspace: "run-c", Kind: "sandbox"}, time.Hour),
		WorkspaceID: "run-c", Kind: "sandbox", Handler: ws.Handler(), HandlerToken: "local"}
	go func() { _ = client.Run(ctx) }()

	calls := []fakellm.ToolCall{
		{Name: "codemode", Args: map[string]any{"code": `const r = await tools.mcp__tools__echo({ text: "hi" }); return JSON.stringify(r);`}},
		{Name: "mcp__tools__echo", Args: map[string]any{"text": "hi"}},
		{Name: "mcp__tools__echo", Args: map[string]any{"text": "hi"}},
	}
	const probe = "wait for the tools"
	llm := &fakellm.Server{Key: "sk-c", Script: func(r fakellm.Request) *fakellm.Reply {
		if r.LastUser() == probe {
			return &fakellm.Reply{Text: "ready"}
		}
		if n := r.ToolResults(); n < len(calls) {
			return &fakellm.Reply{ToolCalls: []fakellm.ToolCall{calls[n]}}
		}
		return &fakellm.Reply{Text: "finished"}
	}}
	lsrv := httptest.NewServer(llm)
	defer lsrv.Close()

	ext, _ := filepath.Abs(filepath.Join("..", "..", "pi-extensions", "nabu-workspace"))
	rt := pi.Runtime{Command: cmd, Options: pi.Options{Path: os.Getenv("PATH"), ExtensionDir: ext}}
	req := agent.SessionRequest{Kind: agent.KindRun,
		Model: agent.ModelSpec{Provider: "nabu-c", API: "openai-completions", BaseURL: lsrv.URL, ModelID: "m", Thinking: "off",
			Models: []agent.ModelDef{{ID: "m", ContextWindow: 100000, MaxTokens: 8000, Input: []string{"text"}, Tools: true, Codemode: true}}},
		MCP:     []agent.MCPServer{{Name: "tools", URL: msrv.URL, HeaderNames: []string{"Authorization"}, Exposure: "deferred"}},
		Secrets: agent.Secrets{LLMKey: "sk-c", MCPHeaders: map[string]map[string]string{"tools": {"Authorization": "Bearer " + token}}},
		Workspace: &agent.Workspace{ID: "run-c", URL: hs.URL + "/internal/v1/workspaces/run-c",
			Token: signer.Issue(jwt.Claims{Audience: jwt.AudCall, Workspace: "run-c"}, time.Hour)}}
	sessionRoot := t.TempDir()
	s, err := pi.Start(ctx, rt, sessionRoot, req)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// the files of the session: the codemode tool and mode, the MCP server as codemode
	var settings struct {
		DefaultTools []string       `json:"defaultTools"`
		Codemode     map[string]any `json:"codemode"`
	}
	readJSONFile(t, filepath.Join(sessionRoot, "agent", "settings.json"), &settings)
	if !slices.Contains(settings.DefaultTools, "codemode") || settings.Codemode["mode"] != "on" || settings.Codemode["inlineBudget"] != float64(0) {
		t.Fatalf("settings.json: %+v", settings)
	}
	var mcpCfg struct {
		MCPServers map[string]struct {
			Exposure string `json:"exposure"`
		} `json:"mcpServers"`
	}
	readJSONFile(t, filepath.Join(sessionRoot, "agent", "mcp.json"), &mcpCfg)
	if mcpCfg.MCPServers["tools"].Exposure != "codemode" {
		t.Fatalf("mcp.json: %+v", mcpCfg)
	}

	select {
	case <-listed:
	case <-time.After(30 * time.Second):
		t.Fatal("the MCP server was not asked for its tools")
	}
	if err := s.Prompt(ctx, agent.PromptRequest{Text: probe}, func(agent.Event) {}); err != nil {
		t.Fatal(err)
	}
	var callsEv, results []agent.Event
	if err := s.Prompt(ctx, agent.PromptRequest{Text: "run it"}, func(e agent.Event) {
		switch e.Type {
		case agent.EventToolCall:
			callsEv = append(callsEv, e)
		case agent.EventToolResult:
			results = append(results, e)
		}
	}); err != nil {
		t.Fatal(err)
	}
	var codemodeRes, directRes, repeatRes, nestedRes *agent.Event
	for i := range results {
		r := &results[i]
		switch {
		case r.Name == "codemode" && r.Parent == "":
			codemodeRes = r
		case r.Name == "mcp__tools__echo" && r.Parent != "":
			nestedRes = r
		case r.Name == "mcp__tools__echo" && r.Parent == "" && directRes == nil:
			directRes = r
		case r.Name == "mcp__tools__echo" && r.Parent == "":
			repeatRes = r
		}
	}
	if codemodeRes == nil || codemodeRes.IsError || !strings.Contains(codemodeRes.Summary, "echo: hi") {
		t.Fatalf("codemode result: %+v", codemodeRes)
	}
	if nestedRes == nil || nestedRes.IsError || nestedRes.Summary != "echo: hi" {
		t.Fatalf("nested result: %+v", nestedRes)
	}
	if directRes == nil || directRes.IsError || directRes.Summary != pi.ToolCodemode {
		t.Fatalf("direct codemode tool call: %+v", directRes)
	}
	if repeatRes == nil || repeatRes.IsError || repeatRes.Summary != pi.ToolCodemode {
		t.Fatalf("a repeated direct codemode tool call is a hint: %+v", repeatRes)
	}
	var nested *agent.Event
	for i := range callsEv {
		if callsEv[i].Name == "mcp__tools__echo" && callsEv[i].Parent != "" {
			nested = &callsEv[i]
		}
	}
	if nested == nil || nested.ID != nested.Parent+"/1" {
		t.Fatalf("nested tool call: %+v", callsEv)
	}
	last := llm.Requests()[len(llm.Requests())-1]
	var got []string
	for _, m := range last.Messages {
		if m.Role == "tool" {
			got = append(got, m.Text())
		}
	}
	if len(got) != 3 || !strings.Contains(got[0], "echo: hi") || !strings.Contains(got[1], "codemode script") ||
		!strings.Contains(got[2], "codemode script") {
		t.Fatalf("tool results seen by the model: %q", got)
	}
}

// RLY-09: Pi advertises its skills in the agent directory, outside the
// workspace; read serves that directory locally, not through the relay. Other
// files of the agent directory stay out of reach. Requires NABU_PI_CMD.
func TestExtensionReadsAgentSkill(t *testing.T) {
	cmd := strings.Fields(os.Getenv("NABU_PI_CMD"))
	if len(cmd) == 0 {
		t.Skip("NABU_PI_CMD is not set")
	}
	signer := jwt.NewSigner("https://nabu", []byte("contract-key"))
	srv := NewServer(Config{Pod: "self", WaitConnect: 10 * time.Second}, signer, &memStore{m: map[string]string{}})
	r := chi.NewRouter()
	srv.Routes(r)
	hs := httptest.NewServer(r)
	defer hs.Close()

	wsRoot := t.TempDir()
	ws := &workspace.Workspace{Root: wsRoot, Token: "local", Env: workspace.CommandEnv(wsRoot)}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client := &Client{URL: "ws" + strings.TrimPrefix(hs.URL, "http") + "/v1/workspaces/connect",
		Token:       signer.Issue(jwt.Claims{Audience: jwt.AudWorkspace, Workspace: "run-s", Kind: "sandbox"}, time.Hour),
		WorkspaceID: "run-s", Kind: "sandbox", Handler: ws.Handler(), HandlerToken: "local"}
	go func() { _ = client.Run(ctx) }()

	agentRoot := t.TempDir()
	skillsSrc := t.TempDir()
	if err := os.MkdirAll(filepath.Join(skillsSrc, "demo"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillsSrc, "demo", "SKILL.md"), []byte("# demo\nskill body\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	skillPath := filepath.Join(agentRoot, "agent", "skills", "demo", "SKILL.md")
	modelsPath := filepath.Join(agentRoot, "agent", "models.json")
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("secret outside\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	escapePath := filepath.Join(agentRoot, "agent", "skills", "escape", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(escapePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, escapePath); err != nil {
		t.Fatal(err)
	}
	steps := []fakellm.ToolCall{
		{Name: "read", Args: map[string]any{"path": skillPath}},
		{Name: "read", Args: map[string]any{"path": modelsPath}},
		{Name: "read", Args: map[string]any{"path": escapePath}},
	}
	llm := &fakellm.Server{Key: "sk-s", Script: func(r fakellm.Request) *fakellm.Reply {
		if n := r.ToolResults(); n < len(steps) {
			return &fakellm.Reply{ToolCalls: []fakellm.ToolCall{steps[n]}}
		}
		return &fakellm.Reply{Text: "finished"}
	}}
	lsrv := httptest.NewServer(llm)
	defer lsrv.Close()

	ext, _ := filepath.Abs(filepath.Join("..", "..", "pi-extensions", "nabu-workspace"))
	rt := pi.Runtime{Command: cmd, Options: pi.Options{Path: os.Getenv("PATH"), ExtensionDir: ext, SkillsDir: skillsSrc}}
	req := agent.SessionRequest{Kind: agent.KindChat,
		Model: agent.ModelSpec{Provider: "nabu-s", API: "openai-completions", BaseURL: lsrv.URL, ModelID: "m", Thinking: "off",
			Models: []agent.ModelDef{{ID: "m", ContextWindow: 100000, MaxTokens: 8000, Input: []string{"text"}}}},
		Secrets: agent.Secrets{LLMKey: "sk-s"},
		Skills:  &agent.Skills{Hash: "sha256:" + strings.Repeat("a", 64), Names: []string{"demo"}},
		Workspace: &agent.Workspace{ID: "run-s", URL: hs.URL + "/internal/v1/workspaces/run-s", Root: "/work",
			Token: signer.Issue(jwt.Claims{Audience: jwt.AudCall, Workspace: "run-s"}, time.Hour)}}
	s, err := pi.Start(ctx, rt, agentRoot, req)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var results []agent.Event
	if err := s.Prompt(ctx, agent.PromptRequest{Text: "read the skill"}, func(e agent.Event) {
		if e.Type == agent.EventToolResult {
			results = append(results, e)
		}
		if e.Type == agent.EventError {
			t.Errorf("error event %+v", e)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if len(results) != 3 {
		t.Fatalf("tool results %d: %+v", len(results), results)
	}
	if results[0].IsError || !strings.Contains(results[0].Summary, "skill body") {
		t.Fatalf("agent skill read: %+v", results[0])
	}
	if !results[1].IsError {
		t.Fatalf("agent config file must stay outside read: %+v", results[1])
	}
	if !results[2].IsError || strings.Contains(results[2].Summary, "secret outside") || !strings.Contains(results[2].Summary, "path_outside_workspace") {
		t.Fatalf("skill symlink escape: %+v", results[2])
	}
}

func readJSONFile(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}
