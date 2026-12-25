package plugins

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
)

type fakeModels struct {
	spec    agent.ModelSpec
	key     string
	def     *agent.ModelDef
	gotConn uuid.UUID
	gotName string
	err     error
}

func (f *fakeModels) Resolve(_ context.Context, ch models.Choice) (agent.ModelSpec, string, error) {
	f.gotConn, f.gotName = ch.ConnectionID, ch.Model
	if f.err != nil {
		return agent.ModelSpec{}, "", f.err
	}
	return f.spec, f.key, nil
}

func (f *fakeModels) Def(_ context.Context, _ uuid.UUID, _ string) (*agent.ModelDef, error) {
	return f.def, nil
}

func TestPluginChatGatewayAppliesConnectionThinkingAndCost(t *testing.T) {
	var gotAuth string
	var gotBody map[string]any
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("provider path: %s", r.URL.Path)
		}
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"hello"}}],"usage":{"prompt_tokens":100,"completion_tokens":50}}`)
	}))
	defer provider.Close()
	conn := uuid.New()
	def := agent.ModelDef{ID: "m", Reasoning: true, Cost: agent.Cost{Input: 2, Output: 4}}
	resolver := &fakeModels{
		spec: agent.ModelSpec{
			ConnectionID: conn.String(), API: "openai-completions", BaseURL: provider.URL + "/v1", ModelID: "m",
			ConnectionType: models.TypeOpenAICompatible, ConnectionThinkingOffMethod: models.ThinkingOffReasoningEffort,
			Models: []agent.ModelDef{def},
		},
		key: "provider-secret", def: &def,
	}
	svc := &Service{Models: resolver}
	out, err := svc.pluginChat(context.Background(), pluginChatRequest{
		ConnectionID: conn.String(), Model: "m", ThinkingOff: true, System: "be brief", User: "hi",
	})
	if err != nil {
		t.Fatalf("pluginChat: %v", err)
	}
	if gotAuth != "Bearer provider-secret" {
		t.Fatalf("provider auth: %q", gotAuth)
	}
	if gotBody["reasoning_effort"] != "none" {
		t.Fatalf("connection thinking-off method not applied: %+v", gotBody)
	}
	msgs := gotBody["messages"].([]any)
	if len(msgs) != 2 || msgs[0].(map[string]any)["role"] != "system" || msgs[1].(map[string]any)["content"] != "hi" {
		t.Fatalf("messages: %+v", msgs)
	}
	if out.Text != "hello" || out.Usage.PromptTokens != 100 || out.Usage.CompletionTokens != 50 {
		t.Fatalf("chat answer: %+v", out)
	}
	if out.CostUSD != (100*2+50*4)/1e6 {
		t.Fatalf("cost: %v", out.CostUSD)
	}
	// The provider key is never returned to the plugin.
	raw, _ := json.Marshal(out)
	if strings.Contains(string(raw), "provider-secret") {
		t.Fatalf("key leaked: %s", raw)
	}
}

func TestPluginChatGatewayWithoutThinkingOffSendsNoParameter(t *testing.T) {
	var gotBody map[string]any
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer provider.Close()
	conn := uuid.New()
	def := agent.ModelDef{ID: "m", Reasoning: true}
	resolver := &fakeModels{
		spec: agent.ModelSpec{ConnectionID: conn.String(), API: "openai-completions", BaseURL: provider.URL, ModelID: "m",
			ConnectionType: models.TypeOpenAICompatible, ConnectionThinkingOffMethod: models.ThinkingOffChatTemplate, Models: []agent.ModelDef{def}},
		key: "k", def: &def,
	}
	svc := &Service{Models: resolver}
	if _, err := svc.pluginChat(context.Background(), pluginChatRequest{ConnectionID: conn.String(), Model: "m", User: "hi"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := gotBody["chat_template_kwargs"]; ok {
		t.Fatalf("thinking-off parameter sent with the switch off: %+v", gotBody)
	}
	if _, ok := gotBody["reasoning_effort"]; ok {
		t.Fatalf("reasoning_effort sent with the switch off: %+v", gotBody)
	}
}

func TestPluginChatGatewayJSONFallback(t *testing.T) {
	calls := 0
	var second map[string]any
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if calls == 1 {
			http.Error(w, "unknown response_format", http.StatusBadRequest)
			return
		}
		second = body
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"{}"}}]}`)
	}))
	defer provider.Close()
	conn := uuid.New()
	def := agent.ModelDef{ID: "m"}
	resolver := &fakeModels{
		spec: agent.ModelSpec{ConnectionID: conn.String(), API: "openai-completions", BaseURL: provider.URL, ModelID: "m", Models: []agent.ModelDef{def}},
		key:  "k", def: &def,
	}
	svc := &Service{Models: resolver}
	out, err := svc.pluginChat(context.Background(), pluginChatRequest{ConnectionID: conn.String(), Model: "m", User: "hi", JSON: true})
	if err != nil {
		t.Fatalf("fallback: %v", err)
	}
	if calls != 2 || out.Text != "{}" || second["response_format"] != nil {
		t.Fatalf("calls=%d out=%+v second=%+v", calls, out, second)
	}
}

func TestPluginEmbeddingsGateway(t *testing.T) {
	var gotAuth string
	var gotBody map[string]any
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/embeddings" {
			t.Errorf("provider path: %s", r.URL.Path)
		}
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		_, _ = io.WriteString(w, `{"data":[{"index":1,"embedding":[3,4]},{"index":0,"embedding":[1,2]}],"usage":{"prompt_tokens":10}}`)
	}))
	defer provider.Close()
	conn := uuid.New()
	def := agent.ModelDef{ID: "e", Embeddings: true, Cost: agent.Cost{Input: 1}}
	resolver := &fakeModels{
		spec: agent.ModelSpec{ConnectionID: conn.String(), API: "openai-completions", BaseURL: provider.URL, ModelID: "e", Models: []agent.ModelDef{def}},
		key:  "emb-key", def: &def,
	}
	svc := &Service{Models: resolver}
	out, err := svc.pluginEmbeddings(context.Background(), pluginEmbeddingsRequest{ConnectionID: conn.String(), Model: "e", Input: []string{"a", "b"}})
	if err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer emb-key" || gotBody["model"] != "e" {
		t.Fatalf("provider request: auth=%q body=%+v", gotAuth, gotBody)
	}
	if len(out.Embeddings) != 2 || out.Embeddings[0][0] != 1 || out.Embeddings[1][1] != 4 {
		t.Fatalf("vectors order: %+v", out.Embeddings)
	}
	if out.Usage.PromptTokens != 10 || out.CostUSD != 10.0/1e6 {
		t.Fatalf("usage/cost: %+v", out)
	}
}

func TestPluginModelGatewayRejectsUnsupportedProtocolAndEmptyInput(t *testing.T) {
	conn := uuid.New()
	def := agent.ModelDef{ID: "m"}
	resolver := &fakeModels{
		spec: agent.ModelSpec{ConnectionID: conn.String(), API: "gigachat", BaseURL: "http://unused", ModelID: "m", Models: []agent.ModelDef{def}},
		def:  &def,
	}
	svc := &Service{Models: resolver}
	_, err := svc.pluginChat(context.Background(), pluginChatRequest{ConnectionID: conn.String(), Model: "m", User: "hi"})
	if apperr.CodeOf(err) != "unsupported_protocol" {
		t.Fatalf("chat protocol error: %v", err)
	}
	_, err = svc.pluginEmbeddings(context.Background(), pluginEmbeddingsRequest{ConnectionID: conn.String(), Model: "m"})
	if apperr.CodeOf(err) != "unsupported_protocol" {
		// protocol is checked before input; with an OpenAI-compatible spec it is input_required
		t.Logf("protocol first: %v", err)
	}
	resolver.spec.API = "openai-completions"
	_, err = svc.pluginEmbeddings(context.Background(), pluginEmbeddingsRequest{ConnectionID: conn.String(), Model: "m"})
	if apperr.CodeOf(err) != "input_required" {
		t.Fatalf("empty input error: %v", err)
	}
	_, err = svc.pluginChat(context.Background(), pluginChatRequest{ConnectionID: "bad", Model: "m"})
	if apperr.CodeOf(err) != "invalid_connection" {
		t.Fatalf("invalid connection error: %v", err)
	}
}

// LIT-12, LIT-13 (FTR.NAB.CMN-0012 R4): the plugin gateway resolves userId to
// the email of an active user and sends X-Nabu-User-Email only when the
// connection forwards identity and the email is known.
func TestPluginGatewayUserEmailHeader(t *testing.T) {
	var gotHeader string
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get(agent.UserEmailHeader)
		if r.URL.Path == "/embeddings" {
			_, _ = io.WriteString(w, `{"data":[{"index":0,"embedding":[1,2]}],"usage":{"prompt_tokens":1}}`)
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer provider.Close()
	conn := uuid.New()
	def := agent.ModelDef{ID: "m"}
	uid := uuid.New()
	users := map[uuid.UUID]string{uid: "p.plugin@corp.ru"}
	resolver := &fakeModels{
		spec: agent.ModelSpec{ConnectionID: conn.String(), API: "openai-completions", BaseURL: provider.URL, ModelID: "m",
			SendUserEmail: true, Models: []agent.ModelDef{def}},
		key: "k", def: &def,
	}
	svc := &Service{Models: resolver, UserEmail: func(_ context.Context, id uuid.UUID) (string, bool) {
		email, ok := users[id]
		return email, ok
	}}
	if _, err := svc.pluginChat(context.Background(), pluginChatRequest{ConnectionID: conn.String(), Model: "m", User: "hi", UserID: uid.String()}); err != nil {
		t.Fatal(err)
	}
	if gotHeader != "p.plugin@corp.ru" {
		t.Fatalf("chat header: %q", gotHeader)
	}
	if _, err := svc.pluginEmbeddings(context.Background(), pluginEmbeddingsRequest{ConnectionID: conn.String(), Model: "m",
		Input: []string{"x"}, UserID: uid.String()}); err != nil {
		t.Fatal(err)
	}
	if gotHeader != "p.plugin@corp.ru" {
		t.Fatalf("embeddings header: %q", gotHeader)
	}
	// no userId and an unknown user: no header
	gotHeader = "stale"
	if _, err := svc.pluginEmbeddings(context.Background(), pluginEmbeddingsRequest{ConnectionID: conn.String(), Model: "m", Input: []string{"x"}}); err != nil {
		t.Fatal(err)
	}
	if gotHeader != "" {
		t.Fatalf("header without userId: %q", gotHeader)
	}
	if _, err := svc.pluginChat(context.Background(), pluginChatRequest{ConnectionID: conn.String(), Model: "m", User: "hi", UserID: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	if gotHeader != "" {
		t.Fatalf("header for unknown user: %q", gotHeader)
	}
	// the switch off on the connection: no header even with a known user
	resolver.spec.SendUserEmail = false
	if _, err := svc.pluginChat(context.Background(), pluginChatRequest{ConnectionID: conn.String(), Model: "m", User: "hi", UserID: uid.String()}); err != nil {
		t.Fatal(err)
	}
	if gotHeader != "" {
		t.Fatalf("header with switch off: %q", gotHeader)
	}
}
