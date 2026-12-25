package pi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
)

// LIT-04, LIT-06 (FTR.NAB.CMN-0012 R1, R2, qa §1 K): a real Pi sends
// X-Nabu-User-Email from models.json headers and NABU_LLM_USER_EMAIL.
func TestUserEmailHeaderWithPi(t *testing.T) {
	cmd := strings.Fields(os.Getenv("NABU_PI_CMD"))
	if len(cmd) == 0 {
		t.Skip("NABU_PI_CMD is not set")
	}
	var mu sync.Mutex
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.Header.Get(agent.UserEmailHeader))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		for _, d := range []string{"ok"} {
			fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", d)
		}
		fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()
	spec := agent.ModelSpec{Provider: "nabu-test", API: "openai-completions", BaseURL: srv.URL, ModelID: "m", Thinking: "off",
		SendUserEmail: true, Models: []agent.ModelDef{{ID: "m", ContextWindow: 32000, MaxTokens: 4096, Input: []string{"text"}, Tools: true}}}
	req := agent.SessionRequest{Kind: agent.KindChat, Model: spec, LLMUserEmail: "i.ivanov@corp.ru", Secrets: agent.Secrets{LLMKey: "sk-test"}}
	s, err := Start(context.Background(), Runtime{Command: cmd, Options: Options{Path: os.Getenv("PATH")}}, t.TempDir(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.Prompt(context.Background(), agent.PromptRequest{Text: "hi"}, func(agent.Event) {}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) == 0 || got[0] != "i.ivanov@corp.ru" {
		t.Fatalf("X-Nabu-User-Email: %v", got)
	}
}
