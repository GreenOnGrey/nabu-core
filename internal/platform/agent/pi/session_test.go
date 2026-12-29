package pi

import (
	"testing"

	"github.com/GreenOnGrey/nabu-core/pkg/pirpc"
)

// A direct call of a tool outside the turn's set is recognized as Pi's
// fallback or as a hint of the nabu-workspace extension's directCallError.
func TestMissingToolHint(t *testing.T) {
	const name = "mcp__tools__echo"
	hints := []string{
		"Tool mcp__tools__echo not found",
		"The tool mcp__tools__echo is loaded now. Call it again with the same arguments.",
		"The tool mcp__tools__echo is called from a codemode script: use the codemode tool with tools.mcp__tools__echo(...) inside it.",
		"Tool mcp__tools__echo is not available as a direct tool call: call it from a codemode script, as `await tools.mcp__tools__echo(args)`",
	}
	for _, text := range hints {
		if !isMissingToolHint(name, text) {
			t.Errorf("not a hint: %q", text)
		}
	}
	others := []string{
		"echo: hi",
		"Tool mcp__tools__other not found",
		"The tool mcp__tools__other is loaded now. Call it again with the same arguments.",
		"The tool mcp__tools__echo failed",
	}
	for _, text := range others {
		if isMissingToolHint(name, text) {
			t.Errorf("a hint: %q", text)
		}
	}
}

// The error of Pi is its first Error line, not the doc link it prints last.
func TestStderrSummary(t *testing.T) {
	stderr := "Error: Unknown provider \"nabu-5093b5c6945b\". Use --list-models to see available providers/models.\n" +
		"Warning: No models available. Use /login to log into a provider via OAuth or API key. See:\n" +
		"  /usr/local/lib/node_modules/@earendil-works/pi-coding-agent/docs/providers.md\n" +
		"  /usr/local/lib/node_modules/@earendil-works/pi-coding-agent/docs/models.md\n"
	if got := stderrSummary(stderr); got != `Error: Unknown provider "nabu-5093b5c6945b". Use --list-models to see available providers/models.` {
		t.Fatalf("summary %q", got)
	}
	if got := stderrSummary(""); got != "" {
		t.Fatalf("empty summary %q", got)
	}
}

// FTR.NAB.CMN-0001 R21: an output limit reaches the turn with its tokens.
func TestStopMeta(t *testing.T) {
	reason, output, reasoning := stopMeta(pirpc.Message{StopReason: "length", Usage: &pirpc.Usage{Output: 16000, Reasoning: 15999}})
	if reason != "length" || output != 16000 || reasoning != 15999 {
		t.Fatalf("stopMeta = %q %d %d", reason, output, reasoning)
	}
	reason, output, reasoning = stopMeta(pirpc.Message{StopReason: "stop"})
	if reason != "stop" || output != 0 || reasoning != 0 {
		t.Fatalf("stopMeta without usage = %q %d %d", reason, output, reasoning)
	}
}
