package pi

import "testing"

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
