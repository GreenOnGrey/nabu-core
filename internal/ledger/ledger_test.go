package ledger

import (
	"strings"
	"testing"
)

// AUD-02: secrets of the session are masked in the audit.
func TestMask(t *testing.T) {
	got := Mask(`{"query":"select 1","token":"sk-very-secret-123"}`, []string{"sk-very-secret-123", "abc"}, 500)
	if got != `{"query":"select 1","token":"***"}` {
		t.Fatal(got)
	}
	long := Mask(string(make([]byte, 600)), nil, 500)
	if len([]rune(long)) != 501 {
		t.Fatalf("clip: %d", len([]rune(long)))
	}
}

// AUD-11: the result text of task_result never reaches the audit.
func TestAuditArgsTaskResult(t *testing.T) {
	nabu := "nabu"
	other := "web_search"
	e := Entry{Server: &nabu, Tool: "task_result"}
	got := auditArgs(e, `{"notify":true,"text":"Anomaly found"}`, nil, ArgsMax)
	if got != `{"notify":true,"text":"***"}` {
		t.Fatalf("task_result args: %q", got)
	}
	long := `{"notify":false,"text":"SECRET-MARKER ` + strings.Repeat("x", ArgsMax+100) + `"}`
	got = auditArgs(e, long, nil, ArgsMax)
	if got != `{"notify":false,"text":"***"}` || strings.Contains(got, "SECRET-MARKER") {
		t.Fatalf("long task_result args: %q", got)
	}
	broken := `{"notify":true,"text":"SECRET-MARKER`
	got = auditArgs(e, broken, nil, ArgsMax)
	if got != `{"text":"***"}` || strings.Contains(got, "SECRET-MARKER") {
		t.Fatalf("broken task_result args: %q", got)
	}
	if got := auditArgs(Entry{Server: &other, Tool: "task_result"}, `{"notify":true,"text":"kept"}`, nil, ArgsMax); got != `{"notify":true,"text":"kept"}` {
		t.Fatalf("another server's task_result was masked: %q", got)
	}
	if got := auditArgs(Entry{Server: &nabu, Tool: "memory_save"}, `{"text":"kept"}`, nil, ArgsMax); got != `{"text":"kept"}` {
		t.Fatalf("another tool was masked: %q", got)
	}
}

func TestSplitTool(t *testing.T) {
	if s, n := SplitTool("mcp__jira__create_issue"); s != "jira" || n != "create_issue" {
		t.Fatal(s, n)
	}
	if s, n := SplitTool("bash"); s != "workspace" || n != "bash" {
		t.Fatal(s, n)
	}
}
