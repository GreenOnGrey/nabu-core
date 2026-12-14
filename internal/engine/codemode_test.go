package engine

import (
	"testing"

	"github.com/GreenOnGrey/nabu-core/internal/chat"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
)

func testSpec(codemode bool) agent.ModelSpec {
	return agent.ModelSpec{ConnectionID: "c", ModelID: "m", Thinking: "off",
		Models: []agent.ModelDef{{ID: "m", Codemode: codemode}}}
}

// CONV-17 (FTR.NAB.CMN-0001 tech §9): the fingerprint of the session holds the
// codemode bit; a thinking-only change keeps the bit and patches the session.
func TestSessionModelKeyCodemode(t *testing.T) {
	off := testSpec(false)
	on := testSpec(true)
	koff, kon := sessionModelKey(off), sessionModelKey(on)
	if koff != "c/m/off/c0" || kon != "c/m/off/c1" {
		t.Fatalf("keys: %q %q", koff, kon)
	}
	if sessionCodemodeBit(koff) != "c0" || sessionCodemodeBit(kon) != "c1" {
		t.Fatalf("bits: %q %q", sessionCodemodeBit(koff), sessionCodemodeBit(kon))
	}
	// old fingerprint without the bit differs from both: it reopens once
	if got := sessionCodemodeBit("c/m/off"); got == "c0" || got == "c1" {
		t.Fatalf("old session bit: %q", got)
	}
	// model ids with slashes: the bit is the last segment
	if got := sessionCodemodeBit("c/deepseek/v4/off/c1"); got != "c1" {
		t.Fatalf("slash id: %q", got)
	}
	// thinking only: same connection and same mode — a patch, not a reopen
	think := off
	think.Thinking = "high"
	if sessionCodemodeBit(sessionModelKey(think)) != sessionCodemodeBit(koff) {
		t.Fatal("thinking changed the mode bit")
	}
	if !canPatchSession(koff, think) {
		t.Fatal("thinking only should patch")
	}
	if canPatchSession(koff, on) {
		t.Fatal("a codemode bit change must reopen")
	}
	other := off
	other.ConnectionID = "other"
	if canPatchSession(koff, other) {
		t.Fatal("another connection must reopen")
	}
	if canPatchSession("c/m/off", off) {
		t.Fatal("an old session without the bit must reopen")
	}
}

// CONV-17: a codemode step with nested calls is not left beside them in the
// answer; a script without tool calls stays as a step.
func TestCollectorAnswerStepsCodemode(t *testing.T) {
	col := &collector{
		steps:   []chat.ToolStep{{ID: "c1", Tool: "codemode"}, {ID: "c1/1", Server: "tools", Tool: "echo"}},
		parents: map[string]string{"c1/1": "c1"},
	}
	if got := col.answerSteps(); len(got) != 1 || got[0].ID != "c1/1" {
		t.Fatalf("steps: %+v", got)
	}

	// a script that called no tools keeps its step
	col = &collector{steps: []chat.ToolStep{{ID: "c2", Tool: "codemode"}}}
	if got := col.answerSteps(); len(got) != 1 || got[0].ID != "c2" || got[0].Tool != "codemode" {
		t.Fatalf("empty script: %+v", got)
	}

	// an ordinary tool is never filtered
	col = &collector{
		steps:   []chat.ToolStep{{ID: "r1", Tool: "read"}, {ID: "r1/1", Tool: "x"}},
		parents: map[string]string{"r1/1": "r1"},
	}
	if got := col.answerSteps(); len(got) != 2 || got[0].ID != "r1" {
		t.Fatalf("ordinary: %+v", got)
	}
}
