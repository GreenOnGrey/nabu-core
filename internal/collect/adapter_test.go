package collect

import (
	"encoding/json"
	"testing"
)

// CMT-25 (FTR.NAB.CMN-0003 decision 66): the answer of a read names its messages and the
// discussions of a chat, so the run may name them later; the servers name them differently.
func TestReadIdentifiers(t *testing.T) {
	// VK Teams: a chat answer of the day with a discussion of one message
	chat := json.RawMessage(`{"messages":[
		{"teams_id":"m1","thread_id":""},
		{"teams_id":"m2","thread_id":"disc-1"},
		{"teams_id":"m3"}]}`)
	got := identifiersOf(chat, "chat-1")
	want := []Identifier{
		{MessageID: "m1", ThreadKey: "chat-1"},
		{MessageID: "m2", ThreadKey: "disc-1"},
		{ThreadKey: "disc-1"},
		{MessageID: "m3", ThreadKey: "chat-1"},
	}
	if len(got) != len(want) {
		t.Fatalf("the identifiers of a chat: %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("the identifier %d: %+v, want %+v", i, got[i], want[i])
		}
	}

	// Gmail and mail: messages of the thread of the call
	mail := json.RawMessage(`{"threadId":"t-9","messages":[{"id":"x1"},{"id":"x2"}]}`)
	if got := identifiersOf(mail, "t-9"); len(got) != 2 || got[0].MessageID != "x1" || got[0].ThreadKey != "t-9" {
		t.Fatalf("the identifiers of a mail thread: %+v", got)
	}
	// an answer that names nothing, and an answer that is not JSON
	if got := identifiersOf(json.RawMessage(`{"messages":[]}`), "chat-1"); len(got) != 0 {
		t.Fatalf("an empty answer: %+v", got)
	}
	if got := identifiersOf(json.RawMessage(`not json`), "chat-1"); len(got) != 0 {
		t.Fatalf("an answer that is not JSON: %+v", got)
	}
	// the same message twice in an answer is one identifier
	dup := json.RawMessage(`{"messages":[{"teams_id":"m1"},{"teams_id":"m1"}]}`)
	if got := identifiersOf(dup, "chat-1"); len(got) != 1 {
		t.Fatalf("a repeated message: %+v", got)
	}
}
