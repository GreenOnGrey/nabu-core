package comm

import (
	"strings"
	"testing"

	"github.com/GreenOnGrey/nabu-core/internal/collect"
)

func batchOf(threads ...collect.Thread) *Batch { return &Batch{Threads: threads} }

// CMT-14: the day of a thread may be left out when the batch has one thread
// with the key; two days of one key need the day (FTR.NAB.CMN-0003 R6).
func TestCMT14ThreadDayOptional(t *testing.T) {
	b := batchOf(
		collect.Thread{Key: "chat-1", DayKey: "2026-11-26"},
		collect.Thread{Key: "chat-1", DayKey: "2026-11-25"},
		collect.Thread{Key: "mail-1"},
	)
	if got := b.thread("mail-1", ""); got == nil || got.Key != "mail-1" {
		t.Fatalf("the only thread of the key: %+v", got)
	}
	if got := b.thread("chat-1", ""); got != nil {
		t.Fatalf("two days of one key must need the day: %+v", got)
	}
	if err := b.threadRefusal("chat-1", ""); err == nil || !strings.Contains(err.Error(), "give dayKey") {
		t.Fatalf("the refusal of a key with several days asks for the day: %v", err)
	}
	if err := b.threadRefusal("nope", ""); err == nil || strings.Contains(err.Error(), "give dayKey") {
		t.Fatalf("the refusal of an unknown key: %v", err)
	}
	if got := b.thread("chat-1", "2026-11-25"); got == nil || got.DayKey != "2026-11-25" {
		t.Fatalf("the exact day: %+v", got)
	}
	if got := b.thread("nope", ""); got != nil {
		t.Fatalf("an unknown key: %+v", got)
	}
}

// CMT-15: the basis message is found in any thread of the batch, and a refusal
// names the threads of the batch (FTR.NAB.CMN-0003 R12).
func TestCMT15BasisAcrossThreads(t *testing.T) {
	b := batchOf(
		collect.Thread{Key: "mail-1", Messages: []collect.Msg{{ID: "m1"}}},
		collect.Thread{Key: "chat-2", DayKey: "2026-11-26", Messages: []collect.Msg{{ID: "m2"}, {ID: "m3"}}},
	)
	if got := b.threadOf("m3"); got == nil || got.Key != "chat-2" {
		t.Fatalf("the message of the second thread: %+v", got)
	}
	if b.threadOf("") != nil || b.threadOf("m9") != nil {
		t.Fatal("a message outside the batch was found")
	}
	hint := b.threadHint()
	if !strings.Contains(hint, `threadKey "mail-1"`) || !strings.Contains(hint, `threadKey "chat-2"`) {
		t.Fatalf("the hint does not name the threads: %s", hint)
	}
}

// CMT-16: the hint of a long batch names the count and the first threads, not
// all of them (FTR.NAB.CMN-0003 R6).
func TestCMT16ThreadHintLong(t *testing.T) {
	var threads []collect.Thread
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		threads = append(threads, collect.Thread{Key: k})
	}
	hint := batchOf(threads...).threadHint()
	if !strings.Contains(hint, "5 threads") || !strings.Contains(hint, "call comm_batch") || strings.Contains(hint, `"e"`) {
		t.Fatalf("the hint of a long batch: %s", hint)
	}
	if got := batchOf().threadHint(); got != "the batch has no threads" {
		t.Fatalf("the hint of an empty batch: %q", got)
	}
}

// CMT-18: a read of the source whose thread is not in the batch names the
// threads of the batch, as the tools of the memory do (FTR.NAB.CMN-0003 R6,
// decision 62): a refusal without the list left the model of paas-lab
// repeating one chat_sn a thousand times.
func TestCMT18SourceRefusalNamesThreads(t *testing.T) {
	b := batchOf(
		collect.Thread{Key: "chat-1"},
		collect.Thread{Key: "chat-2", DayKey: "2026-12-01"},
	)
	got := b.sourceThreadRefusal("chat-9")
	for _, want := range []string{"thread chat-9 is not in the batch", `threadKey "chat-1"`, `threadKey "chat-2" dayKey "2026-12-01"`} {
		if !strings.Contains(got, want) {
			t.Fatalf("the refusal does not name %s: %s", want, got)
		}
	}
	if got := b.sourceThreadRefusal(""); !strings.Contains(got, "does not name a thread") || !strings.Contains(got, `threadKey "chat-1"`) {
		t.Fatalf("the refusal of a call without a thread: %s", got)
	}
	if got := batchOf().sourceThreadRefusal("chat-1"); !strings.Contains(got, "the batch has no threads") {
		t.Fatalf("the refusal of a call in a batch without threads: %s", got)
	}
}

// CMT-20: a commitment whose thread is not in the batch goes to the thread of its basis message, and the answer
// names that thread; both the thread and the message outside the batch — the refusal asks for the message
// (FTR.NAB.CMN-0003 R11, decision 64).
func TestCMT20CommitmentByBasis(t *testing.T) {
	b := batchOf(
		collect.Thread{Key: "1:d1d56ea6cf17ef38:0", Messages: []collect.Msg{{ID: "m1"}}},
		collect.Thread{Key: "chat-2", DayKey: "2026-12-01"},
	)
	if got, byBasis := b.threadOfCommitment("1:d1d56ea6cf17ef38:0", "", "m1"); got == nil || byBasis || got.Key != "1:d1d56ea6cf17ef38:0" {
		t.Fatalf("the named thread: %+v byBasis=%v", got, byBasis)
	}
	got, byBasis := b.threadOfCommitment("1:abc:0", "", "m1")
	if got == nil || !byBasis || got.Key != "1:d1d56ea6cf17ef38:0" {
		t.Fatalf("the thread of the basis message: %+v byBasis=%v", got, byBasis)
	}
	if got, _ := b.threadOfCommitment("1:abc:0", "", "m9"); got != nil {
		t.Fatalf("a thread and a message outside the batch: %+v", got)
	}
	err := b.commitmentRefusal("1:abc:0", "", "")
	if err == nil || !strings.Contains(err.Error(), "pass basisMessageId") ||
		!strings.Contains(err.Error(), `threadKey "chat-2" dayKey "2026-12-01"`) {
		t.Fatalf("the refusal asks for the basis and names the threads: %v", err)
	}
	if err := b.commitmentRefusal("1:abc:0", "", "m9"); err == nil ||
		!strings.Contains(err.Error(), `the basis message "m9" is not in the batch either`) {
		t.Fatalf("the refusal of a basis outside the batch: %v", err)
	}
}

// CMT-21: a refusal of a mistyped key names that exact pair of the batch; a key with no close thread keeps the
// list of the first threads (FTR.NAB.CMN-0003 R6, decision 64).
func TestCMT21RefusalNamesClosestThread(t *testing.T) {
	b := batchOf(
		collect.Thread{Key: "chat_sn_7713", DayKey: "2026-12-01"},
		collect.Thread{Key: "chat_sn_7712"},
		collect.Thread{Key: "mail-1"},
	)
	if got := b.closestThread("CHAT_SN_7712", ""); got == nil || got.Key != "chat_sn_7712" {
		t.Fatalf("the same key in another case: %+v", got)
	}
	if got := b.closestThread("chat_sn_7713x", ""); got == nil || got.Key != "chat_sn_7713" {
		t.Fatalf("a typo in the tail: %+v", got)
	}
	if got := b.closestThread("deadbeef", ""); got != nil {
		t.Fatalf("a key close to nothing: %+v", got)
	}
	if got := b.closestThread("", ""); got != nil {
		t.Fatalf("an empty key: %+v", got)
	}
	if err := b.threadRefusal("chat_sn_7713x", ""); err == nil ||
		!strings.Contains(err.Error(), `did you mean threadKey "chat_sn_7713" dayKey "2026-12-01"?`) {
		t.Fatalf("the refusal of a mistyped key names the pair: %v", err)
	}
	if err := b.threadRefusal("deadbeef", ""); err == nil || strings.Contains(err.Error(), "did you mean") {
		t.Fatalf("a key close to nothing keeps the list: %v", err)
	}
}

// CMT-21a: the day of the call decides between several days of one key, and a key that is a prefix of another names
// the shorter one (FTR.NAB.CMN-0003 R6, decision 64).
func TestCMT21ClosestThreadDay(t *testing.T) {
	b := batchOf(
		collect.Thread{Key: "chat-1", DayKey: "2026-11-26"},
		collect.Thread{Key: "chat-1", DayKey: "2026-11-25"},
		collect.Thread{Key: "chat-10"},
	)
	if got := b.closestThread("chat-1", "2026-11-25"); got == nil || got.DayKey != "2026-11-25" {
		t.Fatalf("the day of the call: %+v", got)
	}
	if got := b.closestThread("chat-1", ""); got == nil || got.Key != "chat-1" {
		t.Fatalf("a day of the key when the call names none: %+v", got)
	}
	if got := b.closestThread("chat-10x", ""); got == nil || got.Key != "chat-10" {
		t.Fatalf("a prefix of the key: %+v", got)
	}
	if got := b.closestThread("chat-1", "2026-11-24"); got == nil || got.Key != "chat-1" {
		t.Fatalf("a day the key does not have: %+v", got)
	}
}

// CMT-23 (FTR.NAB.CMN-0003 R6): a day the batch does not have is not a mistyped key — the
// earlier days are collected already, and the refusal says so in its own code.
func TestCMT23DayOutsideBatch(t *testing.T) {
	b := batchOf(
		collect.Thread{Key: "chat-1", DayKey: "2026-12-02"},
		collect.Thread{Key: "chat-1", DayKey: "2026-12-01"},
	)
	err := b.threadRefusal("chat-1", "2026-11-30")
	if err == nil || !strings.Contains(err.Error(), "batch_day_not_in_batch") {
		t.Fatalf("a day outside the batch: %v", err)
	}
	for _, want := range []string{`"2026-12-01"`, `"2026-12-02"`, `"2026-11-30"`, "collected before this batch"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal lacks %s: %v", want, err)
		}
	}
	if b.thread("chat-1", "2026-12-01") == nil {
		t.Fatal("a day of the batch is not there")
	}
	// a day after the batch is not collected yet: the run does not read it
	err = b.threadRefusal("chat-1", "2026-12-03")
	if err == nil || !strings.Contains(err.Error(), "not read in this run") || strings.Contains(err.Error(), "collected before") {
		t.Fatalf("a day after the batch: %v", err)
	}
	// a mail thread has no day: a dayKey with it is the mistake, not another day of the key
	mail := batchOf(collect.Thread{Key: "1:abc:0"})
	if err := mail.threadRefusal("1:abc:0", "2026-12-09"); err == nil || !strings.Contains(err.Error(), "has no dayKey") {
		t.Fatalf("a mail thread with a day: %v", err)
	}
	// a key the batch does not have keeps its own code
	if err := b.threadRefusal("chat-2", "2026-12-01"); err == nil || !strings.Contains(err.Error(), "batch_thread_missing") {
		t.Fatalf("another thread: %v", err)
	}
}

// CMT-24 (FTR.NAB.MEM-0002 R3, FTR.NAB.CMN-0003 R12): the person of a subordinate's promise
// is a participant of the thread or a chosen subordinate by the address, and the refusal of a
// call names the step that fixes it — an address, then a person of the list.
func TestCMT24CommitmentOf(t *testing.T) {
	b := batchOf(collect.Thread{Key: "t1", DayKey: "2026-12-01", Participants: []string{"Ann@X.org", "bob@x.org"},
		Messages: []collect.Msg{{ID: "m1"}}})
	b.Subordinates = []string{"bob@x.org", "carol@x.org"}
	text := "please send the report"

	// a participant and a chosen subordinate outside the thread are both persons of a promise
	for _, c := range []struct{ email, want, why string }{
		{"bob@x.org", "bob@x.org", "a participant"},
		{"ANN@x.org", "Ann@X.org", "the participant as the thread spells it"},
		{"Carol@x.org", "carol@x.org", "a chosen subordinate outside the thread"},
	} {
		sc, _, err := b.commitmentOf(commitmentInput{ThreadKey: "t1", DayKey: "2026-12-01", Text: text, Direction: Subordinate, PersonEmail: c.email})
		if err != nil || sc.PersonEmail != c.want {
			t.Errorf("%s: %q %v", c.why, sc.PersonEmail, err)
		}
	}
	// a stranger and a name instead of an address are refused as such, with the list of the batch
	for _, c := range []struct{ email, want, why string }{
		{"dave@x.org", "is not among the subordinates", "a person of another thread"},
		{"carol", "needs personEmail", "a name, not an address"},
		{"", "needs personEmail", "no person"},
	} {
		_, _, err := b.commitmentOf(commitmentInput{ThreadKey: "t1", DayKey: "2026-12-01", Text: text, Direction: Subordinate, PersonEmail: c.email})
		if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "carol@x.org") {
			t.Errorf("%s: %v", c.why, err)
		}
	}
	// «я должен» и «должны мне» name a participant: a chosen subordinate is not added as the other
	// side of a promise outside their thread
	if sc, _, err := b.commitmentOf(commitmentInput{ThreadKey: "t1", DayKey: "2026-12-01", Text: text, Direction: Mine, PersonEmail: "carol@x.org"}); err != nil || sc.PersonEmail != "" {
		t.Errorf("a subordinate as the other side of «mine»: %q %v", sc.PersonEmail, err)
	}
	if sc, _, err := b.commitmentOf(commitmentInput{ThreadKey: "t1", DayKey: "2026-12-01", Text: text, Direction: Mine, PersonEmail: "bob@x.org"}); err != nil || sc.PersonEmail != "bob@x.org" {
		t.Errorf("a participant as the other side of «mine»: %q %v", sc.PersonEmail, err)
	}

	// the basis message of the batch sets the basis; a key the batch does not have is named by it
	sc, note, err := b.commitmentOf(commitmentInput{ThreadKey: "other", DayKey: "2026-12-01", Text: text, Direction: Mine, BasisMessageID: "m1"})
	if err != nil || sc.ThreadKey != "t1" || sc.BasisMessageID != "m1" || !strings.Contains(note, `threadKey "t1"`) {
		t.Fatalf("the basis message names the thread: %+v %q %v", sc, note, err)
	}
	// a day the batch does not have is its own refusal, as in comm_note_save
	_, _, err = b.commitmentOf(commitmentInput{ThreadKey: "t1", DayKey: "2026-11-30", Text: text, Direction: Mine})
	if err == nil || !strings.Contains(err.Error(), "batch_day_not_in_batch") {
		t.Fatalf("a day outside the batch: %v", err)
	}
	// a due that is not a day and a sameAs that is not an id are refused before the save
	if _, _, err := b.commitmentOf(commitmentInput{ThreadKey: "t1", DayKey: "2026-12-01", Text: text, Direction: Mine, Due: "friday"}); err == nil {
		t.Fatal("a due that is not a day")
	}
	if _, _, err := b.commitmentOf(commitmentInput{ThreadKey: "t1", DayKey: "2026-12-01", Text: text, Direction: Mine, SameAs: "x"}); err == nil {
		t.Fatal("a sameAs that is not an id")
	}
}
