package engine

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/space"
)

// fakeWaiter answers the wait for a file of the space: the files of present are there at once,
// the rest keep the wait busy for its whole term, as a pull that never brings them does.
type fakeWaiter struct {
	mu       sync.Mutex
	present  map[string]bool
	timeouts []time.Duration
}

func (f *fakeWaiter) WaitFor(_ context.Context, _ uuid.UUID, p string, timeout time.Duration) (space.File, error) {
	f.mu.Lock()
	f.timeouts = append(f.timeouts, timeout)
	ok := f.present[p]
	f.mu.Unlock()
	if !ok {
		time.Sleep(timeout)
		return space.File{}, space.ErrWaitTimeout
	}
	return space.File{Path: p}, nil
}

// SPC-09 (FTR.NAB.CMN-0001): the files of a message are waited for within one budget for the
// message, and the answer names the ones that are there.
func TestWaitAttachments(t *testing.T) {
	ctx, uid := context.Background(), uuid.New()
	w := &fakeWaiter{present: map[string]bool{"attachments/a.xlsx": true, "attachments/c.pdf": true}}
	e := &Engine{Files: w}
	// the second file keeps its share busy: the third gets the rest of the budget, not a new term
	budget := 120 * time.Millisecond
	start := time.Now()
	got := e.waitAttachments(ctx, uid, []string{"attachments/a.xlsx", "attachments/b.pptx", "attachments/c.pdf"}, budget)
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond || elapsed > budget+80*time.Millisecond {
		t.Fatalf("the budget of the message: %s", elapsed)
	}
	if !got["attachments/a.xlsx"] || got["attachments/b.pptx"] || !got["attachments/c.pdf"] {
		t.Fatalf("the files of the message: %v", got)
	}
	// a fair share each: the first file of three gets a third, the others the half of
	// what is left — no file takes a term of its own
	if len(w.timeouts) != 3 || w.timeouts[0] > budget/3+2*time.Millisecond ||
		w.timeouts[1] > budget/2+2*time.Millisecond || w.timeouts[2] > budget/2+2*time.Millisecond {
		t.Fatalf("the shares of the budget: %v", w.timeouts)
	}

	// a budget that is over is no wait at all: the files are named and the turn goes on
	spent := &fakeWaiter{present: map[string]bool{"attachments/a.xlsx": true}}
	e = &Engine{Files: spent}
	if got := e.waitAttachments(ctx, uid, []string{"attachments/a.xlsx"}, 0); len(got) != 0 || len(spent.timeouts) != 0 {
		t.Fatalf("a spent budget: %v %v", got, spent.timeouts)
	}

	// without a waiter the turn does not wait
	if len((&Engine{}).waitAttachments(ctx, uid, []string{"attachments/a.xlsx"}, time.Second)) != 0 {
		t.Fatal("a missing waiter waited")
	}
}

// SPC-09: the line of an attachment says where the file is and, when the working copy did not
// have it in time, how to wait for it.
func TestAttachmentLine(t *testing.T) {
	file := attachmentPrompt{name: "report.xlsx", mime: "application/xlsx", size: 10, path: "attachments/report.xlsx"}
	if ok := file.line(true); !strings.Contains(ok, "attachments/report.xlsx") || strings.Contains(ok, "space_wait") {
		t.Fatalf("a file of the working copy: %q", ok)
	}
	// the path of the message has spaces and brackets: the call quotes it
	late := file.line(false)
	if !strings.Contains(late, `space_wait("attachments/report.xlsx")`) {
		t.Fatalf("a file that did not arrive: %q", late)
	}
	// a file that never reached the space is named without a path and without a wait
	none := attachmentPrompt{name: "report.xlsx", mime: "application/xlsx", size: 10}.line(false)
	if strings.Contains(none, "attachments/") || strings.Contains(none, "space_wait") || !strings.Contains(none, "report.xlsx") {
		t.Fatalf("a file outside the space: %q", none)
	}
	// a small text file comes in the prompt itself
	text := attachmentPrompt{name: "notes.txt", mime: "text/plain", size: 3, text: "abc"}.line(false)
	if !strings.Contains(text, "[Attached file notes.txt]") || !strings.Contains(text, "abc") {
		t.Fatalf("a text file: %q", text)
	}
}
