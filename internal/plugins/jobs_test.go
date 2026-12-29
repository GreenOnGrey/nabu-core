package plugins

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// FTR.NAB.PLG-0001 R7: recurring jobs stay active after a failure and get the
// next schedule; one-time jobs go to error after maxAttempts.
func TestFailureSchedule(t *testing.T) {
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	once := Job{ID: uuid.New()}
	if state, next := failureSchedule(once, 1, 3, now); state != "active" || next != nil {
		t.Fatalf("one-time retry = %q %v", state, next)
	}
	if state, next := failureSchedule(once, 3, 3, now); state != "error" || next != nil {
		t.Fatalf("one-time exhausted = %q %v", state, next)
	}
	sched := "15 0 * * *"
	recurring := Job{ID: uuid.New(), Schedule: &sched}
	if state, next := failureSchedule(recurring, 1, 3, now); state != "active" || next != nil {
		t.Fatalf("recurring retry = %q %v", state, next)
	}
	state, next := failureSchedule(recurring, 3, 3, now)
	if state != "active" || next == nil {
		t.Fatalf("recurring exhausted = %q %v", state, next)
	}
	want := time.Date(2026, 12, 30, 0, 15, 0, 0, time.UTC)
	if !next.Equal(want) {
		t.Fatalf("next run = %v, want %v", next, want)
	}
}
