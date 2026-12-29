package engine

import (
	"testing"

	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
)

// FTR.NAB.CMN-0001 R21: an empty turn is a failure; length is told apart.
func TestEmptyAnswerClass(t *testing.T) {
	if got := emptyAnswerClass("length"); got != string(agent.ErrOutputLimit) {
		t.Fatalf("length class = %q", got)
	}
	for _, reason := range []string{"stop", "toolUse", "aborted", ""} {
		if got := emptyAnswerClass(reason); got != string(agent.ErrEmptyAnswer) {
			t.Fatalf("%q class = %q", reason, got)
		}
	}
}
