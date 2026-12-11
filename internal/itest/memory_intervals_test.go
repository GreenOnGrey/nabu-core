//go:build integration

package itest

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/tasks"
)

var ptrTrue = true

// INT-01, INT-02 (FTR.NAB.CMN-0003 R13): the installation offers the intervals of the
// collection and the default of a new task; an interval outside the set and a default
// outside the list are refused; a new task takes the default of the installation.
func TestCollectIntervals(t *testing.T) {
	ctx := context.Background()
	s := &tasks.Service{Pool: pool}
	t.Cleanup(func() { _, _ = pool.Exec(ctx, `DELETE FROM settings WHERE key = 'memory_collect'`) })
	if got := s.CollectIntervalsSetting(ctx); len(got.Available) != 4 || got.Default != "1h" {
		t.Fatalf("the built-in set: %+v", got)
	}
	got, err := s.SetCollectIntervals(ctx, tasks.CollectIntervals{Available: []string{"4h", "1h"}, Default: "4h"})
	if err != nil || len(got.Available) != 2 || got.Available[0] != "1h" || got.Default != "4h" {
		t.Fatalf("the saved set: %+v %v", got, err)
	}
	if got := s.CollectIntervalsSetting(ctx); len(got.Available) != 2 || got.Default != "4h" {
		t.Fatalf("the set of the stand: %+v", got)
	}
	// INT-02: a value outside the set, an empty list and a default outside the list
	if _, err := s.SetCollectIntervals(ctx, tasks.CollectIntervals{Available: []string{"5m"}, Default: "5m"}); !isCodeErr(err, "invalid_interval") {
		t.Fatalf("an interval outside the set: %v", err)
	}
	if _, err := s.SetCollectIntervals(ctx, tasks.CollectIntervals{Available: []string{}, Default: "1h"}); !isCodeErr(err, "invalid_interval") {
		t.Fatalf("an empty list: %v", err)
	}
	if _, err := s.SetCollectIntervals(ctx, tasks.CollectIntervals{Available: []string{"1h"}, Default: "4h"}); !isCodeErr(err, "invalid_interval") {
		t.Fatalf("a default outside the list: %v", err)
	}
	// INT-01: a new task takes the default of the installation
	uid := newUser(t, "intervals-"+uuid.NewString()[:6]+"@x.org")
	task, err := s.SetMemoryTask(ctx, uid, "collect", tasks.MemoryPatch{Enabled: &ptrTrue, Settings: json.RawMessage(`{"sources":[]}`)})
	if err != nil {
		t.Fatal(err)
	}
	var set struct {
		Interval string `json:"interval"`
	}
	if err := json.Unmarshal(task.Settings, &set); err != nil || set.Interval != "4h" {
		t.Fatalf("the default of a new task: %q %v", set.Interval, err)
	}
	// INT-02: the interval the stand does not offer is refused on save
	if _, err := s.SetMemoryTask(ctx, uid, "collect", tasks.MemoryPatch{Settings: json.RawMessage(`{"interval":"15m"}`)}); !isCodeErr(err, "invalid_interval") {
		t.Fatalf("an interval the stand does not offer: %v", err)
	}
}
