//go:build integration

package itest

import (
	"context"
	"encoding/csv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/access"
	"github.com/GreenOnGrey/nabu-core/internal/catalogusage"
)

// ACT-01, ACT-05, ACT-09, ACT-10: the preview of revoking a grant shows only
// the affected group and changes nothing; the revocation removes the
// connections and pauses the tasks of that group only.
func TestACT01_ACT05_ACT09_ACT10_RevokeGrant(t *testing.T) {
	ctx := context.Background()
	name := "rev-" + uuid.NewString()[:6]
	id := usageItem(t, name, true)
	if _, err := pool.Exec(ctx, `DELETE FROM access_grants WHERE kind = 'catalog_item' AND item_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	mkGroup := func(suffix string) uuid.UUID {
		var gid uuid.UUID
		if err := pool.QueryRow(ctx, `INSERT INTO user_groups (name, position) VALUES ($1, 0) RETURNING id`, name+"-"+suffix).Scan(&gid); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DELETE FROM user_groups WHERE id = $1`, gid) })
		return gid
	}
	ga, gb := mkGroup("a"), mkGroup("b")
	ua, ub := newUser(t, name+"-a@x.org"), newUser(t, name+"-b@x.org")
	for _, p := range []struct {
		group, user uuid.UUID
	}{{ga, ua}, {gb, ub}} {
		if _, err := pool.Exec(ctx, `INSERT INTO access_grants (group_id, kind, item_id) VALUES ($1, 'catalog_item', $2)`, p.group, id); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO user_group_members (group_id, user_id) VALUES ($1, $2)`, p.group, p.user); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO user_connections (user_id, item_id) VALUES ($1, $2)`, p.user, id); err != nil {
			t.Fatal(err)
		}
	}
	var taskA uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO scheduled_tasks (user_id, title, instruction, schedule_kind, cron, timezone, channel, kind, settings)
		VALUES ($1, 'Collect', 'collect', 'cron', '0 9 * * *', 'UTC', 'web', 'memory_collect', '{}') RETURNING id`, ua).Scan(&taskA); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM scheduled_tasks WHERE id = $1`, taskA)
	})
	// a second active task of the user A, of the kind agent
	var agentTask uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO scheduled_tasks (user_id, title, instruction, schedule_kind, cron, timezone, channel)
		VALUES ($1, 'Agent', 'agent', 'cron', '0 9 * * *', 'UTC', 'web') RETURNING id`, ua).Scan(&agentTask); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DELETE FROM scheduled_tasks WHERE id = $1`, agentTask) })
	if _, err := pool.Exec(ctx, `INSERT INTO service_agents (name, config) VALUES ($1, jsonb_build_object('mcp', jsonb_build_array($2::text)))`, name+"-agent", name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM service_agents WHERE name = $1`, name+"-agent")
	})
	acc := &access.Service{Pool: pool}
	grp, err := acc.Create(ctx, access.Actor{Email: "root@x.org"}, name+"-g", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DELETE FROM user_groups WHERE id = $1`, grp.ID) })

	ev := &capture{}
	svc := usageService()
	svc.Events = ev
	svc.Access = &access.Service{Pool: pool, Events: ev}

	// ACT-01, ACT-10: only the affected group in the preview; nothing changes
	imp, err := svc.ImpactGrant(ctx, id, ga)
	if err != nil {
		t.Fatal(err)
	}
	if len(imp.Grants) != 1 || imp.Grants[0].GroupID != ga || imp.Connections != 1 || imp.Users < 1 {
		t.Fatalf("ACT-10 impact = %+v", imp)
	}
	var conns int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM user_connections WHERE item_id = $1`, id).Scan(&conns); err != nil || conns != 2 {
		t.Fatalf("the preview changed connections: %d %v", conns, err)
	}

	// ACT-09: the grant of group A goes, group B keeps working
	if err := svc.RevokeGrant(ctx, catalogusage.Actor{ID: ua, Email: "root@x.org"}, id, ga, "cleanup"); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM user_connections WHERE item_id = $1 AND user_id = $2`, id, ua).Scan(&conns); err != nil || conns != 0 {
		t.Fatalf("group A connection remains: %d %v", conns, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM user_connections WHERE item_id = $1 AND user_id = $2`, id, ub).Scan(&conns); err != nil || conns != 1 {
		t.Fatalf("group B connection is gone: %d %v", conns, err)
	}
	var status, pauseKind string
	if err := pool.QueryRow(ctx, `SELECT status, coalesce(pause_kind,'') FROM scheduled_tasks WHERE id = $1`, taskA).Scan(&status, &pauseKind); err != nil || status != "paused" || pauseKind != access.PauseSourceAccess {
		t.Fatalf("task A = %s/%s %v", status, pauseKind, err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM scheduled_tasks WHERE id = $1`, agentTask).Scan(&status); err != nil || status != "paused" {
		t.Fatalf("agent task = %s %v", status, err)
	}
	var action, target string
	if err := pool.QueryRow(ctx, `SELECT action, target FROM admin_log WHERE target = $1 ORDER BY id DESC LIMIT 1`, "catalog_item:"+id.String()).Scan(&action, &target); err != nil || action != catalogusage.ActionGrantRevoke {
		t.Fatalf("ACT-05 admin log = %q %q %v", action, target, err)
	}
	if !strings.Contains(strings.Join(ev.types(), ","), access.Changed) {
		t.Fatalf("no access.changed event: %v", ev.types())
	}
}

// TBL-01, TBL-02, TBL-03, CSV-01, CSV-02: the monthly step over the daily
// aggregates, the filter by group, the rejected confirmations and the CSV.
func TestTBL01_TBL02_TBL03_CSV01_CSV02_ReportMonth(t *testing.T) {
	ctx := context.Background()
	tag := uuid.NewString()[:6]
	name := "tbl-" + tag
	var id uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO catalog_items (type, name, title, source, mode, published, in_development, status, allowed_tools)
		VALUES ('mcp', $1, 'Report Item', '{"kind":"url","url":"http://tbl.invalid/mcp"}'::jsonb, 'platform', true, false, 'ok',
			'["t1","t2","t3","t4","t5","t6","t7","t8","t9","t10","t11","t12"]'::jsonb) RETURNING id`, name).Scan(&id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `DELETE FROM catalog_usage_daily WHERE item_id = $1`, id)
		_, _ = pool.Exec(ctx, `DELETE FROM catalog_usage_monthly WHERE item_id = $1`, id)
		_, _ = pool.Exec(ctx, `DELETE FROM catalog_item_publications WHERE item_id = $1`, id)
		_, _ = pool.Exec(ctx, `DELETE FROM catalog_items WHERE id = $1`, id)
	})
	day := catalogusage.Today(time.Now()).AddDate(0, 0, -10)
	month := catalogusage.Date(day.Year(), day.Month(), 1)
	if _, err := pool.Exec(ctx, `INSERT INTO catalog_item_publications (item_id, published_at) VALUES ($1, $2)`, id, day.AddDate(0, 0, -40)); err != nil {
		t.Fatal(err)
	}
	var gid uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO user_groups (name, position) VALUES ($1, 0) RETURNING id`, "grp-"+tag).Scan(&gid); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DELETE FROM user_groups WHERE id = $1`, gid) })
	if _, err := pool.Exec(ctx, `INSERT INTO catalog_usage_daily (day, item_id, item_name, item_title, item_type, group_id, group_name, group_builtin,
			caller_kind, caller, channel, mode, available, calls, ok, errors_by_code, users, sessions, admin_calls, service_calls, latency_buckets)
		VALUES ($1, $2, $3, 'Report Item', 'mcp', '`+catalogusage.ZeroUUID+`', '', NULL, 'personal', '', 'web', 'platform', true,
			7, 6, '{"tool_error":1}', 2, 2, 1, 1, '{"500":7}')`, day, id, name); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO catalog_usage_daily (day, item_id, item_name, item_title, item_type, group_id, group_name, group_builtin,
			caller_kind, caller, channel, mode, available, calls, ok, errors_by_code, users, sessions, admin_calls, service_calls, latency_buckets)
		VALUES ($1, $2, $3, 'Report Item', 'mcp', $4, $5, NULL, 'personal', '', 'web', 'platform', true,
			7, 6, '{"tool_error":1}', 2, 2, 1, 1, '{"500":7}')`, day, id, name, gid, "Группа "+tag); err != nil {
		t.Fatal(err)
	}
	// rejected confirmations: one tied by item_id and one by server/tool
	user := newUser(t, "tbl-"+tag+"@x.org")
	var conv uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO conversations (user_id, kind) VALUES ($1, 'topic') RETURNING id`, user).Scan(&conv); err != nil {
		t.Fatal(err)
	}
	for _, itemID := range []any{id, nil} {
		if _, err := pool.Exec(ctx, `INSERT INTO pending_confirmations (conversation_id, user_id, item_id, server, tool, args_enc, summary, status, created_at, expires_at)
			VALUES ($1, $2, $3, $4, 'write', '{}', 's', 'rejected', $5, $6)`, conv, user, itemID, name, day.Add(time.Hour), day.Add(48*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	svc := usageService()
	rows, _, meta, err := svc.Report(ctx, catalogusage.Filter{From: month, To: day, Step: "month", Groups: []uuid.UUID{gid}})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("TBL-01 rows = %d: %+v", len(rows), rows)
	}
	r := rows[0]
	if r.Calls != 7 || r.AdminCalls != 1 || r.ServiceCalls != 1 || r.ToolCount != 12 || r.ItemName != "Report Item" {
		t.Fatalf("TBL-01/05 row = %+v", r)
	}
	if r.ConfirmationsRejected == nil || *r.ConfirmationsRejected != 2 {
		t.Fatalf("TBL-02/03 confirmations = %v", r.ConfirmationsRejected)
	}
	if len(r.Groups) != 1 || r.Groups[0].Calls != 7 {
		t.Fatalf("TBL-01 group filter = %+v", r.Groups)
	}
	if meta.DataFrom == "" {
		t.Fatal("meta.dataFrom is empty")
	}
	b, err := catalogusage.CSV(rows)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	if !strings.HasPrefix(s, "\ufeff") || strings.Contains(s, "tbl-"+tag+"@x.org") || strings.Contains(s, "user_id") {
		t.Fatalf("CSV-02: %q", s)
	}
	recs, err := csv.NewReader(strings.NewReader(strings.TrimPrefix(s, "\ufeff"))).ReadAll()
	if err != nil || len(recs) != 2 || recs[1][1] != "Report Item" || recs[1][9] != "7" {
		t.Fatalf("CSV-01: %v %v", recs, err)
	}
}

// GOL-04, GOL-10: two items unpublished and one deleted in the window are
// reported as dropped out; the goal row is one per day and the summary reads it.
func TestGOL04_GOL10_GoalDropped(t *testing.T) {
	ctx := context.Background()
	tag := uuid.NewString()[:6]
	day := catalogusage.Today(time.Now()).AddDate(0, 0, -1)
	from := day.AddDate(0, 0, -89)
	unpublish := func(suffix string, withCalls bool) uuid.UUID {
		name := "gol-" + tag + "-" + suffix
		var id uuid.UUID
		if err := pool.QueryRow(ctx, `INSERT INTO catalog_items (type, name, title, source, mode, published, in_development, status)
			VALUES ('mcp', $1, $1, '{"kind":"url","url":"http://gol.invalid/mcp"}'::jsonb, 'platform', false, false, 'ok') RETURNING id`, name).Scan(&id); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx := context.Background()
			_, _ = pool.Exec(ctx, `DELETE FROM catalog_usage_daily WHERE item_id = $1`, id)
			_, _ = pool.Exec(ctx, `DELETE FROM catalog_item_publications WHERE item_id = $1`, id)
			_, _ = pool.Exec(ctx, `DELETE FROM catalog_items WHERE id = $1`, id)
		})
		if _, err := pool.Exec(ctx, `INSERT INTO catalog_item_publications (item_id, published_at, unpublished_at) VALUES ($1, $2, $3)`,
			id, from.AddDate(0, 0, -1), day); err != nil {
			t.Fatal(err)
		}
		var gid uuid.UUID
		if err := pool.QueryRow(ctx, `SELECT id FROM user_groups WHERE builtin = 'all'`).Scan(&gid); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO access_grants (group_id, kind, item_id) VALUES ($1, 'catalog_item', $2)`, gid, id); err != nil {
			t.Fatal(err)
		}
		if withCalls {
			if _, err := pool.Exec(ctx, `INSERT INTO catalog_usage_daily (day, item_id, item_name, item_type, group_id, caller_kind,
					available, calls, ok, users, sessions, admin_calls, service_calls)
				VALUES ($1,$2,$3,'mcp','`+catalogusage.ZeroUUID+`','personal',true,3,3,1,1,0,0)`, day.AddDate(0, 0, -5), id, name); err != nil {
				t.Fatal(err)
			}
		}
		return id
	}
	a := unpublish("a", true)
	unpublish("b", false)
	// the deleted one: a tombstone of the window
	name := "gol-" + tag + "-c"
	var del uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO catalog_item_tombstones (item_id, name, title, type, deleted_at)
		VALUES (gen_random_uuid(), $1, $1, 'mcp', $2) RETURNING item_id`, name, day.AddDate(0, 0, -2)).Scan(&del); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM catalog_item_tombstones WHERE item_id = $1`, del)
	})
	if _, err := pool.Exec(ctx, `INSERT INTO catalog_item_publications (item_id, published_at, unpublished_at) VALUES ($1, $2, $3)`,
		del, from.AddDate(0, 0, -1), day.AddDate(0, 0, -2)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO catalog_usage_daily (day, item_id, item_name, item_type, group_id, caller_kind,
			available, calls, ok, users, sessions, admin_calls, service_calls)
		VALUES ($1,$2,$3,'mcp','`+catalogusage.ZeroUUID+`','personal',true,1,1,1,1,0,0)`, day.AddDate(0, 0, -5), del, name); err != nil {
		t.Fatal(err)
	}
	svc := usageService()
	if err := svc.ComputeGoal(ctx, day); err != nil {
		t.Fatal(err)
	}
	var dead, total, dropped, withCalls int
	if err := pool.QueryRow(ctx, `SELECT dead, total, dropped_total, dropped_with_calls FROM catalog_usage_goal_daily WHERE day = $1`, day).
		Scan(&dead, &total, &dropped, &withCalls); err != nil {
		t.Fatal(err)
	}
	if dropped != 3 || withCalls != 2 {
		t.Fatalf("GOL-04 dropped total=%d with calls=%d (dead=%d total=%d a=%s)", dropped, withCalls, dead, total, a)
	}
	if err := svc.ComputeGoal(ctx, day); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM catalog_usage_goal_daily WHERE day = $1`, day).Scan(&n); err != nil || n != 1 {
		t.Fatalf("GOL-10 rows = %d %v", n, err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `DELETE FROM catalog_usage_goal_daily WHERE day = $1`, day)
		_, _ = pool.Exec(ctx, `DELETE FROM catalog_usage_daily WHERE item_id = $1`, del)
		_, _ = pool.Exec(ctx, `DELETE FROM catalog_item_publications WHERE item_id = $1`, del)
	})
}

func TestACC02_ACC06_ForServiceAgentUnavailable(t *testing.T) {
	ctx := context.Background()
	r := newAccessRig(t)
	cat := r.cat
	if _, err := pool.Exec(ctx, `UPDATE catalog_items SET published = false WHERE id = $1`, r.item.ID); err != nil {
		t.Fatal(err)
	}
	sm, unavailable, err := cat.ForServiceAgent(ctx, []string{r.item.Name}, nil, uuid.NewString(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(unavailable) != 1 || unavailable[0] != r.item.Name || len(sm.Servers) != 0 {
		t.Fatalf("ACC-02 unavailable=%v servers=%+v", unavailable, sm.Servers)
	}
	_, unavailable, err = cat.ForServiceAgent(ctx, []string{"absent-" + uuid.NewString()[:6]}, nil, uuid.NewString(), time.Hour)
	if err != nil || len(unavailable) != 1 {
		t.Fatalf("ACC-06 unavailable=%v err=%v", unavailable, err)
	}
}

// PIN-01, PIN-02, PIN-03, PIN-04: a pin requires a reason and a future date,
// hides the unused hint until the review date and appears in the overdue list.
func TestPIN01_PIN02_PIN03_PIN04_Pins(t *testing.T) {
	ctx := context.Background()
	name := "pin-" + uuid.NewString()[:6]
	id := usageItem(t, name, true)
	svc := usageService()
	actor := catalogusage.Actor{Email: "root@x.org"}
	if _, err := svc.PublishPin(ctx, actor, id, " ", nil); !isCodeErr(err, "reason_required") {
		t.Fatalf("PIN-03 reason: %v", err)
	}
	past := time.Now().Add(-time.Hour)
	if _, err := svc.PublishPin(ctx, actor, id, "waiting 1C", &past); !isCodeErr(err, "review_at_past") {
		t.Fatalf("PIN-03 past: %v", err)
	}
	now := catalogusage.Today(time.Now()).Add(12 * time.Hour)
	svc.Now = func() time.Time { return now }
	review := now.AddDate(0, 0, 90)
	p, err := svc.PublishPin(ctx, actor, id, "waiting 1C", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Effective || !p.ReviewAt.Equal(review) {
		t.Fatalf("PIN-01/04 pin = %+v, want review %s", p, review)
	}
	list, _, err := svc.PinList(ctx, false, 50, nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, x := range list {
		if x.ID == p.ID && x.Effective {
			found = true
		}
	}
	if !found {
		t.Fatalf("PIN-01 the pin is not listed: %+v", list)
	}
	svc.Now = func() time.Time { return review.Add(time.Minute) }
	overdue, _, err := svc.PinList(ctx, true, 50, nil)
	if err != nil {
		t.Fatal(err)
	}
	found = false
	for _, x := range overdue {
		if x.ID == p.ID && !x.Effective {
			found = true
		}
	}
	if !found {
		t.Fatalf("PIN-02 the overdue pin is not listed: %+v", overdue)
	}
	// summary over the aggregates of the day exercises the tiles and the meta
	svc.Now = nil
	to := catalogusage.Today(time.Now())
	if _, _, err := svc.Summary(ctx, to.AddDate(0, 0, -89), to, false); err != nil {
		t.Fatal(err)
	}
}
