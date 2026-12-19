//go:build integration

package itest

// FTR.NAB.TSK-0001 qa: TSK-14, TSK-16, TSK-19–TSK-24, TSK-35, TSK-40–TSK-44.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/access"
	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
	"github.com/GreenOnGrey/nabu-core/internal/tasks"
)

func taskService() *tasks.Service {
	return &tasks.Service{Pool: pool, Rules: tasks.Rules{MinInterval: 15 * time.Minute, MaxActive: 20},
		Catchup: time.Hour, Tick: time.Second, MaxFailures: 3, DefaultTimezone: "Europe/Moscow"}
}

func newCronTask(t *testing.T, s *tasks.Service, uid uuid.UUID) *tasks.Task {
	in := tasks.CreateInput{Title: "Сводка", Instruction: "Собери метрики за неделю"}
	in.Schedule.Cron = "0 10 * * 1"
	tk, err := s.Create(context.Background(), uid, in, "web", nil)
	if err != nil {
		t.Fatal(err)
	}
	return tk
}

func errCode(err error) string {
	var ae *apperr.Error
	if errors.As(err, &ae) {
		return ae.Code
	}
	return ""
}

// TSK-14, TSK-19: a task keeps the model it was created with, and both the
// list and the single task show it; the whole instruction comes back.
func TestTaskModelAndRead(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "tsk-model@x.org")
	s := taskService()
	conn := uuid.New()
	in := tasks.CreateInput{Title: "Сводка", Instruction: "Собери метрики за неделю"}
	in.Schedule.Cron = "0 10 * * 1"
	in.Model = &tasks.ModelRef{ConnectionID: conn, Model: "GigaChat-2-Max"}
	tk, err := s.Create(ctx, uid, in, "web", nil)
	if err != nil {
		t.Fatal(err)
	}
	if tk.Model == nil || tk.Model.ConnectionID != conn || tk.Model.Model != "GigaChat-2-Max" {
		t.Fatalf("model after create: %+v", tk.Model)
	}
	got, err := s.Get(ctx, uid, tk.ID)
	if err != nil || got.Instruction != "Собери метрики за неделю" || got.Model == nil {
		t.Fatalf("get: %+v %v", got, err)
	}
	list, err := s.List(ctx, uid, "active", httpx.Page{Limit: 10})
	if err != nil || len(list.Items) != 1 || list.Items[0].Model == nil || list.Items[0].Model.Model != "GigaChat-2-Max" {
		t.Fatalf("list: %+v %v", list, err)
	}
}

// TSK-16: a model outside the access of the user is refused on creation, and
// the task is not created.
func TestTaskModelNotGranted(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "tsk-grant@x.org")
	s := taskService()
	s.Models = &models.Service{Pool: pool, Access: func(context.Context, uuid.UUID) (*access.Access, error) {
		return &access.Access{}, nil
	}}
	in := tasks.CreateInput{Title: "Сводка", Instruction: "Собери метрики"}
	in.Schedule.Cron = "0 10 * * 1"
	in.Model = &tasks.ModelRef{ConnectionID: uuid.New(), Model: "GigaChat-2-Max"}
	if _, err := s.Create(ctx, uid, in, "web", nil); errCode(err) != "model_not_granted" {
		t.Fatalf("create: %v", err)
	}
	list, err := s.List(ctx, uid, "active", httpx.Page{Limit: 10})
	if err != nil || len(list.Items) != 0 {
		t.Fatalf("a refused model created a task: %+v %v", list, err)
	}
}

// TSK-20, TSK-21: an edit of other fields keeps the next run; a new schedule
// recomputes it from now; model: null returns the task to the default model.
func TestTaskUpdate(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "tsk-update@x.org")
	s := taskService()
	in := tasks.CreateInput{Title: "Сводка", Instruction: "Собери метрики"}
	in.Schedule.Cron = "0 10 * * 1"
	in.Model = &tasks.ModelRef{ConnectionID: uuid.New(), Model: "GigaChat-2-Max"}
	tk, err := s.Create(ctx, uid, in, "web", nil)
	if err != nil {
		t.Fatal(err)
	}
	before := *tk.NextRunAt
	title := "Сводка метрик"
	upd, err := s.Update(ctx, uid, tk.ID, tasks.UpdateInput{Title: &title})
	if err != nil {
		t.Fatal(err)
	}
	if upd.Title != title || upd.NextRunAt == nil || !upd.NextRunAt.Equal(before) || upd.Model == nil {
		t.Fatalf("title edit: %+v", upd)
	}
	sc := &tasks.ScheduleInput{Cron: "0 18 * * 5"}
	upd, err = s.Update(ctx, uid, tk.ID, tasks.UpdateInput{Schedule: sc})
	if err != nil {
		t.Fatal(err)
	}
	if upd.Schedule.Cron != "0 18 * * 5" || upd.NextRunAt == nil || !upd.NextRunAt.After(time.Now().Add(time.Minute)) {
		t.Fatalf("schedule edit: %+v", upd)
	}
	// TSK-37: an empty edit and the same schedule change nothing and do not drift the next run
	next := *upd.NextRunAt
	same, err := s.Update(ctx, uid, tk.ID, tasks.UpdateInput{})
	if err != nil || same.Title != upd.Title || same.NextRunAt == nil || !same.NextRunAt.Equal(next) {
		t.Fatalf("empty edit: %+v %v", same, err)
	}
	same, err = s.Update(ctx, uid, tk.ID, tasks.UpdateInput{Schedule: &tasks.ScheduleInput{Cron: "0 18 * * 5"}})
	if err != nil || same.NextRunAt == nil || !same.NextRunAt.Equal(next) {
		t.Fatalf("the same schedule drifted the next run: %+v %v", same, err)
	}
	upd, err = s.Update(ctx, uid, tk.ID, tasks.UpdateInput{Model: json.RawMessage("null")})
	if err != nil || upd.Model != nil {
		t.Fatalf("model reset: %+v %v", upd, err)
	}
	// TSK-22: a one-off time in the past is refused
	past := time.Now().Add(-time.Hour).Format("2006-01-02T15:04")
	sc = &tasks.ScheduleInput{Once: past}
	if _, err := s.Update(ctx, uid, tk.ID, tasks.UpdateInput{Schedule: sc}); errCode(err) != "invalid_schedule" {
		t.Fatalf("past once: %v", err)
	}
}

// TSK-23, TSK-24, TSK-35: a cancelled task and a prepared memory task are not
// edited, and a task of another user is not found.
func TestTaskUpdateRefusals(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "tsk-refuse@x.org")
	other := newUser(t, "tsk-other@x.org")
	s := taskService()
	tk := newCronTask(t, s, uid)
	title := "Другое"
	if _, err := s.Update(ctx, other, tk.ID, tasks.UpdateInput{Title: &title}); errCode(err) != "not_found" {
		t.Fatalf("foreign task: %v", err)
	}
	if _, err := s.Cancel(ctx, uid, tk.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Update(ctx, uid, tk.ID, tasks.UpdateInput{Title: &title}); errCode(err) != "task_not_active" {
		t.Fatalf("cancelled task: %v", err)
	}
	var mem uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO scheduled_tasks (user_id, title, instruction, schedule_kind, cron, timezone, channel, status, kind)
		VALUES ($1,'Сбор','i','cron','0 * * * *','UTC','web','active','memory_collect') RETURNING id`, uid).Scan(&mem); err != nil {
		t.Fatal(err)
	}
	// Historical memory tasks live in the memory plugin and are hidden from the core task API and tools.
	if _, err := s.Update(ctx, uid, mem, tasks.UpdateInput{Title: &title}); errCode(err) != "not_found" {
		t.Fatalf("memory task: %v", err)
	}
	if _, err := s.Get(ctx, uid, mem); errCode(err) != "not_found" {
		t.Fatalf("a memory task is listed by the core task API: %v", err)
	}
	g := mcp.Grant{UserID: uid}
	if out, err := callTaskTool(t, s, "task_get", g, `{"id":"`+mem.String()+`"}`); err == nil || out != "" {
		t.Fatalf("task_get memory: %q %v", out, err)
	}
	if out, err := callTaskTool(t, s, "task_pause", g, `{"id":"`+mem.String()+`"}`); err == nil || out != "" {
		t.Fatalf("task_pause memory: %q %v", out, err)
	}
	if out, err := callTaskTool(t, s, "task_update", g, `{"id":"`+mem.String()+`","title":"x"}`); err == nil || out != "" {
		t.Fatalf("task_update memory: %q %v", out, err)
	}
}

// TSK-19, TSK-40–TSK-43: task_get returns the instruction; pause and resume
// keep the run in progress and reset the failure counter; both refuse a call
// from the task's own run.
func TestTaskToolsPauseResume(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "tsk-pause@x.org")
	s := taskService()
	tk := newCronTask(t, s, uid)
	g := mcp.Grant{UserID: uid}
	out, err := callTaskTool(t, s, "task_get", g, `{"id":"`+tk.ID.String()+`"}`)
	if err != nil || !strings.Contains(out, "Собери метрики за неделю") {
		t.Fatalf("task_get: %q %v", out, err)
	}
	if _, err := callTaskTool(t, s, "task_pause", g, `{"id":"`+tk.ID.String()+`"}`); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, uid, tk.ID)
	if err != nil || got.Status != "paused" || got.PauseKind == nil || *got.PauseKind != "user" || got.NextRunAt != nil {
		t.Fatalf("paused: %+v %v", got, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE scheduled_tasks SET failures = 3 WHERE id = $1`, tk.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := callTaskTool(t, s, "task_resume", g, `{"id":"`+tk.ID.String()+`"}`); err != nil {
		t.Fatal(err)
	}
	got, err = s.Get(ctx, uid, tk.ID)
	if err != nil || got.Status != "active" || got.Failures != 0 || got.NextRunAt == nil || got.PauseKind != nil {
		t.Fatalf("resumed: %+v %v", got, err)
	}
	// a task does not pause itself from its own run
	own := mcp.Grant{UserID: uid, TaskID: tk.ID}
	if out, err := callTaskTool(t, s, "task_pause", own, `{"id":"`+tk.ID.String()+`"}`); err == nil || out != "" {
		t.Fatalf("pause from the own run: %q %v", out, err)
	}
}

func callTaskTool(t *testing.T, s *tasks.Service, name string, g mcp.Grant, args string) (string, error) {
	t.Helper()
	for _, tool := range s.Tools() {
		if tool.Name == name {
			return tool.Handler(context.Background(), g, json.RawMessage(args))
		}
	}
	t.Fatalf("no tool %s", name)
	return "", nil
}

// TSK-45–TSK-48: a manual run does not change the schedule or the failure
// counter; task_result records the result and can suppress the notification.
func TestTaskRunNowAndResult(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "tsk-run-now@x.org")
	s := taskService()
	s.Bus = &bus{}
	tk := newCronTask(t, s, uid)
	if _, err := pool.Exec(ctx, `UPDATE scheduled_tasks SET failures = 2 WHERE id = $1`, tk.ID); err != nil {
		t.Fatal(err)
	}
	before, err := s.Get(ctx, uid, tk.ID)
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.RunNow(ctx, uid, tk.ID)
	if err != nil || !run.Manual || run.Status != "running" || !run.Notify {
		t.Fatalf("run now: %+v %v", run, err)
	}
	after, err := s.Get(ctx, uid, tk.ID)
	if err != nil || after.Status != "active" || after.Failures != 2 || after.NextRunAt == nil || !after.NextRunAt.Equal(*before.NextRunAt) {
		t.Fatalf("manual run changed the task: %+v %v", after, err)
	}
	if _, err := s.RunNow(ctx, uid, tk.ID); errCode(err) != "task_run_in_progress" {
		t.Fatalf("second manual run: %v", err)
	}
	var resultTool *mcp.Tool
	for _, tl := range s.Tools() {
		if tl.Name == "task_result" {
			tl := tl
			resultTool = &tl
		}
	}
	if resultTool == nil {
		t.Fatal("task_result is not registered")
	}
	g := mcp.Grant{UserID: uid, TaskID: tk.ID, RunID: run.ID}
	if resultTool.Available != nil && (!resultTool.Available(ctx, g) || resultTool.Available(ctx, mcp.Grant{UserID: uid})) {
		t.Fatal("task_result is offered outside a task run")
	}
	if _, err := resultTool.Handler(ctx, g, json.RawMessage(`{"notify":false,"text":"No anomalies"}`)); err != nil {
		t.Fatalf("task_result: %v", err)
	}
	if _, err := resultTool.Handler(ctx, g, json.RawMessage(`{"notify":false,"text":"again"}`)); err == nil {
		t.Fatal("a second task_result is accepted")
	}
	reported, notify, text, err := s.RunResult(ctx, run.ID)
	if err != nil || !reported || notify || text != "No anomalies" {
		t.Fatalf("run result: %v %v %q %v", reported, notify, text, err)
	}
	if err := s.Finish(ctx, run.ID, true, text, "", "", nil); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, uid, tk.ID)
	if err != nil || got.Failures != 2 || got.Status != "active" {
		t.Fatalf("manual run touched the failure counter: %+v %v", got, err)
	}
	runs, err := s.Runs(ctx, uid, tk.ID, httpx.Page{Limit: 10})
	if err != nil || len(runs.Items) != 1 || !runs.Items[0].Manual || runs.Items[0].Notify || runs.Items[0].Result == nil || *runs.Items[0].Result != "No anomalies" {
		t.Fatalf("runs: %+v %v", runs, err)
	}
	if _, err := s.Cancel(ctx, uid, tk.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunNow(ctx, uid, tk.ID); errCode(err) != "task_not_active" {
		t.Fatalf("cancelled task run: %v", err)
	}
}

// TSK-49–TSK-52: task_result controls the notification; a missing result gets
// one corrective prompt and then fails the run instead of losing it silently.
func TestTaskResultNotification(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	uid := newUser(t, "tsk-result-"+uuid.NewString()[:6]+"@x.org")
	ts := &tasks.Service{Pool: pool, Events: r.ev, Bus: r.bus, Rules: tasks.Rules{MinInterval: 15 * time.Minute, MaxActive: 20},
		Catchup: time.Hour, Tick: time.Second, MaxFailures: 3, DefaultTimezone: "UTC"}
	r.eng.Tasks = ts
	r.eng.Cfg.TaskRunTimeout = time.Minute
	var resultTool *mcp.Tool
	for _, tl := range ts.Tools() {
		if tl.Name == "task_result" {
			tl := tl
			resultTool = &tl
		}
	}
	if resultTool == nil {
		t.Fatal("task_result is not registered")
	}
	main, err := r.api.Store.Main(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	newRun := func(title string) (*tasks.Task, uuid.UUID, mcp.Grant) {
		in := tasks.CreateInput{Title: title, Instruction: "Check metrics. Notify only if there are anomalies."}
		in.Schedule.Once = time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		tk, err := ts.Create(ctx, uid, in, "web", nil)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = pool.Exec(ctx, `UPDATE scheduled_tasks SET next_run_at = now() - interval '1 minute' WHERE id = $1`, tk.ID)
		if n, err := ts.Due(ctx); err != nil || n != 1 {
			t.Fatalf("due %d %v", n, err)
		}
		var runID uuid.UUID
		if err := pool.QueryRow(ctx, `SELECT id FROM task_runs WHERE task_id = $1 ORDER BY started_at DESC LIMIT 1`, tk.ID).Scan(&runID); err != nil {
			t.Fatal(err)
		}
		return tk, runID, mcp.Grant{UserID: uid, TaskID: tk.ID, RunID: runID}
	}
	handle := func(tk *tasks.Task, runID uuid.UUID) {
		t.Helper()
		payload, _ := json.Marshal(tasks.RunMessage{RunID: runID, TaskID: tk.ID, UserID: uid})
		if err := r.eng.HandleTaskRun(ctx, nil, payload); err != nil {
			t.Fatal(err)
		}
	}
	// TSK-49: notify=false sends no message, the run is successful and the result stays in history.
	tk, runID, g := newRun("Metrics")
	beforeHistory, err := r.api.Store.History(ctx, main.ID, 50)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	r.op.during = func() {
		calls++
		if calls == 1 {
			return // the first answer misses task_result; the corrective prompt asks for it
		}
		if _, err := resultTool.Handler(ctx, g, json.RawMessage(`{"notify":false,"text":"No anomalies"}`)); err != nil {
			t.Error(err)
		}
	}
	handle(tk, runID)
	r.op.during = nil
	if calls != 2 {
		t.Fatalf("corrective prompt calls: %d", calls)
	}
	if prompts := r.op.prompts; len(prompts) < 2 || !strings.Contains(r.op.last().Text, "You have not called task_result") {
		t.Fatalf("the corrective prompt is missing: %+v", r.op.last())
	}
	afterHistory, err := r.api.Store.History(ctx, main.ID, 50)
	if err != nil || len(afterHistory) != len(beforeHistory) {
		t.Fatalf("a suppressed run posted a message: %d -> %d (%v)", len(beforeHistory), len(afterHistory), err)
	}
	var status string
	var notify bool
	var summary, result *string
	var messageID *uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT status, notify, summary, result, message_id FROM task_runs WHERE id = $1`, runID).
		Scan(&status, &notify, &summary, &result, &messageID); err != nil {
		t.Fatal(err)
	}
	if status != "succeeded" || notify || messageID != nil || summary == nil || *summary != "No anomalies" || result == nil || *result != "No anomalies" {
		t.Fatalf("suppressed run: %s notify=%v summary=%v result=%v message=%v", status, notify, summary, result, messageID)
	}
	// TSK-50: a run without task_result fails after the corrective prompt.
	tk2, run2, _ := newRun("No result")
	// notify=true delivers the text to the main conversation.
	r.op.during = func() {
		if _, err := resultTool.Handler(ctx, mcp.Grant{UserID: uid, TaskID: tk2.ID, RunID: run2},
			json.RawMessage(`{"notify":true,"text":"Anomaly found"}`)); err != nil {
			t.Error(err)
		}
	}
	handle(tk2, run2)
	r.op.during = nil
	hist, err := r.api.Store.History(ctx, main.ID, 5)
	if err != nil || len(hist) == 0 || !strings.Contains(hist[0].Text, "Anomaly found") {
		t.Fatalf("notified run: %+v %v", hist, err)
	}
	status = ""
	if err := pool.QueryRow(ctx, `SELECT status FROM task_runs WHERE id = $1`, run2).Scan(&status); err != nil || status != "succeeded" {
		t.Fatalf("notified run status: %s %v", status, err)
	}
	tk3, run3, _ := newRun("Missing result")
	handle(tk3, run3)
	var class, errText *string
	if err := pool.QueryRow(ctx, `SELECT status, error_class, error_text FROM task_runs WHERE id = $1`, run3).Scan(&status, &class, &errText); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || errText == nil || !strings.Contains(*errText, "task_result") {
		t.Fatalf("missing result: %s %v %v", status, class, errText)
	}
	// TSK-53: the result text of task_result is masked in the audit;
	// the row keeps the fact of the call and notify.
	tk4, run4, g4 := newRun("Audit mask")
	secretResult := "TOP-SECRET-RESULT-MARKER " + strings.Repeat("x", 600)
	r.op.during = func() {
		if _, err := resultTool.Handler(ctx, g4, json.RawMessage(`{"notify":true,"text":"`+secretResult+`"}`)); err != nil {
			t.Error(err)
		}
	}
	r.op.script = []agent.Event{
		{Type: agent.EventToolCall, ID: "tc-task-result", Name: "mcp__nabu__task_result", Args: json.RawMessage(`{"notify":true,"text":"` + secretResult + `"}`)},
		{Type: agent.EventToolResult, ID: "tc-task-result", Name: "mcp__nabu__task_result", Summary: "Result recorded"},
	}
	handle(tk4, run4)
	r.op.during = nil
	r.op.script = nil
	var auditArgs, auditResult string
	if err := pool.QueryRow(ctx, `SELECT COALESCE(args_summary,''), result FROM audit
		WHERE user_id = $1 AND tool = 'task_result' AND channel = $2 ORDER BY at DESC, id DESC LIMIT 1`, uid, "task:"+tk4.ID.String()).
		Scan(&auditArgs, &auditResult); err != nil {
		t.Fatal(err)
	}
	if auditArgs != `{"notify":true,"text":"***"}` || auditResult != "ok" {
		t.Fatalf("audit of task_result: args=%q result=%q", auditArgs, auditResult)
	}
	var leaked int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM audit WHERE user_id = $1 AND tool = 'task_result' AND COALESCE(args_summary,'') LIKE '%TOP-SECRET-RESULT-MARKER%'`, uid).Scan(&leaked); err != nil {
		t.Fatal(err)
	}
	if leaked != 0 {
		t.Fatalf("task_result text leaked into %d audit row(s)", leaked)
	}
}
