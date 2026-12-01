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
	if _, err := s.Update(ctx, uid, mem, tasks.UpdateInput{Title: &title}); errCode(err) != "memory_task_locked" {
		t.Fatalf("memory task: %v", err)
	}
	if _, err := s.Get(ctx, uid, mem); err != nil {
		t.Fatal("a memory task is still listed and read by the site")
	}
	// the tools neither read nor change it (TSK-24, TSK-44)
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
