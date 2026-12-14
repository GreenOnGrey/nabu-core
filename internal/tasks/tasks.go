package tasks

// The test cases named in this file are also of FTR.NAB.CMN-0001.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/kafka"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

// Task is a scheduled task as the API shows it (tech §3.2a).
type Task struct {
	ID          uuid.UUID  `json:"id"`
	Title       string     `json:"title"`
	Instruction string     `json:"instruction"`
	Schedule    Schedule   `json:"schedule"`
	Channel     string     `json:"channel"`
	Status      string     `json:"status"`
	NextRunAt   *time.Time `json:"nextRunAt"`
	Failures    int        `json:"failures"`
	PauseReason *string    `json:"pauseReason"`
	LastRun     *LastRun   `json:"lastRun"`
	CreatedAt   time.Time  `json:"createdAt"`
	// Kind is agent for a task created in the chat, or a prepared memory task
	// (FTR.NAB.CMN-0003 R13, R14); PauseKind tells why a memory task waits.
	Kind      string          `json:"kind"`
	PauseKind *string         `json:"pauseKind"`
	Settings  json.RawMessage `json:"settings,omitempty"`
	// Model is the model of the task (FTR.NAB.TSK-0001 R1); nil means "by
	// default" — the model of the agent at the moment of a run.
	Model  *TaskModel `json:"model"`
	userID uuid.UUID
	// the stored pair, resolved into Model for the user who asks
	modelConn *uuid.UUID
	modelID   *string
}

// TaskModel is the model of a task as the API shows it: the pair that is
// stored, its names for the user, and whether it is still available to them.
type TaskModel struct {
	ConnectionID uuid.UUID `json:"connectionId"`
	Model        string    `json:"model"`
	Name         string    `json:"name"`
	Connection   string    `json:"connection"`
	Available    bool      `json:"available"`
}

// LastRun is the outcome of the latest run.
type LastRun struct {
	At      time.Time `json:"at"`
	Status  string    `json:"status"`
	Summary *string   `json:"summary"`
	Error   *string   `json:"error,omitempty"`
}

// Run is one run of a task.
type Run struct {
	ID         uuid.UUID  `json:"id"`
	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt *time.Time `json:"finishedAt"`
	Status     string     `json:"status"`
	Summary    *string    `json:"summary"`
	MessageID  *uuid.UUID `json:"messageId"`
	// DeliveryNote: channel_unavailable — the channel was not available, the
	// result went to the web (R5, CH-07).
	DeliveryNote *string    `json:"deliveryNote"`
	ErrorClass   *string    `json:"errorClass"`
	ErrorText    *string    `json:"errorText"`
	ScheduledFor *time.Time `json:"scheduledFor"`
	// Model is the model the run was executed on (FTR.NAB.TSK-0001 R1);
	// ModelNote = model_unavailable — the task asked for a model that had
	// stopped being available, and the run went on the default one.
	Model     *string `json:"model"`
	ModelNote *string `json:"modelNote,omitempty"`
	// Manual is a run started by «Run now» (FTR.NAB.CMN-0001 R36): it does not
	// change the schedule or the failure counter.
	Manual bool `json:"manual"`
	// Notify is false when the run called task_result with notify=false and
	// the user receives no message (FTR.NAB.CMN-0001 R37).
	Notify bool `json:"notify"`
	// Result is the full result recorded by task_result.
	Result *string `json:"result,omitempty"`
}

const runCols = `id, started_at, finished_at, status, summary, message_id, error_class, error_text, scheduled_for, delivery_note, model, model_note, manual, notify, result`

func scanRun(row pgx.Row) (*Run, error) {
	var r Run
	if err := row.Scan(&r.ID, &r.StartedAt, &r.FinishedAt, &r.Status, &r.Summary, &r.MessageID, &r.ErrorClass, &r.ErrorText,
		&r.ScheduledFor, &r.DeliveryNote, &r.Model, &r.ModelNote, &r.Manual, &r.Notify, &r.Result); err != nil {
		return nil, err
	}
	return &r, nil
}

// RunMessage is the payload of nabu.task.run.
type RunMessage struct {
	RunID  uuid.UUID `json:"runId"`
	TaskID uuid.UUID `json:"taskId"`
	UserID uuid.UUID `json:"userId"`
}

// Service manages tasks and plans their runs.
type Service struct {
	Pool    *pgxpool.Pool
	Events  events.Publisher
	Bus     kafka.Publisher
	Rules   Rules
	Catchup time.Duration
	Tick    time.Duration
	// Models validates and describes the model of a task
	// (FTR.NAB.TSK-0001 R1); nil in tests that do not use models.
	Models *models.Service
	// MaxFailures in a row pause a task (R38).
	MaxFailures int
	// DefaultTimezone is used when the profile has none.
	DefaultTimezone string
	// Deliverable reports whether results can be delivered to the channel of
	// the user now (FTR.NAB.CMN-0002 R5): the channel is available, Telegram is
	// bound, the user wrote to the VK Teams bot; the reason explains a refusal.
	Deliverable func(ctx context.Context, uid uuid.UUID, channel string) (bool, string)
	// MemoryGate checks what a memory task needs before it is switched on
	// (FTR.NAB.CMN-0003 R13, R21): the consent and the connected sources.
	MemoryGate func(ctx context.Context, uid uuid.UUID, kind string, settings []byte) error
	now        func() time.Time
}

func (s *Service) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

const taskCols = `t.id, t.user_id, t.title, t.instruction, t.schedule_kind, t.run_at, COALESCE(t.cron,''), t.timezone, t.channel, t.status,
	t.next_run_at, t.failures, t.pause_reason, t.created_at, t.kind, t.pause_kind, t.settings, t.model_connection_id, t.model,
	lr.started_at, lr.status, lr.summary, lr.error_text`

const taskFrom = ` FROM scheduled_tasks t LEFT JOIN LATERAL (SELECT started_at, status, summary, error_text FROM task_runs r
	WHERE r.task_id = t.id ORDER BY started_at DESC LIMIT 1) lr ON true`

func scanTask(row pgx.Row) (*Task, error) {
	var t Task
	var lrAt *time.Time
	var lrStatus, lrSummary, lrErr *string
	if err := row.Scan(&t.ID, &t.userID, &t.Title, &t.Instruction, &t.Schedule.Kind, &t.Schedule.At, &t.Schedule.Cron, &t.Schedule.Timezone,
		&t.Channel, &t.Status, &t.NextRunAt, &t.Failures, &t.PauseReason, &t.CreatedAt, &t.Kind, &t.PauseKind, &t.Settings,
		&t.modelConn, &t.modelID, &lrAt, &lrStatus, &lrSummary, &lrErr); err != nil {
		return nil, err
	}
	if t.Kind == KindAgent {
		t.Settings = nil
	}
	t.Schedule.Human = Human(t.Schedule.Kind, t.Schedule.Cron, t.Schedule.At, t.Schedule.Timezone)
	if lrAt != nil {
		t.LastRun = &LastRun{At: *lrAt, Status: *lrStatus, Summary: lrSummary, Error: lrErr}
	}
	return &t, nil
}

// modelKey is the pair a task stores: the connection and the model in it.
type modelKey struct {
	conn  uuid.UUID
	model string
}

// availableModels is what the user may choose now (FTR.NAB.TSK-0001 R1). The
// second result is false when the lookup failed or the service has no models:
// an unknown model is not reported as an unavailable one.
func (s *Service) availableModels(ctx context.Context, uid uuid.UUID) (map[modelKey]models.AvailableModel, bool) {
	out := map[modelKey]models.AvailableModel{}
	if s.Models == nil {
		return out, false
	}
	avail, err := s.Models.AvailableFor(ctx, uid)
	if err != nil {
		return out, false
	}
	for _, a := range avail {
		out[modelKey{a.ConnectionID, a.Model}] = a
	}
	return out, true
}

// decorateModel turns the stored pair into what the API shows: the names of
// the model and its connection, and whether the user may still use it. A model
// that is gone from the connection keeps the stored id as its name.
func (s *Service) decorateModel(ctx context.Context, avail map[modelKey]models.AvailableModel, known bool, t *Task) {
	if t.modelConn == nil || t.modelID == nil {
		return
	}
	m := &TaskModel{ConnectionID: *t.modelConn, Model: *t.modelID, Name: *t.modelID, Available: known}
	if a, ok := avail[modelKey{*t.modelConn, *t.modelID}]; ok {
		m.Name, m.Connection, m.Available = a.Name, a.Connection, true
		t.Model = m
		return
	}
	// the pair is not granted, or the lookup failed: the names still come from
	// the connection, so the panel can show them
	if s.Models != nil {
		if c, err := s.Models.Get(ctx, *t.modelConn); err == nil && c != nil {
			m.Connection = c.Name
			for _, d := range c.Models {
				if d.ID == *t.modelID && d.Name != "" {
					m.Name = d.Name
				}
			}
		}
	}
	t.Model = m
}

// Get loads a task of the user.
func (s *Service) Get(ctx context.Context, uid, id uuid.UUID) (*Task, error) {
	t, err := scanTask(s.Pool.QueryRow(ctx, `SELECT `+taskCols+taskFrom+` WHERE t.id = $1 AND t.user_id = $2`, id, uid))
	if postgres.IsNoRows(err) {
		return nil, apperr.NotFound("not_found", "task not found")
	}
	if err != nil {
		return nil, err
	}
	avail, known := s.availableModels(ctx, uid)
	s.decorateModel(ctx, avail, known, t)
	return t, nil
}

// List lists the tasks of the user; status active also shows paused ones.
func (s *Service) List(ctx context.Context, uid uuid.UUID, status string, page httpx.Page) (httpx.List[Task], error) {
	var statuses []string
	switch status {
	case "", "active":
		statuses = []string{"active", "paused"}
	case "done", "cancelled", "paused":
		statuses = []string{status}
	case "all":
		statuses = []string{"active", "paused", "done", "cancelled"}
	default:
		return httpx.List[Task]{}, apperr.BadRequest("invalid_status", "status is active, done or cancelled")
	}
	args := []any{uid, statuses, page.Limit + 1}
	cond := ""
	if page.Cursor != nil {
		cond = ` AND (t.created_at, t.id) < ($4, $5)`
		args = append(args, page.Cursor.T, page.Cursor.ID)
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+taskCols+taskFrom+` WHERE t.user_id = $1 AND t.status = ANY($2)`+cond+
		` ORDER BY t.created_at DESC, t.id DESC LIMIT $3`, args...)
	if err != nil {
		return httpx.List[Task]{}, err
	}
	defer rows.Close()
	var out []Task
	avail, known := s.availableModels(ctx, uid)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return httpx.List[Task]{}, err
		}
		s.decorateModel(ctx, avail, known, t)
		out = append(out, *t)
	}
	return httpx.NewList(out, page.Limit, func(t Task) (time.Time, string) { return t.CreatedAt, t.ID.String() }), rows.Err()
}

// Runs lists the runs of a task.
func (s *Service) Runs(ctx context.Context, uid, id uuid.UUID, page httpx.Page) (httpx.List[Run], error) {
	if _, err := s.Get(ctx, uid, id); err != nil {
		return httpx.List[Run]{}, err
	}
	args := []any{id, page.Limit + 1}
	cond := ""
	if page.Cursor != nil {
		cond = ` AND (started_at, id) < ($3, $4)`
		args = append(args, page.Cursor.T, page.Cursor.ID)
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+runCols+`
		FROM task_runs WHERE task_id = $1`+cond+` ORDER BY started_at DESC, id DESC LIMIT $2`, args...)
	if err != nil {
		return httpx.List[Run]{}, err
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return httpx.List[Run]{}, err
		}
		out = append(out, *r)
	}
	return httpx.NewList(out, page.Limit, func(r Run) (time.Time, string) { return r.StartedAt, r.ID.String() }), rows.Err()
}

// sameTime tells two nullable instants apart (nil is "never").
func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

// sameModel tells two nullable stored models apart.
func sameModel(conn *uuid.UUID, model *string, conn2 *uuid.UUID, model2 *string) bool {
	if conn == nil || model == nil || conn2 == nil || model2 == nil {
		return conn == nil && model == nil && conn2 == nil && model2 == nil
	}
	return *conn == *conn2 && *model == *model2
}

func (s *Service) publish(ctx context.Context, typ string, uid uuid.UUID, data any) {
	if s.Events != nil {
		s.Events.Publish(ctx, events.Event{Type: typ, UserID: &uid, Data: data})
	}
}

// ModelRef is the model a task runs on: the connection and the model in it
// (FTR.NAB.TSK-0001 R1).
type ModelRef struct {
	ConnectionID uuid.UUID `json:"connectionId"`
	Model        string    `json:"model"`
}

// CreateInput are the arguments of task_create.
type CreateInput struct {
	Title       string `json:"title"`
	Instruction string `json:"instruction"`
	Schedule    struct {
		Once string `json:"once"`
		Cron string `json:"cron"`
	} `json:"schedule"`
	Channel string    `json:"channel"`
	Model   *ModelRef `json:"model,omitempty"`
}

// UpdateInput are the arguments of PATCH /tasks/{id} and task_update: an
// absent field stays as it is, and model: null returns the task to the model
// of the agent.
type UpdateInput struct {
	Title       *string         `json:"title"`
	Instruction *string         `json:"instruction"`
	Schedule    *ScheduleInput  `json:"schedule"`
	Channel     *string         `json:"channel"`
	Model       json.RawMessage `json:"model"`
}

// ScheduleInput replaces the whole schedule: either once or cron.
type ScheduleInput struct {
	Once string `json:"once"`
	Cron string `json:"cron"`
}

// location loads the time zone of the user; a broken one falls back to the
// default of the stand (R38).
func (s *Service) location(ctx context.Context, uid uuid.UUID) (string, *time.Location, error) {
	var tz string
	if err := s.Pool.QueryRow(ctx, `SELECT timezone FROM users WHERE id = $1`, uid).Scan(&tz); err != nil {
		return "", nil, err
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		tz = s.DefaultTimezone
		loc, _ = time.LoadLocation(tz)
	}
	return tz, loc, nil
}

// channel normalizes the delivery channel: the default when empty, web for the
// channels of a conversation, and the availability rule of R35.
func (s *Service) channel(ctx context.Context, uid uuid.UUID, raw, def string, explicit bool) (string, error) {
	ch := strings.TrimSpace(raw)
	if ch == "" {
		ch = def
	}
	if strings.HasPrefix(ch, "client:") || strings.HasPrefix(ch, "task:") || ch == "" {
		ch = domain.ChannelWeb
	}
	ch = domain.ChannelOf(ch)
	if !explicit && ch == domain.ChannelEmail {
		ch = domain.ChannelWeb // R11: mail delivers only when the user asked for it
	}
	switch ch {
	case domain.ChannelWeb:
	case domain.ChannelTelegram, domain.ChannelVKTeams, domain.ChannelEmail:
		if s.Deliverable != nil {
			if ok, why := s.Deliverable(ctx, uid, ch); !ok {
				return "", fmt.Errorf("results cannot be delivered to %s: %s; choose web", ch, why)
			}
		}
	default:
		return "", fmt.Errorf("unknown channel %q: use web, telegram, vkteams or email", ch)
	}
	return ch, nil
}

// schedule validates a schedule and returns its kind, cron, one-off time and
// the next run; the error text is for the agent to ask the user.
func (s *Service) schedule(in ScheduleInput, loc *time.Location, now time.Time) (string, string, *time.Time, time.Time, error) {
	switch {
	case in.Once != "" && in.Cron != "":
		return "", "", nil, time.Time{}, fmt.Errorf("give either schedule.once or schedule.cron")
	case in.Once != "":
		at, err := ParseOnce(in.Once, loc)
		if err != nil {
			return "", "", nil, time.Time{}, err
		}
		if !at.After(now) {
			return "", "", nil, time.Time{}, fmt.Errorf("the time %s is in the past (now %s in %s)", at.In(loc).Format("2006-01-02 15:04"), now.In(loc).Format("2006-01-02 15:04"), loc)
		}
		return "once", "", &at, at, nil
	case in.Cron != "":
		first, err := s.Rules.ValidateCron(in.Cron, loc, now)
		if err != nil {
			return "", "", nil, time.Time{}, err
		}
		return "cron", strings.Join(strings.Fields(in.Cron), " "), nil, first, nil
	default:
		return "", "", nil, time.Time{}, fmt.Errorf("the schedule is missing: ask the user when to run it")
	}
}

// checkModel refuses a model that is not granted to the user (R1); a service
// without models accepts any pair (tests).
func (s *Service) checkModel(ctx context.Context, uid uuid.UUID, m ModelRef) error {
	if m.ConnectionID == uuid.Nil || strings.TrimSpace(m.Model) == "" {
		return apperr.Unprocessable("invalid_model", "the connection and the model are required").With("field", "model")
	}
	if s.Models == nil {
		return nil
	}
	avail, err := s.Models.AvailableFor(ctx, uid)
	if err != nil {
		return err
	}
	for _, a := range avail {
		if a.ConnectionID == m.ConnectionID && a.Model == m.Model {
			return nil
		}
	}
	return apperr.Unprocessable("model_not_granted", "the model is not granted to you").With("field", "model")
}

// Create validates and creates a task (R35, R38). Validation errors are
// returned as text for the agent to ask the user (tech §3.2a).
func (s *Service) Create(ctx context.Context, uid uuid.UUID, in CreateInput, defaultChannel string, fromMessage *uuid.UUID) (*Task, error) {
	in.Title, in.Instruction = strings.TrimSpace(in.Title), strings.TrimSpace(in.Instruction)
	if in.Title == "" || in.Instruction == "" {
		return nil, fmt.Errorf("title and instruction are required")
	}
	var mc *uuid.UUID
	var mid *string
	if in.Model != nil {
		if err := s.checkModel(ctx, uid, *in.Model); err != nil {
			return nil, err
		}
		mc, mid = &in.Model.ConnectionID, &in.Model.Model
	}
	tz, loc, err := s.location(ctx, uid)
	if err != nil {
		return nil, err
	}
	ch, err := s.channel(ctx, uid, in.Channel, defaultChannel, in.Channel != "")
	if err != nil {
		return nil, err
	}
	kind, cronExpr, runAt, next, err := s.schedule(ScheduleInput{Once: in.Schedule.Once, Cron: in.Schedule.Cron}, loc, s.clock())
	if err != nil {
		return nil, err
	}
	var id uuid.UUID
	err = postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		// Serialize per user for the limit.
		if _, err := tx.Exec(ctx, `SELECT 1 FROM users WHERE id = $1 FOR UPDATE`, uid); err != nil {
			return err
		}
		var active int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM scheduled_tasks WHERE user_id = $1 AND status IN ('active','paused') AND kind = 'agent'`, uid).Scan(&active); err != nil {
			return err
		}
		if active >= s.Rules.MaxActive {
			return fmt.Errorf("the user already has %d active tasks, the limit is %d; cancel one first", active, s.Rules.MaxActive)
		}
		var c *string
		if cronExpr != "" {
			c = &cronExpr
		}
		return tx.QueryRow(ctx, `INSERT INTO scheduled_tasks (user_id, title, instruction, schedule_kind, run_at, cron, timezone, channel, next_run_at, created_from_message, model_connection_id, model)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING id`, uid, in.Title, in.Instruction, kind, runAt, c, tz, ch, next, fromMessage, mc, mid).Scan(&id)
	})
	if err != nil {
		return nil, err
	}
	t, err := s.Get(ctx, uid, id)
	if err == nil {
		s.publish(ctx, events.TaskCreated, uid, t)
	}
	return t, err
}

// Update changes the fields of a task (FTR.NAB.TSK-0001 R2, R4): the checks
// are those of Create, the next run is recomputed when the schedule changes,
// and a prepared memory task, a finished one and a cancelled one are refused.
func (s *Service) Update(ctx context.Context, uid, id uuid.UUID, in UpdateInput) (*Task, error) {
	t, err := s.Get(ctx, uid, id)
	if err != nil {
		return nil, err
	}
	if t.Kind != KindAgent {
		return nil, apperr.Conflict("memory_task_locked", "this is a prepared memory task: it is configured in the Memory section")
	}
	if t.Status != "active" && t.Status != "paused" {
		return nil, apperr.Conflict("task_not_active", "the task is not active")
	}
	title, instruction := t.Title, t.Instruction
	if in.Title != nil {
		title = strings.TrimSpace(*in.Title)
		if title == "" {
			return nil, apperr.Unprocessable("invalid_title", "the title is required").With("field", "title")
		}
		if utf8.RuneCountInString(title) > 200 {
			return nil, apperr.Unprocessable("invalid_title", "the title is 1–200 characters").With("field", "title")
		}
	}
	if in.Instruction != nil {
		instruction = strings.TrimSpace(*in.Instruction)
		if instruction == "" {
			return nil, apperr.Unprocessable("invalid_instruction", "the instruction is required").With("field", "instruction")
		}
	}
	ch := t.Channel
	if in.Channel != nil {
		if ch, err = s.channel(ctx, uid, *in.Channel, t.Channel, true); err != nil {
			return nil, apperr.Unprocessable("invalid_channel", err.Error()).With("field", "channel")
		}
	}
	// the time zone of the task stays as it is unless the schedule changes:
	// the new schedule is then read in the time zone of the profile (R38)
	tz := t.Schedule.Timezone
	kind, cronExpr, runAt, next := t.Schedule.Kind, t.Schedule.Cron, t.Schedule.At, t.NextRunAt
	if in.Schedule != nil {
		newTZ, loc, err := s.location(ctx, uid)
		if err != nil {
			return nil, err
		}
		schedKind, schedCron, schedAt, schedNext, err := s.schedule(*in.Schedule, loc, s.clock())
		if err != nil {
			return nil, apperr.Unprocessable("invalid_schedule", err.Error()).With("field", "schedule")
		}
		// the same schedule is not a change: the next run stays where it is
		if schedKind == t.Schedule.Kind && schedCron == t.Schedule.Cron && sameTime(schedAt, t.Schedule.At) {
			tz = t.Schedule.Timezone
		} else {
			tz, kind, cronExpr, runAt, next = newTZ, schedKind, schedCron, schedAt, &schedNext
		}
	}
	mconn, mmodel := t.modelConn, t.modelID
	if len(in.Model) > 0 {
		if strings.TrimSpace(string(in.Model)) == "null" {
			mconn, mmodel = nil, nil
		} else {
			var m ModelRef
			if err := json.Unmarshal(in.Model, &m); err != nil {
				return nil, apperr.Unprocessable("invalid_model", "the model is not an object").With("field", "model")
			}
			if err := s.checkModel(ctx, uid, m); err != nil {
				return nil, err
			}
			mconn, mmodel = &m.ConnectionID, &m.Model
		}
	}
	if t.Status == "paused" {
		next = nil // the run comes back on resume
	}
	if title == t.Title && instruction == t.Instruction && ch == t.Channel && tz == t.Schedule.Timezone &&
		kind == t.Schedule.Kind && cronExpr == t.Schedule.Cron && sameTime(runAt, t.Schedule.At) &&
		sameTime(next, t.NextRunAt) && sameModel(mconn, mmodel, t.modelConn, t.modelID) {
		return t, nil // nothing changed: no write and no event
	}
	var cron *string
	if cronExpr != "" {
		cron = &cronExpr
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE scheduled_tasks SET title = $3, instruction = $4, schedule_kind = $5, run_at = $6,
		cron = $7, timezone = $8, channel = $9, next_run_at = $10, model_connection_id = $11, model = $12
		WHERE id = $1 AND user_id = $2`, id, uid, title, instruction, kind, runAt, cron, tz, ch, next, mconn, mmodel); err != nil {
		return nil, err
	}
	t, err = s.Get(ctx, uid, id)
	if err == nil {
		s.publish(ctx, events.TaskUpdated, uid, t)
	}
	return t, err
}

// Cancel cancels a task (R36, TSK-05).
func (s *Service) Cancel(ctx context.Context, uid, id uuid.UUID) (*Task, error) {
	tag, err := s.Pool.Exec(ctx, `UPDATE scheduled_tasks SET status = 'cancelled', cancelled_at = now(), next_run_at = NULL
		WHERE id = $1 AND user_id = $2 AND status IN ('active','paused')`, id, uid)
	if err != nil {
		return nil, err
	}
	t, err := s.Get(ctx, uid, id)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 && t.Status != "cancelled" {
		return nil, apperr.Conflict("task_not_active", "the task is not active")
	}
	s.publish(ctx, events.TaskUpdated, uid, t)
	return t, nil
}

// Resume resumes a paused task: the failure counter is reset and the next
// run is computed from now (tech §3.2a).
func (s *Service) Resume(ctx context.Context, uid, id uuid.UUID) (*Task, error) {
	t, err := s.Get(ctx, uid, id)
	if err != nil {
		return nil, err
	}
	if t.Status != "paused" {
		return nil, apperr.Conflict("task_not_paused", "only a paused task can be resumed")
	}
	now := s.clock()
	next := Next(t.Schedule.Kind, t.Schedule.Cron, t.Schedule.Timezone, now)
	if t.Schedule.Kind == "once" {
		next = now
		if t.Schedule.At != nil && t.Schedule.At.After(now) {
			next = *t.Schedule.At
		}
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE scheduled_tasks SET status = 'active', failures = 0, pause_reason = NULL, pause_kind = NULL, next_run_at = $3
		WHERE id = $1 AND user_id = $2`, id, uid, next); err != nil {
		return nil, err
	}
	t, err = s.Get(ctx, uid, id)
	if err == nil {
		s.publish(ctx, events.TaskUpdated, uid, t)
	}
	return t, err
}

// ─── scheduler (tech §9a) ───────────────────────────────────────────

// Due plans the runs that are due: each occurrence becomes exactly one run
// even with several workers (FOR UPDATE SKIP LOCKED, unique (task, time):
// TSK-11). A run missed by more than the catch-up window is skipped; of
// several missed occurrences only the latest within the window runs (TSK-12).
func (s *Service) Due(ctx context.Context) (int, error) {
	now := s.clock()
	var msgs []RunMessage
	err := postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT t.id, t.user_id, t.schedule_kind, COALESCE(t.cron,''), t.timezone, t.next_run_at, u.status
			FROM scheduled_tasks t JOIN users u ON u.id = t.user_id
			WHERE t.status = 'active' AND t.next_run_at <= $1 ORDER BY t.next_run_at
			FOR UPDATE OF t SKIP LOCKED LIMIT 50`, now)
		if err != nil {
			return err
		}
		type due struct {
			id, uid                   uuid.UUID
			kind, cron, tz, userState string
			at                        time.Time
		}
		var list []due
		for rows.Next() {
			var d due
			if err := rows.Scan(&d.id, &d.uid, &d.kind, &d.cron, &d.tz, &d.at, &d.userState); err != nil {
				rows.Close()
				return err
			}
			list = append(list, d)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, d := range list {
			occurrence := d.at
			if d.kind == "cron" {
				if last := LatestBefore(d.cron, d.tz, d.at, now); !last.IsZero() {
					occurrence = last
				}
			}
			next := Next(d.kind, d.cron, d.tz, now)
			run := now.Sub(occurrence) <= s.Catchup && d.userState != "blocked" // TSK-10: blocked users' tasks do not run
			switch {
			case d.kind == "once" && (run || d.userState != "blocked"):
				if _, err := tx.Exec(ctx, `UPDATE scheduled_tasks SET next_run_at = NULL, status = 'done' WHERE id = $1`, d.id); err != nil {
					return err
				}
			case d.kind == "once":
				// a blocked user's one-off task waits: shifted by a tick
				if _, err := tx.Exec(ctx, `UPDATE scheduled_tasks SET next_run_at = $2 WHERE id = $1`, d.id, now.Add(time.Hour)); err != nil {
					return err
				}
			default:
				if _, err := tx.Exec(ctx, `UPDATE scheduled_tasks SET next_run_at = $2 WHERE id = $1`, d.id, nullTime(next)); err != nil {
					return err
				}
			}
			if !run {
				slog.InfoContext(ctx, "task occurrence skipped", "task", d.id, "occurrence", occurrence, "user_status", d.userState)
				continue
			}
			var runID uuid.UUID
			err := tx.QueryRow(ctx, `INSERT INTO task_runs (task_id, scheduled_for, status) VALUES ($1,$2,'running')
				ON CONFLICT (task_id, scheduled_for) DO NOTHING RETURNING id`, d.id, occurrence).Scan(&runID)
			if postgres.IsNoRows(err) {
				continue
			}
			if err != nil {
				return err
			}
			msgs = append(msgs, RunMessage{RunID: runID, TaskID: d.id, UserID: d.uid})
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, m := range msgs {
		b, _ := json.Marshal(m)
		if err := s.Bus.Publish(ctx, kafka.TopicTaskRun, m.UserID.String(), b); err != nil {
			slog.ErrorContext(ctx, "publish task run", "run", m.RunID, "err", err)
			_ = s.Finish(ctx, m.RunID, false, "", "unavailable", "the run could not be queued: "+err.Error(), nil)
		}
	}
	return len(msgs), nil
}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// RunNow starts a run of a task immediately (FTR.NAB.CMN-0001 R36): the
// schedule, the status and the failure counter stay as they are; it is allowed
// for active and paused agent tasks and refused for prepared memory tasks.
func (s *Service) RunNow(ctx context.Context, uid, id uuid.UUID) (*Run, error) {
	t, err := s.Get(ctx, uid, id)
	if err != nil {
		return nil, err
	}
	if t.Kind != KindAgent {
		return nil, apperr.Conflict("memory_task_locked", "this is a prepared memory task: it is configured in the Memory section")
	}
	if t.Status != "active" && t.Status != "paused" {
		return nil, apperr.Conflict("task_not_active", "the task is not active")
	}
	var runID uuid.UUID
	err = postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM scheduled_tasks WHERE id = $1 AND user_id = $2 FOR UPDATE`, id, uid); err != nil {
			return err
		}
		var running int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM task_runs WHERE task_id = $1 AND status = 'running'`, id).Scan(&running); err != nil {
			return err
		}
		if running > 0 {
			return apperr.Conflict("task_run_in_progress", "a run of the task is already in progress")
		}
		return tx.QueryRow(ctx, `INSERT INTO task_runs (task_id, scheduled_for, status, manual) VALUES ($1, NULL, 'running', true) RETURNING id`, id).Scan(&runID)
	})
	if err != nil {
		return nil, err
	}
	msg := RunMessage{RunID: runID, TaskID: id, UserID: uid}
	b, _ := json.Marshal(msg)
	if err := s.Bus.Publish(ctx, kafka.TopicTaskRun, uid.String(), b); err != nil {
		slog.ErrorContext(ctx, "publish task run", "run", runID, "err", err)
		_ = s.Finish(ctx, runID, false, "", "unavailable", "the run could not be queued: "+err.Error(), nil)
		return nil, err
	}
	return scanRun(s.Pool.QueryRow(ctx, `SELECT `+runCols+` FROM task_runs WHERE id = $1`, runID))
}

// RunResult returns what task_result recorded for a run (FTR.NAB.CMN-0001 R37).
func (s *Service) RunResult(ctx context.Context, runID uuid.UUID) (reported, notify bool, text string, err error) {
	var result *string
	err = s.Pool.QueryRow(ctx, `SELECT result IS NOT NULL, notify, result FROM task_runs WHERE id = $1`, runID).Scan(&reported, &notify, &result)
	if postgres.IsNoRows(err) {
		return false, true, "", nil
	}
	if result != nil {
		text = *result
	}
	return reported, notify, text, err
}

// SetRunResult records the result of task_result for a running run of the user.
func (s *Service) SetRunResult(ctx context.Context, uid, runID uuid.UUID, notify bool, text string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE task_runs r SET notify = $3, result = $4
		FROM scheduled_tasks t WHERE r.id = $1 AND t.id = r.task_id AND t.user_id = $2 AND r.status = 'running' AND r.result IS NULL`,
		runID, uid, notify, text)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return apperr.Conflict("task_result_exists", "the run already has a result or is not running")
	}
	return nil
}

// Run runs the scheduler until ctx ends.
func (s *Service) Run(ctx context.Context) {
	t := time.NewTicker(s.Tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n, err := s.Due(ctx); err != nil && ctx.Err() == nil {
				slog.Error("task scheduler", "err", err)
			} else if n > 0 {
				slog.Info("task runs planned", "count", n)
			}
		}
	}
}

// RunInfo is what the turn engine needs to perform a run.
type RunInfo struct {
	RunID, TaskID, UserID uuid.UUID
	Title, Instruction    string
	Channel, Status       string
	// Kind and Settings choose who performs the run (FTR.NAB.CMN-0003 arch §1).
	Kind     string
	Settings json.RawMessage
	// ModelConn and Model are the model of the task (FTR.NAB.TSK-0001 R1):
	// nil means the model of the agent at the moment of the run.
	ModelConn *uuid.UUID
	Model     *string
}

// LoadRun loads a run that is still running.
func (s *Service) LoadRun(ctx context.Context, runID uuid.UUID) (*RunInfo, error) {
	var ri RunInfo
	err := s.Pool.QueryRow(ctx, `SELECT r.id, t.id, t.user_id, t.title, t.instruction, t.channel, r.status, t.kind, t.settings,
		t.model_connection_id, t.model
		FROM task_runs r JOIN scheduled_tasks t ON t.id = r.task_id WHERE r.id = $1`, runID).
		Scan(&ri.RunID, &ri.TaskID, &ri.UserID, &ri.Title, &ri.Instruction, &ri.Channel, &ri.Status, &ri.Kind, &ri.Settings, &ri.ModelConn, &ri.Model)
	if postgres.IsNoRows(err) {
		return nil, nil
	}
	return &ri, err
}

// SetRunModel records the model a run was executed on and the note of a
// fallback to the model of the agent (FTR.NAB.TSK-0001 R1).
func (s *Service) SetRunModel(ctx context.Context, runID uuid.UUID, model, note string) {
	_, _ = s.Pool.Exec(ctx, `UPDATE task_runs SET model = NULLIF($2,''), model_note = NULLIF($3,'') WHERE id = $1`, runID, model, note)
}

// Cancelled reports whether the task was cancelled after the run was planned.
func (s *Service) Cancelled(ctx context.Context, taskID uuid.UUID) bool {
	var st string
	_ = s.Pool.QueryRow(ctx, `SELECT status FROM scheduled_tasks WHERE id = $1`, taskID).Scan(&st)
	return st == "cancelled"
}

// Finish records the outcome of a run: success resets the failure counter;
// MaxFailures failures in a row pause the task (R38, TSK-08). It returns the
// pause reason when the task was paused just now.
func (s *Service) Finish(ctx context.Context, runID uuid.UUID, ok bool, summary, errClass, errText string, messageID *uuid.UUID) error {
	status := "succeeded"
	if !ok {
		status = "failed"
	}
	var taskID, uid uuid.UUID
	var failures int
	var paused, manual bool
	err := postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `UPDATE task_runs SET status = $2, summary = NULLIF($3,''), error_class = NULLIF($4,''), error_text = NULLIF($5,''),
			notify = CASE WHEN $2 = 'succeeded' THEN notify ELSE true END,
			message_id = $6, finished_at = now() WHERE id = $1 AND status = 'running' RETURNING task_id, manual`,
			runID, status, clip(summary, 300), errClass, clip(errText, 500), messageID).Scan(&taskID, &manual); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT user_id FROM scheduled_tasks WHERE id = $1`, taskID).Scan(&uid); err != nil {
			return err
		}
		if manual {
			return nil // a manual run never changes the failure counter or pauses the task
		}
		if ok {
			return tx.QueryRow(ctx, `UPDATE scheduled_tasks SET failures = 0 WHERE id = $1 RETURNING failures`, taskID).Scan(&failures)
		}
		if err := tx.QueryRow(ctx, `UPDATE scheduled_tasks SET failures = failures + 1 WHERE id = $1 RETURNING failures`, taskID).Scan(&failures); err != nil {
			return err
		}
		if failures >= s.MaxFailures {
			tag, err := tx.Exec(ctx, `UPDATE scheduled_tasks SET status = 'paused', pause_reason = $2, next_run_at = NULL WHERE id = $1 AND status = 'active'`,
				taskID, clip(errText, 500))
			paused = err == nil && tag.RowsAffected() > 0
			return err
		}
		return nil
	})
	if postgres.IsNoRows(err) {
		return nil // already finished
	}
	if err != nil {
		return err
	}
	metrics.TaskRuns.WithLabelValues(status).Inc()
	s.publish(ctx, events.TaskRunFinished, uid, map[string]any{"taskId": taskID, "runId": runID, "status": status, "paused": paused})
	return nil
}

// Skip closes a run that never started — there was no capacity for the agent
// (FTR.NAB.CMN-0004 R13): the run is failed with its reason, but the failure
// counter and the schedule of the task stay as they are.
func (s *Service) Skip(ctx context.Context, runID uuid.UUID, errClass, errText string) error {
	var taskID, uid uuid.UUID
	err := s.Pool.QueryRow(ctx, `WITH r AS (UPDATE task_runs SET status = 'failed', error_class = $2, error_text = $3, finished_at = now()
			WHERE id = $1 AND status = 'running' RETURNING task_id)
		SELECT t.id, t.user_id FROM scheduled_tasks t JOIN r ON r.task_id = t.id`, runID, errClass, clip(errText, 500)).Scan(&taskID, &uid)
	if postgres.IsNoRows(err) {
		return nil // already finished
	}
	if err != nil {
		return err
	}
	metrics.TaskRuns.WithLabelValues("failed").Inc()
	s.publish(ctx, events.TaskRunFinished, uid, map[string]any{"taskId": taskID, "runId": runID, "status": "failed", "paused": false})
	return nil
}

// NoteDelivery marks a run whose channel was not available: the result went
// to the web and the run stays successful (R5).
func (s *Service) NoteDelivery(ctx context.Context, runID uuid.UUID, note string) {
	_, _ = s.Pool.Exec(ctx, `UPDATE task_runs SET delivery_note = $2 WHERE id = $1`, runID, note)
}

// PausedNow reports whether the task got paused by its latest failure, with the reason.
func (s *Service) PausedNow(ctx context.Context, taskID uuid.UUID) (bool, string) {
	var st string
	var reason *string
	var failures int
	_ = s.Pool.QueryRow(ctx, `SELECT status, pause_reason, failures FROM scheduled_tasks WHERE id = $1`, taskID).Scan(&st, &reason, &failures)
	if st == "paused" && failures >= s.MaxFailures && reason != nil {
		return true, *reason
	}
	return false, ""
}

func clip(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// ─── HTTP and tools ─────────────────────────────────────────────────

// Routes mounts /tasks (tech §3.2a).
func (s *Service) Routes(r chi.Router) {
	r.Get("/tasks", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		page, err := httpx.ParsePage(r)
		if err != nil {
			return err
		}
		l, err := s.List(r.Context(), p.UserID, r.URL.Query().Get("status"), page)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, l)
		return nil
	}))
	r.Get("/tasks/{id}/runs", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		id, err := httpx.ParamUUID(r, "id")
		if err != nil {
			return err
		}
		page, err := httpx.ParsePage(r)
		if err != nil {
			return err
		}
		l, err := s.Runs(r.Context(), p.UserID, id, page)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, l)
		return nil
	}))
	r.Get("/tasks/{id}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		id, err := httpx.ParamUUID(r, "id")
		if err != nil {
			return err
		}
		t, err := s.Get(r.Context(), p.UserID, id)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, t)
		return nil
	}))
	r.Patch("/tasks/{id}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		id, err := httpx.ParamUUID(r, "id")
		if err != nil {
			return err
		}
		var in UpdateInput
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		t, err := s.Update(r.Context(), p.UserID, id, in)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, t)
		return nil
	}))
	action := func(fn func(context.Context, uuid.UUID, uuid.UUID) (*Task, error)) http.HandlerFunc {
		return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
			p, err := httpx.MustPrincipal(r)
			if err != nil {
				return err
			}
			id, err := httpx.ParamUUID(r, "id")
			if err != nil {
				return err
			}
			t, err := fn(r.Context(), p.UserID, id)
			if err != nil {
				return err
			}
			httpx.JSON(w, 200, t)
			return nil
		})
	}
	r.Post("/tasks/{id}/cancel", action(s.Cancel))
	r.Post("/tasks/{id}/pause", action(s.Pause))
	r.Post("/tasks/{id}/resume", action(s.Resume))
	r.Post("/tasks/{id}/run", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		id, err := httpx.ParamUUID(r, "id")
		if err != nil {
			return err
		}
		run, err := s.RunNow(r.Context(), p.UserID, id)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusAccepted, run)
		return nil
	}))
}

func describe(t *Task) string {
	next := "—"
	if t.NextRunAt != nil {
		loc, _ := time.LoadLocation(t.Schedule.Timezone)
		if loc == nil {
			loc = time.UTC
		}
		next = t.NextRunAt.In(loc).Format("2006-01-02 15:04") + " " + t.Schedule.Timezone
	}
	kind := ""
	if t.Kind != KindAgent {
		kind = " (prepared memory task, managed in the Memory section)"
	}
	model := ""
	if t.Model != nil {
		model = "; model: " + t.Model.Name
		if !t.Model.Available {
			model += " (unavailable: runs use the model of the agent)"
		}
	}
	return fmt.Sprintf("Task %s %q%s: %s; schedule: %s; next run: %s; channel: %s%s", t.ID, t.Title, kind, t.Status, t.Schedule.Human, next, t.Channel, model)
}

// memoryLocked is the refusal of a prepared memory task: the task tools never
// read or change one (FTR.NAB.CMN-0003 tech §2, FTR.NAB.TSK-0001 R2, R4).
func memoryLocked() *mcp.ToolError {
	return &mcp.ToolError{Msg: "This is a prepared memory task: it is switched on and configured in the Memory section, not here. Tell the user to open Memory → Memory tasks."}
}

// describeFull is what task_get returns: the brief line, the last run and the
// instruction in full.
func describeFull(t *Task) string {
	var b strings.Builder
	b.WriteString(describe(t))
	if t.LastRun != nil {
		out := "(no summary)"
		if t.LastRun.Error != nil && *t.LastRun.Error != "" {
			out = "error: " + *t.LastRun.Error
		} else if t.LastRun.Summary != nil && *t.LastRun.Summary != "" {
			out = *t.LastRun.Summary
		}
		fmt.Fprintf(&b, "\nLast run: %s %s: %s", t.LastRun.At.UTC().Format("2006-01-02 15:04"), t.LastRun.Status, out)
	}
	b.WriteString("\nInstruction:\n")
	b.WriteString(t.Instruction)
	return b.String()
}

// Tools are task_create, task_list, task_get, task_update, task_pause,
// task_resume, task_cancel, task_run and task_result of the built-in MCP.
func (s *Service) Tools() []mcp.Tool {
	return []mcp.Tool{
		{Name: "task_create", Description: "Create a scheduled task: a one-off reminder or a regular job the platform runs with your memory and connections, even when the chat is closed. " +
			"Times are in the user's time zone. Ask the user for a missing time or channel before calling. After creating, confirm the schedule, the first run, the channel and the model.",
			InputSchema: mcp.Schema(map[string]any{
				"title":       map[string]any{"type": "string", "description": "Short title"},
				"instruction": map[string]any{"type": "string", "description": "What to do on each run, as an instruction to yourself"},
				"schedule": map[string]any{"type": "object", "description": `Either {"once": "2026-10-09T11:30"} (local time) or {"cron": "0 10 * * 1"} (5 fields; at least 15 minutes between runs)`,
					"properties": map[string]any{"once": map[string]any{"type": "string"}, "cron": map[string]any{"type": "string"}}},
				"channel": map[string]any{"type": "string", "enum": []string{"web", "telegram", "vkteams", "email"}, "description": "Where to deliver the result; default — the channel of the current message. Use email only when the user explicitly asked to send results by mail; a task created from a letter delivers to web by default — tell the user so"},
				"model": map[string]any{"type": "object", "description": `Optional model of the runs: {"connectionId": "…", "model": "…"}. The list of models the user may choose is the one of the agent menu; without it the task follows the model of the agent at the moment of a run`,
					"properties": map[string]any{"connectionId": map[string]any{"type": "string"}, "model": map[string]any{"type": "string"}}},
			}, "title", "instruction", "schedule"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in CreateInput
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments: " + err.Error()}
				}
				if g.TaskID != uuid.Nil {
					return "", &mcp.ToolError{Msg: "tasks cannot be created from a task run"}
				}
				t, err := s.Create(ctx, g.UserID, in, g.Channel, nil)
				if err != nil {
					return "", &mcp.ToolError{Msg: "The task was not created: " + err.Error()}
				}
				return "Created. " + describe(t), nil
			}},
		{Name: "task_list", Description: "List the user's scheduled tasks.", ReadOnly: true,
			InputSchema: mcp.Schema(map[string]any{"status": map[string]any{"type": "string", "enum": []string{"active", "done", "cancelled", "all"}}}),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					Status string `json:"status"`
				}
				_ = json.Unmarshal(args, &in)
				l, err := s.List(ctx, g.UserID, in.Status, httpx.Page{Limit: 50})
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				if len(l.Items) == 0 {
					return "No tasks.", nil
				}
				var b strings.Builder
				for i := range l.Items {
					b.WriteString("- " + describe(&l.Items[i]) + "\n")
				}
				return b.String(), nil
			}},
		{Name: "task_get", Description: "Read one scheduled task in full: the whole instruction, the schedule, the next run, the channel, the model and the last run. " +
			"Use it when the user asks what a task does or why it did not run.", ReadOnly: true,
			InputSchema: mcp.Schema(map[string]any{"id": map[string]any{"type": "string"}}, "id"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					ID string `json:"id"`
				}
				_ = json.Unmarshal(args, &in)
				id, err := uuid.Parse(in.ID)
				if err != nil {
					return "", &mcp.ToolError{Msg: "invalid id"}
				}
				t, err := s.Get(ctx, g.UserID, id)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				if t.Kind != KindAgent {
					return "", memoryLocked()
				}
				return describeFull(t), nil
			}},
		{Name: "task_update", Description: "Change a scheduled task in place: the title, the instruction, the schedule, the channel or the model. " +
			"The checks are those of creation; the next run is recomputed when the schedule changes. Confirm the changed parameters in your answer.",
			InputSchema: mcp.Schema(map[string]any{
				"id":          map[string]any{"type": "string"},
				"title":       map[string]any{"type": "string", "description": "Short title"},
				"instruction": map[string]any{"type": "string", "description": "What to do on each run, as an instruction to yourself"},
				"schedule": map[string]any{"type": "object", "description": `Either {"once": "2026-10-09T11:30"} (local time) or {"cron": "0 10 * * 1"} (5 fields; at least 15 minutes between runs)`,
					"properties": map[string]any{"once": map[string]any{"type": "string"}, "cron": map[string]any{"type": "string"}}},
				"channel": map[string]any{"type": "string", "enum": []string{"web", "telegram", "vkteams", "email"}, "description": "Where to deliver the result"},
				"model": map[string]any{"type": "object", "description": `{"connectionId": "…", "model": "…"} — the model of the runs; null returns to the model of the agent`,
					"properties": map[string]any{"connectionId": map[string]any{"type": "string"}, "model": map[string]any{"type": "string"}}},
			}, "id"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					ID string `json:"id"`
					UpdateInput
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments: " + err.Error()}
				}
				if g.TaskID != uuid.Nil {
					return "", &mcp.ToolError{Msg: "a task cannot be changed from its own run"}
				}
				id, err := uuid.Parse(in.ID)
				if err != nil {
					return "", &mcp.ToolError{Msg: "invalid id"}
				}
				t, err := s.Update(ctx, g.UserID, id, in.UpdateInput)
				if err != nil {
					return "", &mcp.ToolError{Msg: "The task was not changed: " + err.Error()}
				}
				return "Changed. " + describe(t), nil
			}},
		{Name: "task_pause", Description: "Pause a scheduled task by id: the run in progress finishes and its result is delivered, new runs stop until the task is resumed.",
			InputSchema: mcp.Schema(map[string]any{"id": map[string]any{"type": "string"}}, "id"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				return s.taskPause(ctx, g, args, s.Pause)
			}},
		{Name: "task_resume", Description: "Resume a paused scheduled task by id: the failure counter is reset and the next run is computed from now. " +
			"For a task paused after failures, explain the reason to the user and ask before resuming.",
			InputSchema: mcp.Schema(map[string]any{"id": map[string]any{"type": "string"}}, "id"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				return s.taskPause(ctx, g, args, s.Resume)
			}},
		{Name: "task_run", Description: "Run a scheduled task right now as a test without changing its schedule, status or failure counter. " +
			"The result goes to the task channel and to the run history. Refused for prepared memory tasks and for a task that is done or cancelled; refused from a run of a task.",
			InputSchema: mcp.Schema(map[string]any{"id": map[string]any{"type": "string"}}, "id"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					ID string `json:"id"`
				}
				_ = json.Unmarshal(args, &in)
				id, err := uuid.Parse(in.ID)
				if err != nil {
					return "", &mcp.ToolError{Msg: "invalid id"}
				}
				if g.TaskID != uuid.Nil {
					return "", &mcp.ToolError{Msg: "a task cannot be started from its own run"}
				}
				if _, err := s.RunNow(ctx, g.UserID, id); err != nil {
					if apperr.CodeOf(err) == "memory_task_locked" {
						return "", memoryLocked()
					}
					return "", &mcp.ToolError{Msg: "The task was not started: " + err.Error()}
				}
				t, err := s.Get(ctx, g.UserID, id)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				return "Started. " + describe(t), nil
			}},
		{Name: "task_result",
			Description: "Record the final result of the current scheduled task run. You must call this tool exactly once before finishing the run. " +
				"Use notify=true and put the message for the user in text when this run should notify the user; use notify=false and put a short internal report in text when this run should not notify the user (for example, the instruction says to notify only when a condition is met and it was not met). " +
				"Without this call the run cannot finish.",
			Available: func(_ context.Context, g mcp.Grant) bool { return g.TaskID != uuid.Nil && g.RunID != uuid.Nil },
			InputSchema: mcp.Schema(map[string]any{
				"notify": map[string]any{"type": "boolean", "description": "true — deliver text to the user in the main conversation and the task channel; false — keep it only in the run history and send no message"},
				"text":   map[string]any{"type": "string", "description": "The message for the user when notify=true, or a short internal report when notify=false"},
			}, "notify", "text"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					Notify *bool  `json:"notify"`
					Text   string `json:"text"`
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments: " + err.Error()}
				}
				if in.Notify == nil {
					return "", &mcp.ToolError{Msg: "notify is required: true to notify the user or false not to notify"}
				}
				text := strings.TrimSpace(in.Text)
				if text == "" {
					return "", &mcp.ToolError{Msg: "text is required: the message for the user or the internal report"}
				}
				if g.TaskID == uuid.Nil || g.RunID == uuid.Nil {
					return "", &mcp.ToolError{Msg: "task_result is available only during a run of a scheduled task"}
				}
				if err := s.SetRunResult(ctx, g.UserID, g.RunID, *in.Notify, text); err != nil {
					return "", &mcp.ToolError{Msg: "The result was not recorded: " + err.Error()}
				}
				if *in.Notify {
					return "Result recorded: it will be delivered to the user in the main conversation and the task channel.", nil
				}
				return "Result recorded without notifying the user: it stays in the run history.", nil
			}},
		{Name: "task_cancel", Description: "Cancel a scheduled task by id.",
			InputSchema: mcp.Schema(map[string]any{"id": map[string]any{"type": "string"}}, "id"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					ID string `json:"id"`
				}
				_ = json.Unmarshal(args, &in)
				id, err := uuid.Parse(in.ID)
				if err != nil {
					return "", &mcp.ToolError{Msg: "invalid id"}
				}
				if cur, err := s.Get(ctx, g.UserID, id); err == nil && cur.Kind != KindAgent {
					return "", memoryLocked()
				}
				t, err := s.Cancel(ctx, g.UserID, id)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				return "Cancelled. " + describe(t), nil
			}},
	}
}

// taskPause runs task_pause and task_resume: both refuse a prepared memory task
// and a call from the task's own run (FTR.NAB.TSK-0001 R4).
func (s *Service) taskPause(ctx context.Context, g mcp.Grant, args json.RawMessage, fn func(context.Context, uuid.UUID, uuid.UUID) (*Task, error)) (string, error) {
	var in struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(args, &in)
	id, err := uuid.Parse(in.ID)
	if err != nil {
		return "", &mcp.ToolError{Msg: "invalid id"}
	}
	if g.TaskID != uuid.Nil {
		return "", &mcp.ToolError{Msg: "a task cannot be paused or resumed from its own run"}
	}
	if cur, err := s.Get(ctx, g.UserID, id); err == nil && cur.Kind != KindAgent {
		return "", memoryLocked()
	}
	t, err := fn(ctx, g.UserID, id)
	if err != nil {
		return "", &mcp.ToolError{Msg: err.Error()}
	}
	return "Done. " + describe(t), nil
}
