package plugins

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/robfig/cron/v3"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

// Job is a scheduled job of a plugin.
type Job struct {
	ID        uuid.UUID       `json:"id"`
	PluginID  string          `json:"pluginId"`
	Kind      string          `json:"kind"`
	UserID    *uuid.UUID      `json:"userId,omitempty"`
	Schedule  *string         `json:"schedule,omitempty"`
	Timezone  *string         `json:"timezone,omitempty"`
	OnceAt    *time.Time      `json:"onceAt,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	State     string          `json:"state"`
	PauseKind *string         `json:"pauseKind,omitempty"`
	NextRunAt *time.Time      `json:"nextRunAt,omitempty"`
	CreatedAt time.Time       `json:"createdAt"`
	UpdatedAt time.Time       `json:"updatedAt"`
}

// JobRun is one attempt of a job.
type JobRun struct {
	ID         uuid.UUID  `json:"id"`
	JobID      uuid.UUID  `json:"jobId"`
	RunID      uuid.UUID  `json:"runId"`
	Attempt    int        `json:"attempt"`
	State      string     `json:"state"`
	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt *time.Time `json:"finishedAt,omitempty"`
	Error      *string    `json:"error,omitempty"`
}

func jobKind(p *Plugin, kind string) (JobKind, bool) {
	for _, k := range p.Manifest.JobKinds {
		if k.Kind == kind {
			if k.TimeoutSec <= 0 {
				k.TimeoutSec = 60
			}
			if k.MaxAttempts <= 0 {
				k.MaxAttempts = 1
			}
			return k, true
		}
	}
	return JobKind{}, false
}

func cronParser() cron.Parser {
	return cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
}

// nextRunIn evaluates a cron schedule in an IANA time zone (UTC when empty).
func nextRunIn(schedule string, from time.Time, tz string) (time.Time, error) {
	loc := time.UTC
	if tz != "" {
		l, err := time.LoadLocation(tz)
		if err != nil {
			return time.Time{}, err
		}
		loc = l
	}
	parser := cronParser()
	sched, err := parser.Parse(schedule)
	if err != nil {
		return time.Time{}, err
	}
	return sched.Next(from.In(loc)), nil
}

func (s *Service) jobRoutes(r chi.Router) {
	h := httpx.Handler
	r.Post("/jobs", h(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		p, err := s.Get(r.Context(), id)
		if err != nil {
			return err
		}
		var in struct {
			Kind     string          `json:"kind"`
			Schedule *string         `json:"schedule"`
			Timezone *string         `json:"timezone"`
			OnceAt   *time.Time      `json:"onceAt"`
			Payload  json.RawMessage `json:"payload"`
			UserID   *uuid.UUID      `json:"userId"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		jk, ok := jobKind(p, in.Kind)
		if !ok {
			return apperr.Unprocessable("plugin_job_unknown", "the plugin does not declare this job kind").With("kind", in.Kind)
		}
		_ = jk
		var next *time.Time
		tz := ""
		if in.Timezone != nil {
			tz = strings.TrimSpace(*in.Timezone)
		}
		if tz != "" {
			if _, err := time.LoadLocation(tz); err != nil {
				return apperr.Unprocessable("invalid_timezone", "unknown time zone").With("timezone", tz)
			}
		}
		if in.Schedule != nil && *in.Schedule != "" {
			t, err := nextRunIn(*in.Schedule, time.Now(), tz)
			if err != nil {
				return apperr.Unprocessable("invalid_schedule", "invalid cron schedule").With("schedule", *in.Schedule)
			}
			next = &t
		} else if in.OnceAt != nil {
			next = in.OnceAt
		} else {
			return apperr.Unprocessable("invalid_schedule", "schedule or onceAt is required")
		}
		if len(in.Payload) == 0 {
			in.Payload = json.RawMessage("{}")
		}
		var j Job
		nullableTZ := any(nil)
		if tz != "" {
			nullableTZ = tz
		}
		err = s.Pool.QueryRow(r.Context(), `INSERT INTO plugin_jobs (plugin_id, kind, user_id, schedule, timezone, once_at, payload, next_run_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id, plugin_id, kind, user_id, schedule, timezone, once_at, payload, state, pause_kind, next_run_at, created_at, updated_at`,
			id, in.Kind, in.UserID, in.Schedule, nullableTZ, in.OnceAt, string(in.Payload), next).Scan(&j.ID, &j.PluginID, &j.Kind, &j.UserID, &j.Schedule, &j.Timezone, &j.OnceAt, &j.Payload, &j.State, &j.PauseKind, &j.NextRunAt, &j.CreatedAt, &j.UpdatedAt)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusCreated, j)
		return nil
	}))
	r.Get("/jobs", h(func(w http.ResponseWriter, r *http.Request) error {
		pluginID := chi.URLParam(r, "id")
		if _, err := s.Get(r.Context(), pluginID); err != nil {
			return err
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT id, plugin_id, kind, user_id, schedule, timezone, once_at, payload, state, pause_kind, next_run_at, created_at, updated_at
			FROM plugin_jobs
			WHERE plugin_id=$1 AND ($2='' OR kind=$2) AND ($3='' OR state=$3)
			ORDER BY created_at, id`, pluginID, r.URL.Query().Get("kind"), r.URL.Query().Get("state"))
		if err != nil {
			return err
		}
		defer rows.Close()
		jobs := []Job{}
		for rows.Next() {
			var j Job
			if err := rows.Scan(&j.ID, &j.PluginID, &j.Kind, &j.UserID, &j.Schedule, &j.Timezone, &j.OnceAt, &j.Payload, &j.State, &j.PauseKind, &j.NextRunAt, &j.CreatedAt, &j.UpdatedAt); err != nil {
				return err
			}
			jobs = append(jobs, j)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"items": jobs})
		return nil
	}))
	r.Get("/jobs/{jobId}", h(func(w http.ResponseWriter, r *http.Request) error {
		jobID, err := uuid.Parse(chi.URLParam(r, "jobId"))
		if err != nil {
			return apperr.NotFound("plugin_job_unknown", "job not found")
		}
		var j Job
		err = s.Pool.QueryRow(r.Context(), `SELECT id, plugin_id, kind, user_id, schedule, timezone, once_at, payload, state, pause_kind, next_run_at, created_at, updated_at
			FROM plugin_jobs WHERE id=$1 AND plugin_id=$2`, jobID, chi.URLParam(r, "id")).Scan(
			&j.ID, &j.PluginID, &j.Kind, &j.UserID, &j.Schedule, &j.Timezone, &j.OnceAt, &j.Payload, &j.State, &j.PauseKind, &j.NextRunAt, &j.CreatedAt, &j.UpdatedAt)
		if postgres.IsNoRows(err) {
			return apperr.NotFound("plugin_job_unknown", "job not found")
		}
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, j)
		return nil
	}))
	r.Patch("/jobs/{jobId}", h(func(w http.ResponseWriter, r *http.Request) error {
		jobID, err := uuid.Parse(chi.URLParam(r, "jobId"))
		if err != nil {
			return apperr.NotFound("plugin_job_unknown", "job not found")
		}
		var in struct {
			Schedule *string          `json:"schedule"`
			Timezone *string          `json:"timezone"`
			OnceAt   *time.Time       `json:"onceAt"`
			Payload  *json.RawMessage `json:"payload"`
			State    *string          `json:"state"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		var tz string
		if in.Timezone != nil {
			tz = strings.TrimSpace(*in.Timezone)
			if tz != "" {
				if _, err := time.LoadLocation(tz); err != nil {
					return apperr.Unprocessable("invalid_timezone", "unknown time zone")
				}
			}
		}
		var next *time.Time
		if in.Schedule != nil && *in.Schedule != "" {
			t, err := nextRunIn(*in.Schedule, time.Now(), tz)
			if err != nil {
				return apperr.Unprocessable("invalid_schedule", "invalid cron schedule")
			}
			next = &t
		} else if in.OnceAt != nil {
			next = in.OnceAt
		}
		tag, err := s.Pool.Exec(r.Context(), `UPDATE plugin_jobs SET
			schedule = COALESCE($3, schedule), once_at = COALESCE($4, once_at),
			payload = COALESCE($5::jsonb, payload), state = COALESCE($6, state),
			timezone = COALESCE($8, timezone),
			next_run_at = CASE WHEN $7::timestamptz IS NOT NULL THEN $7::timestamptz ELSE next_run_at END,
			updated_at = now() WHERE id=$1 AND plugin_id=$2`,
			jobID, chi.URLParam(r, "id"), in.Schedule, in.OnceAt, payloadArg(in.Payload), in.State, next, in.Timezone)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return apperr.NotFound("plugin_job_unknown", "job not found")
		}
		httpx.JSON(w, 200, map[string]any{"ok": true})
		return nil
	}))
	r.Delete("/jobs/{jobId}", h(func(w http.ResponseWriter, r *http.Request) error {
		jobID, err := uuid.Parse(chi.URLParam(r, "jobId"))
		if err != nil {
			return apperr.NotFound("plugin_job_unknown", "job not found")
		}
		tag, err := s.Pool.Exec(r.Context(), `UPDATE plugin_jobs SET state='cancelled', next_run_at=NULL, updated_at=now() WHERE id=$1 AND plugin_id=$2`,
			jobID, chi.URLParam(r, "id"))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return apperr.NotFound("plugin_job_unknown", "job not found")
		}
		httpx.NoContent(w)
		return nil
	}))
}

func payloadArg(p *json.RawMessage) any {
	if p == nil || len(*p) == 0 {
		return nil
	}
	return string(*p)
}

// TickJobs runs due jobs once; the worker calls it periodically.
func (s *Service) TickJobs(ctx context.Context) {
	if !s.Enabled {
		return
	}
	rows, err := s.Pool.Query(ctx, `SELECT j.id, j.plugin_id, j.kind, j.user_id, j.payload, j.schedule, j.timezone, j.once_at, j.state, j.pause_kind, j.next_run_at, j.created_at, j.updated_at
		FROM plugin_jobs j JOIN plugins p ON p.id = j.plugin_id
		WHERE j.state = 'active' AND j.next_run_at IS NOT NULL AND j.next_run_at <= now() AND p.enabled
		ORDER BY j.next_run_at LIMIT 20`)
	if err != nil {
		slog.WarnContext(ctx, "plugin jobs query", "err", err)
		return
	}
	var jobs []Job
	for rows.Next() {
		var j Job
		if err := rows.Scan(&j.ID, &j.PluginID, &j.Kind, &j.UserID, &j.Payload, &j.Schedule, &j.Timezone, &j.OnceAt, &j.State, &j.PauseKind, &j.NextRunAt, &j.CreatedAt, &j.UpdatedAt); err != nil {
			rows.Close()
			return
		}
		jobs = append(jobs, j)
	}
	rows.Close()
	for _, j := range jobs {
		s.runJob(ctx, j)
	}
}

func (s *Service) runJob(ctx context.Context, j Job) {
	p, err := s.Get(ctx, j.PluginID)
	if err != nil || !p.Enabled {
		return
	}
	jk, ok := jobKind(p, j.Kind)
	if !ok {
		return
	}
	// A job of an archived user is paused, not executed (FTR.NAB.CMN-0001 R18).
	if j.UserID != nil {
		var status string
		if err := s.Pool.QueryRow(ctx, `SELECT status FROM users WHERE id=$1`, *j.UserID).Scan(&status); err == nil && status == "archived" {
			_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='paused', pause_kind='archived', updated_at=now() WHERE id=$1`, j.ID)
			return
		}
	}
	// Claim the job and create a run.
	var runID uuid.UUID
	timeout := time.Duration(jk.TimeoutSec) * time.Second
	// The attempt counts consecutive failed runs since the last successful one;
	// a recurring job starts the policy anew after every success.
	var attempt int
	_ = s.Pool.QueryRow(ctx, `SELECT count(*) + 1 FROM plugin_job_runs
		WHERE job_id=$1 AND state='error'
		  AND started_at > COALESCE((SELECT max(finished_at) FROM plugin_job_runs WHERE job_id=$1 AND state='ok'), '-infinity'::timestamptz)`,
		j.ID).Scan(&attempt)
	err = s.Pool.QueryRow(ctx, `INSERT INTO plugin_job_runs (job_id, attempt, lease_until) VALUES ($1, $2, now() + $3::interval) RETURNING run_id`,
		j.ID, attempt, timeout+30*time.Second).Scan(&runID)
	if err != nil {
		slog.WarnContext(ctx, "plugin job run create", "job", j.ID, "err", err)
		return
	}
	// Mark due time ahead to avoid parallel duplicate ticks.
	if j.Schedule != nil && *j.Schedule != "" {
		tz := ""
		if j.Timezone != nil {
			tz = *j.Timezone
		}
		if next, err := nextRunIn(*j.Schedule, time.Now(), tz); err == nil {
			_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET next_run_at=$2, updated_at=now() WHERE id=$1`, j.ID, next)
		}
	} else {
		_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='done', next_run_at=NULL, updated_at=now() WHERE id=$1`, j.ID)
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	body := map[string]any{"jobId": j.ID, "runId": runID, "kind": j.Kind, "payload": j.Payload,
		"userId": j.UserID, "leaseUntil": time.Now().Add(timeout)}
	_, callErr := s.callJSON(rctx, p, http.MethodPost, "/internal/v1/jobs/"+j.Kind, body, nil, timeout)
	okRun := callErr == nil
	errText := ""
	if callErr != nil {
		errText = callErr.Error()
	}
	_, _ = s.Pool.Exec(context.WithoutCancel(ctx), `UPDATE plugin_job_runs SET state=$2, finished_at=now(), error=$3 WHERE run_id=$1`,
		runID, map[bool]string{true: "ok", false: "error"}[okRun], nilIfEmpty(errText))
	if !okRun {
		state, next := failureSchedule(j, attempt, jk.MaxAttempts, time.Now())
		switch {
		case state == "error":
			_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='error', updated_at=now() WHERE id=$1`, j.ID)
		case next != nil:
			_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='active', next_run_at=$2, updated_at=now() WHERE id=$1`, j.ID, *next)
		default:
			_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='active', next_run_at=now() + interval '1 minute', updated_at=now() WHERE id=$1 AND state='active'`, j.ID)
		}
	}
	s.auditJob(ctx, p.ID, j.UserID, j.Kind, j.ID, runID, okRun, errText)
	if s.OnJobHook != nil {
		s.OnJobHook(ctx, p.ID, j.Kind, okRun)
	}
}

// failureSchedule decides the state and the next run of a failed job: a
// one-time job goes to error after maxAttempts, a recurring job stays active
// and is scheduled for its next occurrence (FTR.NAB.PLG-0001 R7).
func failureSchedule(j Job, attempt, maxAttempts int, now time.Time) (string, *time.Time) {
	if j.Schedule == nil || *j.Schedule == "" {
		if attempt < maxAttempts {
			return "active", nil
		}
		return "error", nil
	}
	if attempt < maxAttempts {
		return "active", nil
	}
	tz := ""
	if j.Timezone != nil {
		tz = *j.Timezone
	}
	if next, err := nextRunIn(*j.Schedule, now, tz); err == nil {
		return "active", &next
	}
	return "active", nil
}

func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// PauseUserJobs pauses and resumes jobs of a user on archive/restore.
func (s *Service) PauseUserJobs(ctx context.Context, uid uuid.UUID, archived bool) {
	if archived {
		_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='paused', pause_kind='archived', updated_at=now()
			WHERE user_id=$1 AND state='active'`, uid)
	} else {
		_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='active', pause_kind=NULL, next_run_at=COALESCE(next_run_at, now()), updated_at=now()
			WHERE user_id=$1 AND state='paused' AND pause_kind='archived'`, uid)
	}
}

// RunJobs runs the ticker of plugin jobs in the worker.
func (s *Service) RunJobs(ctx context.Context, every time.Duration) {
	if every <= 0 {
		every = 5 * time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.TickJobs(ctx)
			s.TickEvents(ctx)
		}
	}
}

var _ = pgx.ErrNoRows
