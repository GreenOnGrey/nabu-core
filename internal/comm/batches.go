package comm

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/GreenOnGrey/nabu-core/internal/collect"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

// Batch is what one run of the collector agent processes (arch §3.1): the
// threads that changed, by identifiers — never the text.
type Batch struct {
	ID        uuid.UUID
	UserID    uuid.UUID
	TaskRunID *uuid.UUID
	ItemID    uuid.UUID
	Source    string
	Backfill  bool
	Threads   []collect.Thread
	Status    string
	RunID     *uuid.UUID
	// ErrorClass is the class the proxy marked the running batch with (decision 54, 63): a run that must stop
	// reading the source keeps its batch open for the notes it still saves.
	ErrorClass *string
	// Subordinates are the emails chosen at the tick (FTR.NAB.MEM-0002 R3): the batch keeps the list it started with.
	Subordinates []string
}

// thread is the thread of the batch by its key and day (FTR.NAB.CMN-0003 R6).
// The day may be left out when the batch has one thread with that key: the
// collector gets the day from comm_batch and sometimes drops it, and a refusal
// for that costs a model step. Several days of one key need the day.
func (b *Batch) thread(key, dayKey string) *collect.Thread {
	for i := range b.Threads {
		if b.Threads[i].Key == key && b.Threads[i].DayKey == dayKey {
			return &b.Threads[i]
		}
	}
	if dayKey != "" || key == "" {
		return nil
	}
	var one *collect.Thread
	for i := range b.Threads {
		if b.Threads[i].Key != key {
			continue
		}
		if one != nil {
			return nil // several days of the same thread: the day is required
		}
		one = &b.Threads[i]
	}
	return one
}

// threadByKey is the thread of the batch by its key without the day: the latest day of
// a key is the one the run works on (FTR.NAB.CMN-0003 decision 66).
func (b *Batch) threadByKey(key string) *collect.Thread {
	var out *collect.Thread
	for i := range b.Threads {
		t := &b.Threads[i]
		// a discussion the answer named belongs to the day whose thread lists it
		if slices.Contains(t.Parts, key) {
			return t
		}
		if t.Key == key && (out == nil || t.DayKey > out.DayKey) {
			out = t
		}
	}
	return out
}

// threadOf is the thread of the batch that holds the message, or nil.
func (b *Batch) threadOf(messageID string) *collect.Thread {
	if messageID == "" {
		return nil
	}
	for i := range b.Threads {
		for _, m := range b.Threads[i].Messages {
			if m.ID == messageID {
				return &b.Threads[i]
			}
		}
	}
	return nil
}

// isSubordinate reports whether the email was chosen in the collection settings the batch was made with.
func (b *Batch) isSubordinate(email string) bool {
	email = strings.ToLower(strings.TrimSpace(email))
	for _, e := range b.Subordinates {
		if strings.EqualFold(e, email) {
			return true
		}
	}
	return false
}

// threadHint names the threads of the batch for a refusal: the collector sees
// the keys it got wrong and calls comm_batch when it needs the rest.
func (b *Batch) threadHint() string {
	if len(b.Threads) == 0 {
		return "the batch has no threads"
	}
	const shown = 3
	var parts []string
	for i, t := range b.Threads {
		if i == shown {
			break
		}
		parts = append(parts, threadLabel(t))
	}
	if len(b.Threads) <= shown {
		return "the batch has " + strings.Join(parts, ", ")
	}
	return fmt.Sprintf("the batch has %d threads, first: %s; call comm_batch to see all", len(b.Threads), strings.Join(parts, ", "))
}

// threadLabel names one thread of the batch: the day only when it has one.
func threadLabel(t collect.Thread) string {
	if t.DayKey == "" {
		return fmt.Sprintf("threadKey %q", t.Key)
	}
	return fmt.Sprintf("threadKey %q dayKey %q", t.Key, t.DayKey)
}

// threadRefusal is the answer of a call whose thread is not in the batch: it
// names the threads of the batch and, for a key with several days, asks for the
// day; a day the batch does not have says that the earlier days are collected
// already (FTR.NAB.CMN-0003 R6).
func (b *Batch) threadRefusal(key, dayKey string) error {
	if dayKey != "" {
		if days := b.daysOf(key); len(days) > 0 && !slices.Contains(days, dayKey) {
			return denied(b.dayRefusal(key, dayKey, days))
		}
	}
	if dayKey == "" {
		if n := len(b.daysOf(key)); n > 1 {
			return denied(fmt.Sprintf("batch_thread_missing: the thread %q has %d days in the batch of this run: give dayKey with it; %s", key, n, b.threadHint()))
		}
	}
	return denied(b.missingThread(key, dayKey))
}

// daysOf are the days the batch has for a thread: a chat has one thread of a day.
func (b *Batch) daysOf(key string) []string {
	var days []string
	for i := range b.Threads {
		if b.Threads[i].Key == key {
			days = append(days, b.Threads[i].DayKey)
		}
	}
	return days
}

// dayRefusal is the answer of a call for a day the batch does not have. A mail thread
// has no day at all; a day before the batch is in the memory already, and a note of it
// would rewrite what an earlier run saved; a day after the batch waits for the next run
// (FTR.NAB.CMN-0003 R6).
func (b *Batch) dayRefusal(key, dayKey string, days []string) string {
	if len(days) == 1 && days[0] == "" {
		return fmt.Sprintf("batch_day_not_in_batch: the thread %q has no dayKey (a mail thread): pass dayKey \"\" with it; %s", key, b.threadHint())
	}
	quoted := make([]string, len(days))
	for i, d := range days {
		quoted[i] = strconv.Quote(d)
	}
	earlier := slices.Min(days)
	if dayKey < earlier {
		return fmt.Sprintf("batch_day_not_in_batch: the thread %q is in the batch for the day %s, not for %q: that day was collected before this batch — save the note of a day of the batch and keep the older messages as its context; %s",
			key, strings.Join(quoted, ", "), dayKey, b.threadHint())
	}
	return fmt.Sprintf("batch_day_not_in_batch: the thread %q is in the batch for the day %s, not for %q: that day is not read in this run — save the note of a day of the batch; %s",
		key, strings.Join(quoted, ", "), dayKey, b.threadHint())
}

// commitmentPerson is the person of a commitment: a participant of the thread, or —
// for the subordinate direction — a chosen subordinate by the address the model gives,
// because the promise of a subordinate may be made outside the participants of the
// thread. ok is false when the call names a person the batch does not have.
func (b *Batch) commitmentPerson(t *collect.Thread, direction, email string) (string, bool) {
	email = strings.TrimSpace(email)
	for _, p := range t.Participants {
		if strings.EqualFold(p, email) {
			return p, true
		}
	}
	if direction == Subordinate && b.isSubordinate(email) {
		return strings.ToLower(email), true
	}
	return "", false
}

// commitmentInput is a call of commitment_save as the tool reads it.
type commitmentInput struct {
	ThreadKey, DayKey, Text, Direction, PersonEmail, Due, BasisMessageID, SameAs string
}

// commitmentOf is the commitment a call of commitment_save saves: the thread of the
// batch, its person and its basis message, and the note of the answer when the basis
// message named the thread. A refusal names the step that fixes the call
// (FTR.NAB.CMN-0003 R12, decisions 64, 65; FTR.NAB.MEM-0002 R3).
func (b *Batch) commitmentOf(in commitmentInput) (SaveCommitment, string, error) {
	t, byBasis := b.threadOfCommitment(in.ThreadKey, in.DayKey, in.BasisMessageID)
	if t == nil {
		return SaveCommitment{}, "", b.commitmentRefusal(in.ThreadKey, in.DayKey, in.BasisMessageID)
	}
	person, known := b.commitmentPerson(t, in.Direction, in.PersonEmail)
	if in.Direction == Subordinate && !known {
		// the subordinate direction is the one that names a person of the batch
		return SaveCommitment{}, "", denied(b.personRefusal(in.PersonEmail))
	}
	sc := SaveCommitment{ItemID: b.ItemID, Source: b.Source, ThreadKey: t.Key, DayKey: t.DayKey, Text: in.Text,
		Direction: in.Direction, PersonEmail: person}
	for _, m := range t.Messages {
		if m.ID == in.BasisMessageID {
			sc.BasisMessageID = m.ID
		}
	}
	if in.Due != "" {
		d, err := ParseDate(in.Due)
		if err != nil {
			return SaveCommitment{}, "", denied("due is YYYY-MM-DD")
		}
		sc.Due = &d
	}
	if in.SameAs != "" {
		same, err := uuid.Parse(in.SameAs)
		if err != nil {
			return SaveCommitment{}, "", denied("invalid sameAs")
		}
		sc.SameAs = &same
	}
	note := ""
	if byBasis {
		note = fmt.Sprintf(" It belongs to the thread %s: the key you named is not in the batch of this run.", threadLabel(*t))
	}
	return sc, note, nil
}

// personRefusal is the answer of a subordinate call whose person is not of the batch:
// the step that fixes it — an address, then a person of the list (FTR.NAB.MEM-0002 R3).
func (b *Batch) personRefusal(email string) string {
	named := strings.TrimSpace(email)
	if !strings.Contains(named, "@") {
		return "not_a_subordinate: direction subordinate needs personEmail — the address of the person who owes; " +
			b.subordinatesHint() + "; use mine or theirs for a promise without a person of the batch"
	}
	return "not_a_subordinate: " + named + " is not among the subordinates of this batch: " +
		b.subordinatesHint() + "; use mine or theirs otherwise"
}

// subordinatesHint names the chosen subordinates of the batch: a call that names
// another person sees whom it may name, so the next call is right (decision 64).
func (b *Batch) subordinatesHint() string {
	if len(b.Subordinates) == 0 {
		return "the batch has no subordinates"
	}
	return "the subordinates of the batch: " + strings.Join(b.Subordinates, ", ")
}

// missingThread is the answer of a call whose thread is not in the batch, with the
// day when the call names one (FTR.NAB.CMN-0003 R6, decisions 62, 64). Both the tools of
// the memory and a read of the source answer it: the collector sees the keys it got
// wrong and corrects the call instead of repeating it.
func (b *Batch) missingThread(key, dayKey string) string {
	msg := "batch_thread_missing: the thread " + key + " is not in the batch of this run"
	if dayKey != "" {
		msg = fmt.Sprintf("batch_thread_missing: the thread %q (dayKey %q) is not in the batch of this run", key, dayKey)
	}
	return msg + ": " + b.notFoundHint(key, dayKey)
}

// notFoundHint names the threads of the batch and, when the key looks like a mistake in one of them, that thread by
// its exact pair (FTR.NAB.CMN-0003 decision 64): a batch of dozens of threads left the model guessing again, and the
// call with a mistyped key costs a step of the run.
func (b *Batch) notFoundHint(key, dayKey string) string {
	if near := b.closestThread(key, dayKey); near != nil {
		return fmt.Sprintf("did you mean %s? %s", threadLabel(*near), b.threadHint())
	}
	return b.threadHint()
}

// closestThread is the thread a key was probably meant to name: the same key up to the case of its letters, or the
// one that shares the longest prefix with it — a typo in the tail of a long mail thread id. The day decides between
// several days of one key: the day of the call wins, then the only day of the key. nil when nothing is close:
// "1:abc:0" shares only two characters with "1:d1d5…:0" and names no thread of the batch.
func (b *Batch) closestThread(key, dayKey string) *collect.Thread {
	k := strings.ToLower(strings.TrimSpace(key))
	if k == "" {
		return nil
	}
	// the same key: the day of the call, else the first day of it
	var same *collect.Thread
	for i := range b.Threads {
		t := &b.Threads[i]
		if !strings.EqualFold(t.Key, key) {
			continue
		}
		if t.DayKey == dayKey {
			return t
		}
		if same == nil {
			same = t
		}
	}
	if same != nil {
		return same
	}
	// then the longest common prefix; half of the shorter key is the bar, and a common "1:" of two mail ids says
	// nothing about which thread was meant
	var best *collect.Thread
	bestLen := 0
	for i := range b.Threads {
		t := &b.Threads[i]
		tk := strings.ToLower(t.Key)
		n := 0
		for n < len(tk) && n < len(k) && tk[n] == k[n] {
			n++
		}
		if n < bestLen || n*2 < min(len(tk), len(k)) {
			continue
		}
		best, bestLen = t, n
	}
	return best
}

// threadOfCommitment is the thread a commitment belongs to: the one the call names, else the one that holds its
// basis message (FTR.NAB.CMN-0003 R11, decision 64). The model read the message through the source tools, so its
// thread is known even when the key the model named is not; byBasis reports that the call named a thread the batch
// does not have and the basis message decided it.
func (b *Batch) threadOfCommitment(key, dayKey, basis string) (t *collect.Thread, byBasis bool) {
	if t := b.thread(key, dayKey); t != nil {
		return t, false
	}
	if t := b.threadOf(basis); t != nil {
		return t, true
	}
	return nil, false
}

// commitmentRefusal is the answer of a call whose thread and basis message are both outside the batch: the tool
// saves by the thread of the basis message, so the refusal names what to pass (FTR.NAB.CMN-0003 decision 64).
func (b *Batch) commitmentRefusal(key, dayKey, basis string) error {
	msg := b.missingThread(key, dayKey)
	if dayKey != "" {
		if days := b.daysOf(key); len(days) > 0 && !slices.Contains(days, dayKey) {
			msg = b.dayRefusal(key, dayKey, days)
		}
	}
	if basis == "" {
		return denied(msg + "; pass basisMessageId of a message you read in this run and the commitment is saved to its thread")
	}
	return denied(fmt.Sprintf("%s; the basis message %q is not in the batch either: pass a message you read in this run", msg, basis))
}

// sourceThreadRefusal is the answer of a read of the source whose thread is not in
// the batch: the same list of threads, so the model stops repeating one chat_sn with
// no hint at all (FTR.NAB.CMN-0003 decision 62).
func (b *Batch) sourceThreadRefusal(key string) string {
	if key == "" {
		return "batch_thread_missing: the call does not name a thread of the batch: " + b.threadHint()
	}
	return b.missingThread(key, "")
}

// Cursor is the cursor of a source of the user ("" before the first collection).
func (s *Service) Cursor(ctx context.Context, uid, item uuid.UUID, source string) (string, error) {
	var c string
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT cursor FROM comm_cursors WHERE user_id = $1 AND item_id = $2 AND source = $3`, uid, item, source).Scan(&c)
		if postgres.IsNoRows(err) {
			return nil
		}
		return err
	})
	return c, err
}

// NewThreads leaves the threads worth a run of the agent: not deleted by the
// user (R10) and with a message that is not in their note yet (tech §6.2).
func (s *Service) NewThreads(ctx context.Context, uid, item uuid.UUID, source string, threads []collect.Thread) ([]collect.Thread, error) {
	var out []collect.Thread
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		for _, t := range threads {
			var gone bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM comm_tombstones WHERE user_id = $1 AND item_id = $2 AND source = $3 AND thread_key = $4 AND day_key = $5)`,
				uid, item, source, t.Key, t.DayKey).Scan(&gone); err != nil {
				return err
			}
			if gone {
				continue
			}
			ids := make([]string, len(t.Messages))
			for i, m := range t.Messages {
				ids[i] = m.ID
			}
			// known: in the note of the thread, or read by a run that saved nothing for it
			var known int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM (
					SELECT m.message_id FROM comm_note_messages m JOIN comm_notes n ON n.user_id = m.user_id AND n.id = m.note_id
					WHERE n.user_id = $1 AND n.item_id = $2 AND n.source = $3 AND n.thread_key = $4 AND n.day_key = $5 AND m.message_id = ANY($6)
					UNION
					SELECT s.message_id FROM comm_skipped s
					WHERE s.user_id = $1 AND s.item_id = $2 AND s.source = $3 AND s.thread_key = $4 AND s.day_key = $5 AND s.message_id = ANY($6)) k`,
				uid, item, source, t.Key, t.DayKey, ids).Scan(&known); err != nil {
				return err
			}
			if known < len(ids) {
				out = append(out, t)
			}
		}
		return nil
	})
	return out, err
}

// CreateBatches stores the threads of a tick in batches of size and remembers
// the cursor to commit when all of them are done.
func (s *Service) CreateBatches(ctx context.Context, uid uuid.UUID, taskRun *uuid.UUID, item uuid.UUID, source string, threads []collect.Thread,
	backfill bool, size int, cursor string, subordinates ...[]string) ([]uuid.UUID, error) {
	if size <= 0 {
		size = 20
	}
	subs := []string{}
	if len(subordinates) > 0 && subordinates[0] != nil {
		subs = subordinates[0]
	}
	var ids []uuid.UUID
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		// the batches of a user and a compaction exclude each other under one lock (FTR.NAB.MEM-0001 R13): a
		// compaction that started while the tick read the sources makes the tick wait
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('nabu:comm:batches:' || $1::text))`, uid); err != nil {
			return err
		}
		var compacting bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM comm_batches WHERE user_id = $1 AND kind = 'compact' AND status IN ('queued','running'))`, uid).Scan(&compacting); err != nil {
			return err
		}
		if compacting {
			return ErrCompacting
		}
		if _, err := tx.Exec(ctx, `INSERT INTO comm_cursors (user_id, item_id, source, cursor, pending_cursor) VALUES ($1,$2,$3,'',$4)
			ON CONFLICT (user_id, item_id, source) DO UPDATE SET pending_cursor = EXCLUDED.pending_cursor`, uid, item, source, cursor); err != nil {
			return err
		}
		for i := 0; i < len(threads); i += size {
			end := min(i+size, len(threads))
			b, _ := json.Marshal(threads[i:end])
			var id uuid.UUID
			if err := tx.QueryRow(ctx, `INSERT INTO comm_batches (user_id, task_run_id, item_id, source, backfill, threads, subordinates)
				VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id`, uid, taskRun, item, source, backfill, b, subs).Scan(&id); err != nil {
				return err
			}
			ids = append(ids, id)
		}
		return nil
	})
	return ids, err
}

const batchCols = `id, user_id, task_run_id, item_id, source, backfill, threads, status, run_id, subordinates, error_class`

func scanBatch(row pgx.Row) (*Batch, error) { return scanBatchWith(row) }

// scanBatchWith reads the columns before batchCols into before, then the batch.
func scanBatchWith(row pgx.Row, before ...any) (*Batch, error) {
	var b Batch
	var threads []byte
	dst := append(before, &b.ID, &b.UserID, &b.TaskRunID, &b.ItemID, &b.Source, &b.Backfill, &threads, &b.Status, &b.RunID, &b.Subordinates, &b.ErrorClass)
	if err := row.Scan(dst...); err != nil {
		return nil, err
	}
	return &b, json.Unmarshal(threads, &b.Threads)
}

// Batch loads a batch of the user (nil when there is none).
func (s *Service) Batch(ctx context.Context, uid, id uuid.UUID) (*Batch, error) {
	var b *Batch
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		var err error
		b, err = scanBatch(tx.QueryRow(ctx, `SELECT `+batchCols+` FROM comm_batches WHERE user_id = $1 AND id = $2`, uid, id))
		if postgres.IsNoRows(err) {
			b = nil
			return nil
		}
		return err
	})
	return b, err
}

// RunningBatch is the batch a run of the collector works on: the tools of the
// run and the MCP proxy accept only a run that is still going (tech §6.4).
func (s *Service) RunningBatch(ctx context.Context, uid, run uuid.UUID) (*Batch, error) {
	var b *Batch
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		var err error
		b, err = scanBatch(tx.QueryRow(ctx, `SELECT `+batchCols+` FROM comm_batches WHERE user_id = $1 AND run_id = $2 AND status = 'running'`, uid, run))
		if postgres.IsNoRows(err) {
			b = nil
			return nil
		}
		return err
	})
	return b, err
}

// StartBatch takes a queued (or failed, on a repeat) batch for a run that lasts at most timeout: the batch keeps
// the end of its run for the check of stale batches (decision 52).
func (s *Service) StartBatch(ctx context.Context, uid, id, run uuid.UUID, timeout time.Duration) (bool, error) {
	var ok bool
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE comm_batches SET status = 'running', run_id = $3, started_at = now(),
				deadline_at = now() + make_interval(secs => $4), error_class = NULL
			WHERE user_id = $1 AND id = $2 AND status = 'queued'`, uid, id, run, timeout.Seconds())
		ok = err == nil && tag.RowsAffected() == 1
		return err
	})
	return ok, err
}

// ClassRateLimited marks a batch whose run met the rate limit of the source and could not wait it out
// (decision 54): the batch fails without remembering its unread messages, the cursor of its source stays, and
// the tick is not a failure of the task.
const ClassRateLimited = "rate_limited"

// MarkRateLimited notes on the running batch of a run that the source refused it for its rate limit and the
// wait is over (decision 54): the run may still end its turn, but FinishBatch fails the batch.
func (s *Service) MarkRateLimited(ctx context.Context, uid, run uuid.UUID) error {
	return s.as(ctx, uid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE comm_batches SET error_class = $3 WHERE user_id = $1 AND run_id = $2 AND status = 'running'`,
			uid, run, ClassRateLimited)
		return err
	})
}

// ClassStalled marks a batch whose run repeated one call without a new answer and stopped
// reading the source (decision 63): the proxy refuses the source for the rest of the run,
// the notes read so far are saved, and FinishBatch fails the batch, so its threads are read again.
const ClassStalled = "stalled"

// MarkStalled notes on the running batch of a run that the run stopped reading the source
// (decision 63): from now the proxy refuses the source, while the tools of the memory work
// until the end of the turn.
func (s *Service) MarkStalled(ctx context.Context, uid, run uuid.UUID) error {
	return s.as(ctx, uid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE comm_batches SET error_class = $3 WHERE user_id = $1 AND run_id = $2 AND status = 'running'`,
			uid, run, ClassStalled)
		return err
	})
}

// FinishBatch closes a batch and returns the class it closed with. The messages of a successful batch that did
// not get into a note are remembered as read: the thread is not queued again until it has a new message (tech
// §6.2). A batch marked rate_limited by the proxy fails although its run ended (decision 54): its threads were
// not read to the end.
func (s *Service) FinishBatch(ctx context.Context, uid, id uuid.UUID, ok bool, errClass string) (string, error) {
	status := "done"
	if !ok {
		status = "failed"
	}
	var class string
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		var final string
		var closed *string
		b, err := scanBatchWith(tx.QueryRow(ctx, `UPDATE comm_batches SET
				status = CASE WHEN $3 = 'done' AND error_class = $5 THEN 'failed' ELSE $3 END,
				error_class = COALESCE(NULLIF($4,''), error_class), finished_at = now()
			WHERE user_id = $1 AND id = $2 AND status = 'running' RETURNING status, error_class, `+batchCols, uid, id, status, errClass, ClassRateLimited),
			&final, &closed)
		if postgres.IsNoRows(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if closed != nil {
			class = *closed
		}
		if final != "done" {
			return nil
		}
		// the usage by day (FTR.NAB.MEM-0001 R25, R26): the messages of a done batch by source and the records it
		// made; a failed batch is queued again and counted when it is done
		read := 0
		for _, t := range b.Threads {
			read += len(t.Messages)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO comm_usage_source_days (user_id, day, item_id, source, messages) VALUES ($1, (now() AT TIME ZONE 'UTC')::date, $2, $3, $4)
			ON CONFLICT (user_id, day, item_id, source) DO UPDATE SET messages = comm_usage_source_days.messages + EXCLUDED.messages`,
			uid, b.ItemID, b.Source, read); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO comm_usage_days (user_id, day, created) SELECT $1, (now() AT TIME ZONE 'UTC')::date, notes FROM comm_batches WHERE user_id = $1 AND id = $2
			ON CONFLICT (user_id, day) DO UPDATE SET created = comm_usage_days.created + EXCLUDED.created`, uid, id); err != nil {
			return err
		}

		for _, t := range b.Threads {
			for _, m := range t.Messages {
				if _, err := tx.Exec(ctx, `INSERT INTO comm_skipped (user_id, item_id, source, thread_key, day_key, message_id)
					SELECT $1, $2, $3, $4, $5, $6 WHERE NOT EXISTS (
						SELECT 1 FROM comm_note_messages nm JOIN comm_notes n ON n.user_id = nm.user_id AND n.id = nm.note_id
						WHERE n.user_id = $1 AND n.item_id = $2 AND n.source = $3 AND n.thread_key = $4 AND n.day_key = $5 AND nm.message_id = $6)
					ON CONFLICT DO NOTHING`, uid, b.ItemID, b.Source, t.Key, t.DayKey, m.ID); err != nil {
					return err
				}
			}
		}
		return nil
	})
	return class, err
}

// PendingBatches counts the batches of the user still queued or running: a tick does not start over them
// (decision 53).
func (s *Service) PendingBatches(ctx context.Context, uid uuid.UUID) (int, error) {
	var n int
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT count(*) FROM comm_batches WHERE user_id = $1 AND status IN ('queued','running')`, uid).Scan(&n)
	})
	return n, err
}

// StaleBatches fails the batches whose run did not finish: the worker was
// stopped in the middle (tech §6.3). A running batch is stale grace after the
// end of its run (deadline_at; a batch started before it had one — running
// after its start); a queued one after queued, and only while the queue of its
// user stands: no batch of the user started within running (decision 55). A
// long queue that moves is not stale: the batches of a user go one by one, and
// each starts before the time limit of the one before it is over. It returns
// the runs of the collection task to close and their users.
func (s *Service) StaleBatches(ctx context.Context, running, grace, queued time.Duration) (map[uuid.UUID]uuid.UUID, error) {
	out := map[uuid.UUID]uuid.UUID{}
	err := postgres.AsMaintenance(ctx, s.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `UPDATE comm_batches SET status = 'failed', error_class = 'unavailable', finished_at = now()
			WHERE (status = 'running' AND COALESCE(deadline_at + make_interval(secs => $3),
					COALESCE(started_at, created_at) + make_interval(secs => $1)) < now())
			   OR (status = 'queued' AND created_at < now() - make_interval(secs => $2) AND NOT EXISTS (
					SELECT 1 FROM comm_batches o WHERE o.user_id = comm_batches.user_id
					  AND o.started_at > now() - make_interval(secs => $1)))
			RETURNING task_run_id, user_id`, running.Seconds(), queued.Seconds(), grace.Seconds())
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var run *uuid.UUID
			var uid uuid.UUID
			if err := rows.Scan(&run, &uid); err != nil {
				return err
			}
			if run != nil {
				out[*run] = uid
			}
		}
		return rows.Err()
	})
	return out, err
}

func (s *Service) countBatch(ctx context.Context, tx pgx.Tx, uid, id uuid.UUID, notes, messages int) error {
	_, err := tx.Exec(ctx, `UPDATE comm_batches SET notes = notes + $3, messages = messages + $4 WHERE user_id = $1 AND id = $2`, uid, id, notes, messages)
	return err
}

// ClassBudget marks the batches left unprocessed because the monthly limit of
// the user was reached in the middle of a tick (R17, R27): not a failure.
const ClassBudget = "budget"

// Tick is the state of the batches of one run of the collection task.
type Tick struct {
	Pending, Failed int
	// RateLimited counts the failed batches of the class rate_limited; they are in Failed (decision 54).
	RateLimited int
	// OverBudget counts the batches skipped for the monthly limit; they are
	// not in Failed.
	OverBudget      int
	Notes, Messages int
	ErrorClass      string
	// Truncated are the chats where the tick stopped at the limit of
	// messages, with how many it read (FTR.NAB.ADM-0001 R10).
	Truncated map[string]int
}

// TickState sums the batches of a run of the task.
func (s *Service) TickState(ctx context.Context, uid, taskRun uuid.UUID) (Tick, error) {
	var t Tick
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status IN ('queued','running')),
				count(*) FILTER (WHERE status = 'failed' AND error_class IS DISTINCT FROM 'budget'),
				count(*) FILTER (WHERE status = 'failed' AND error_class = 'rate_limited'),
				count(*) FILTER (WHERE status = 'failed' AND error_class = 'budget'),
				COALESCE(sum(notes), 0), COALESCE(sum(messages), 0),
				COALESCE(max(error_class) FILTER (WHERE status = 'failed' AND error_class IS DISTINCT FROM 'budget' AND error_class IS DISTINCT FROM 'rate_limited'),
					max(error_class) FILTER (WHERE status = 'failed' AND error_class = 'rate_limited'), '')
			FROM comm_batches WHERE user_id = $1 AND task_run_id = $2`, uid, taskRun).Scan(&t.Pending, &t.Failed, &t.RateLimited, &t.OverBudget, &t.Notes, &t.Messages, &t.ErrorClass); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT truncated FROM comm_batches WHERE user_id = $1 AND task_run_id = $2 AND truncated IS NOT NULL`, uid, taskRun)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			var m map[string]int
			if json.Unmarshal(raw, &m) == nil {
				for k, v := range m {
					if t.Truncated == nil {
						t.Truncated = map[string]int{}
					}
					t.Truncated[k] = v
				}
			}
		}
		return rows.Err()
	})
	return t, err
}

// SetTruncated keeps on a batch the chats where the tick stopped at the
// limit of messages (FTR.NAB.ADM-0001 R10).
func (s *Service) SetTruncated(ctx context.Context, uid, batch uuid.UUID, truncated map[string]int) error {
	if len(truncated) == 0 {
		return nil
	}
	b, _ := json.Marshal(truncated)
	return s.as(ctx, uid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE comm_batches SET truncated = $3 WHERE user_id = $1 AND id = $2`, uid, batch, b)
		return err
	})
}

// CommitTickCursors ends a tick source by source (decision 56): a source
// whose batches of the tick are all done moves its cursor; a source with a
// failed batch (any class, the monthly limit too) keeps the old one, and the
// next tick repeats it. The threads of the other sources are not read again.
func (s *Service) CommitTickCursors(ctx context.Context, uid, taskRun uuid.UUID) error {
	return s.as(ctx, uid, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE comm_cursors c SET cursor = pending_cursor, pending_cursor = NULL, last_success_at = now()
			WHERE c.user_id = $1 AND c.pending_cursor IS NOT NULL AND NOT EXISTS (
				SELECT 1 FROM comm_batches b WHERE b.user_id = c.user_id AND b.task_run_id = $2
				  AND b.item_id = c.item_id AND b.source = c.source AND b.status <> 'done')`, uid, taskRun); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE comm_cursors SET pending_cursor = NULL WHERE user_id = $1 AND pending_cursor IS NOT NULL`, uid)
		return err
	})
}

// CommitCursors ends a tick: with every batch done the pending cursors become
// the cursors; otherwise they are dropped and the next tick repeats from the
// old ones (FTR.NAB.CMN-0003 qa; R15: nothing is lost, TASK-12).
func (s *Service) CommitCursors(ctx context.Context, uid uuid.UUID, ok bool) error {
	return s.as(ctx, uid, func(tx pgx.Tx) error {
		q := `UPDATE comm_cursors SET pending_cursor = NULL WHERE user_id = $1 AND pending_cursor IS NOT NULL`
		if ok {
			q = `UPDATE comm_cursors SET cursor = pending_cursor, pending_cursor = NULL, last_success_at = now() WHERE user_id = $1 AND pending_cursor IS NOT NULL`
		}
		_, err := tx.Exec(ctx, q, uid)
		return err
	})
}

// Backfill is the progress of the first collection: the threads of the
// history batches processed and in total; nil when none is going (R15).
func (s *Service) Backfill(ctx context.Context, uid uuid.UUID) (*Progress, error) {
	var done, total, pending int
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT COALESCE(sum(jsonb_array_length(threads)) FILTER (WHERE status IN ('done','failed')), 0),
				COALESCE(sum(jsonb_array_length(threads)), 0), count(*) FILTER (WHERE status IN ('queued','running'))
			FROM comm_batches WHERE user_id = $1 AND backfill AND created_at > now() - interval '2 days'`, uid).Scan(&done, &total, &pending)
	})
	if err != nil || pending == 0 {
		return nil, err
	}
	return &Progress{Done: done, Total: total}, nil
}

func monthOf(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// AddUsage adds a run of the collector and its cost to the month of the user (R27).
func (s *Service) AddUsage(ctx context.Context, uid uuid.UUID, costUSD float64) error {
	_, err := s.Pool.Exec(ctx, `WITH m AS (INSERT INTO comm_usage (user_id, month, runs, cost_usd) VALUES ($1, $2, 1, $3)
			ON CONFLICT (user_id, month) DO UPDATE SET runs = comm_usage.runs + 1, cost_usd = comm_usage.cost_usd + EXCLUDED.cost_usd)
		INSERT INTO comm_usage_days (user_id, day, runs, cost_collect) VALUES ($1, $4, 1, $3)
		ON CONFLICT (user_id, day) DO UPDATE SET runs = comm_usage_days.runs + 1, cost_collect = comm_usage_days.cost_collect + EXCLUDED.cost_collect`,
		uid, monthOf(s.clock()), costUSD, dayOf(s.clock()))
	return err
}

// AddCompactUsage adds the cost of a compaction to the month of the user and to its day (FTR.NAB.MEM-0001 R14): it
// counts in the monthly cost and the limit, but the limit does not stop it.
func (s *Service) AddCompactUsage(ctx context.Context, uid uuid.UUID, costUSD float64, charsIn, charsOut, ok, failed int) error {
	_, err := s.Pool.Exec(ctx, `WITH m AS (INSERT INTO comm_usage (user_id, month, cost_usd, compact_cost_usd) VALUES ($1, $2, $3, $3)
			ON CONFLICT (user_id, month) DO UPDATE SET cost_usd = comm_usage.cost_usd + EXCLUDED.cost_usd,
				compact_cost_usd = comm_usage.compact_cost_usd + EXCLUDED.compact_cost_usd)
		INSERT INTO comm_usage_days (user_id, day, cost_compact, chars_in, chars_out, compact_ok, compact_failed) VALUES ($1, $4, $3, $5, $6, $7, $8)
		ON CONFLICT (user_id, day) DO UPDATE SET cost_compact = comm_usage_days.cost_compact + EXCLUDED.cost_compact,
			chars_in = comm_usage_days.chars_in + EXCLUDED.chars_in, chars_out = comm_usage_days.chars_out + EXCLUDED.chars_out,
			compact_ok = comm_usage_days.compact_ok + EXCLUDED.compact_ok, compact_failed = comm_usage_days.compact_failed + EXCLUDED.compact_failed`,
		uid, monthOf(s.clock()), costUSD, dayOf(s.clock()), charsIn, charsOut, ok, failed)
	return err
}

func dayOf(t time.Time) time.Time {
	t = t.UTC()
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

// MonthCost is what the collection of the user cost this month.
func (s *Service) MonthCost(ctx context.Context, uid uuid.UUID) (float64, error) {
	var c float64
	err := s.Pool.QueryRow(ctx, `SELECT COALESCE((SELECT cost_usd::float8 FROM comm_usage WHERE user_id = $1 AND month = $2), 0)`, uid, monthOf(s.clock())).Scan(&c)
	return c, err
}

// OverBudget reports whether the collection of the user reached the monthly
// limit (R27); without a limit it never does.
func (s *Service) OverBudget(ctx context.Context, uid uuid.UUID) (bool, error) {
	st, err := s.LoadSettings(ctx)
	if err != nil || st.MonthlyLimitUSD <= 0 {
		return false, err
	}
	c, err := s.MonthCost(ctx, uid)
	return c >= st.MonthlyLimitUSD, err
}

// SkipBatch closes a queued batch that will not run: the monthly limit is
// reached. Its threads stay uncollected, the cursor does not move.
func (s *Service) SkipBatch(ctx context.Context, uid, id uuid.UUID, class string) error {
	return s.as(ctx, uid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE comm_batches SET status = 'failed', error_class = $3, finished_at = now() WHERE user_id = $1 AND id = $2 AND status = 'queued'`, uid, id, class)
		return err
	})
}

// LostRuns lists the runs of the collection task that are still running an
// hour after they began and have no batch: the worker stopped before it
// queued them. It is maintenance — comm_batches is read for every user.
func (s *Service) LostRuns(ctx context.Context) ([]uuid.UUID, error) {
	var out []uuid.UUID
	err := postgres.AsMaintenance(ctx, s.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT r.id FROM task_runs r JOIN scheduled_tasks t ON t.id = r.task_id
			WHERE t.kind = 'memory_collect' AND r.status = 'running' AND r.started_at < now() - interval '1 hour'
			  AND NOT EXISTS (SELECT 1 FROM comm_batches b WHERE b.task_run_id = r.id)`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id uuid.UUID
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out = append(out, id)
		}
		return rows.Err()
	})
	return out, err
}

// BudgetUsedPct is the share of the monthly limit the user spent (0 without a limit).
func (s *Service) BudgetUsedPct(ctx context.Context, uid uuid.UUID) (int, error) {
	st, err := s.LoadSettings(ctx)
	if err != nil || st.MonthlyLimitUSD <= 0 {
		return 0, err
	}
	c, err := s.MonthCost(ctx, uid)
	return int(c / st.MonthlyLimitUSD * 100), err
}

// AdapterOf is the adapter of a catalog item marked as a source.
func (s *Service) AdapterOf(ctx context.Context, item uuid.UUID) (collect.Adapter, bool) {
	var kind *string
	var on bool
	if err := s.Pool.QueryRow(ctx, `SELECT adapter, comm_source FROM catalog_items WHERE id = $1`, item).Scan(&kind, &on); err != nil || kind == nil || !on {
		return nil, false
	}
	return collect.Get(*kind)
}

// ProxyRead records what a run of the collector has read: the messages of an answer and
// the threads it named (FTR.NAB.CMN-0003 decision 66). The rows of a batch live with it.
func (s *Service) ProxyRead(ctx context.Context, uid, run, item uuid.UUID, tool string, args, answer json.RawMessage) {
	b, err := s.RunningBatch(ctx, uid, run)
	if err != nil || b == nil || b.ItemID != item {
		return
	}
	ad, ok := s.AdapterOf(ctx, item)
	if !ok {
		return
	}
	ids := ad.ReadIdentifiers(tool, args, answer)
	if len(ids) == 0 {
		return
	}
	if len(ids) > readIdentifiersMax {
		ids = ids[:readIdentifiersMax]
	}
	kinds, values, keys := make([]string, len(ids)), make([]string, len(ids)), make([]string, len(ids))
	for i, id := range ids {
		kinds[i], values[i], keys[i] = "message", id.MessageID, id.ThreadKey
		if id.MessageID == "" {
			kinds[i], values[i] = "key", id.ThreadKey
		}
	}
	// one statement for the whole answer: the agent waits for it, and a chat answer names a
	// thousand messages
	ctx, cancel := context.WithTimeout(ctx, readRecordTimeout)
	defer cancel()
	if err := s.as(ctx, uid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO comm_batch_reads (batch_id, user_id, kind, value, thread_key)
			SELECT $1, $2, t.kind, t.value, t.thread_key FROM unnest($3::text[], $4::text[], $5::text[]) AS t(kind, value, thread_key)
			ON CONFLICT DO NOTHING`, b.ID, uid, kinds, values, keys)
		return err
	}); err != nil {
		slog.WarnContext(ctx, "collector: the read of the run was not kept", "batch", b.ID, "tool", tool, "err", err)
	}
}

// readIdentifiersMax bounds what one answer records: a chat of a thousand messages is
// read whole, and the run names the messages of it.
const readIdentifiersMax = 2000

// readRecordTimeout bounds the record of a read: the answer to the agent waits for it.
const readRecordTimeout = 5 * time.Second

// readKey reports a thread the run has read: the source answers with the threads of
// other days and with discussions the batch did not list (FTR.NAB.CMN-0003 decision 66).
func (s *Service) readKey(ctx context.Context, uid, batch uuid.UUID, key string) bool {
	var ok bool
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM comm_batch_reads WHERE batch_id = $1 AND kind = 'key' AND value = $2)`,
			batch, key).Scan(&ok)
	})
	return err == nil && ok
}

// readMessage reports a message the run has read (FTR.NAB.CMN-0003 decision 66).
func (s *Service) readMessage(ctx context.Context, uid, batch uuid.UUID, id string) bool {
	_, ok := s.readMessageThread(ctx, uid, batch, id)
	return ok
}

// readMessageThread is the thread of a message the run has read (FTR.NAB.CMN-0003 decision 66).
func (s *Service) readMessageThread(ctx context.Context, uid, batch uuid.UUID, id string) (string, bool) {
	var key string
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT thread_key FROM comm_batch_reads WHERE batch_id = $1 AND kind = 'message' AND value = $2`,
			batch, id).Scan(&key)
	})
	return key, err == nil && key != ""
}

// ProxyGuard checks a call a run of the collector makes through the MCP
// proxy (tech §6.4, R26): the run is going, the item is the item of its
// batch, the tool is a read tool of the adapter and the thread it reads is a
// thread of the batch. It returns the tools the run may see, or the refusal.
func (s *Service) ProxyGuard(ctx context.Context, uid, run, item uuid.UUID, method, tool string, args json.RawMessage) ([]string, string) {
	refuse := func(msg string) ([]string, string) {
		metrics.MemoryDeniedTools.Inc()
		return nil, msg
	}
	b, err := s.RunningBatch(ctx, uid, run)
	if err != nil || b == nil {
		return refuse("collector_run_over: the run of the collector is over")
	}
	if b.ItemID != item {
		return refuse("source_not_in_batch: this server is not the source of the batch")
	}
	ad, ok := s.AdapterOf(ctx, item)
	if !ok {
		return refuse("source_not_communications: the server is no longer a source of communications")
	}
	tools := ad.ReadTools()
	// the run repeated a call and stopped reading (decision 63): the source is closed for the rest of the
	// turn, while the tools of the memory still save the notes of the threads already read. Listing the
	// tools still answers: a client that cannot initialize cannot be told anything.
	if b.ErrorClass != nil && *b.ErrorClass == ClassStalled && method == "tools/call" {
		return refuse("collector_source_closed: the run stopped reading the source: save the notes of the threads of the batch and finish")
	}
	switch {
	case method == "tools/call":
	case method == "initialize" || method == "ping" || method == "tools/list" || strings.HasPrefix(method, "notifications/"):
		return tools, ""
	default:
		// anything else — resources, prompts, a batch of requests — is not what a run needs
		return refuse("collector_write_tool: the collector may only list and call the read tools of the source")
	}
	allowed := false
	for _, t := range tools {
		allowed = allowed || t == tool
	}
	if !allowed {
		return refuse("collector_tool_not_allowed: the collector only reads: the tool " + tool + " is not available to it")
	}
	key, ok := ad.ThreadOf(tool, args)
	if !ok {
		return refuse(b.sourceThreadRefusal(""))
	}
	for _, t := range b.Threads {
		if t.Key == key || slices.Contains(t.Parts, key) { // FTR.NAB.ADM-0001 arch §6: a discussion of a chat day
			if t.Key == key && t.ReadFrom != "" && !hasCursor(args) {
				metrics.MemoryVKReadCursorFallback.Inc() // the server refused the cursor, or the agent left it out
			}
			return tools, ""
		}
	}
	// a thread the run has read is part of its work: the source answers with discussions
	// the batch did not list, and paging back reaches older days (FTR.NAB.CMN-0003 decision 66)
	if s.readKey(ctx, uid, b.ID, key) {
		return tools, ""
	}
	return refuse(b.sourceThreadRefusal(key))
}

// hasCursor reports whether a read call starts from a cursor.
func hasCursor(args json.RawMessage) bool {
	var a struct {
		Cursor string `json:"cursor"`
	}
	return json.Unmarshal(args, &a) == nil && a.Cursor != ""
}
