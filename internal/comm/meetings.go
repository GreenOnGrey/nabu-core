// Meeting recordings of the memory of communications (FTR.NAB.MEM-0003): the user uploads an audio file, the
// worker transcribes it on the batch lane of the recogniser, the model writes the summary and proposes the
// commitments, and the user confirms what to save. The audio lives in the personal space of the user; the
// transcript is temporary.
package comm

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/ledger"
	"github.com/GreenOnGrey/nabu-core/internal/platform/asr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/kafka"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
	"github.com/GreenOnGrey/nabu-core/internal/space"
)

// Statuses of a recording of a meeting (FTR.NAB.MEM-0003 tech §4.2).
const (
	MeetingQueued       = "queued"
	MeetingTranscribing = "transcribing"
	MeetingSummarizing  = "summarizing"
	MeetingReady        = "ready"
	MeetingFailed       = "failed"
	MeetingCancelled    = "cancelled"
)

// Errors of a meeting (FTR.NAB.MEM-0003 tech §3).
const (
	ErrMeetingNotFound = "meeting_not_found"
	ErrMeetingTooLong  = "meeting_too_long"
	ErrMeetingTooLarge = "meeting_too_large"
	ErrMeetingLanguage = "meeting_language"
	ErrMeetingNoModel  = "meeting_no_model"
	ErrMeetingBusy     = "meeting_busy"
	ErrMeetingNotReady = "meeting_not_ready"
)

// Proposal is a commitment the model found in a meeting: the user confirms it later.
type Proposal struct {
	Index       int    `json:"index"`
	Text        string `json:"text"`
	Owe         string `json:"owe"` // mine | person
	PersonName  string `json:"personName,omitempty"`
	PersonEmail string `json:"personEmail,omitempty"`
	Due         string `json:"due,omitempty"`
	At          int    `json:"at,omitempty"`
	Subordinate bool   `json:"subordinate,omitempty"`
	Saved       bool   `json:"saved"`
	Skipped     bool   `json:"skipped"`
}

// Meeting is a recording of a meeting as the site shows it.
type Meeting struct {
	ID              uuid.UUID  `json:"id"`
	Title           string     `json:"title"`
	Status          string     `json:"status"`
	Position        int        `json:"position"`
	MeetingAt       time.Time  `json:"meetingAt"`
	QueuedAt        time.Time  `json:"queuedAt"`
	StartedAt       *time.Time `json:"startedAt,omitempty"`
	FinishedAt      *time.Time `json:"finishedAt,omitempty"`
	DurationSeconds int        `json:"durationSeconds"`
	Language        string     `json:"language"`
	AudioSize       int64      `json:"audioSize"`
	AudioMime       string     `json:"audioMime"`
	Engine          string     `json:"engine,omitempty"`
	Model           string     `json:"model,omitempty"`
	ErrorClass      string     `json:"errorClass,omitempty"`
	NoteID          *uuid.UUID `json:"noteId,omitempty"`
	Proposals       []Proposal `json:"proposals"`
	CostUSD         float64    `json:"costUsd"`
	CreatedAt       time.Time  `json:"createdAt"`
}

const meetingCols = `id, title, status, meeting_at, queued_at, started_at, finished_at, COALESCE(duration_seconds,0),
	language, audio_size, audio_mime, COALESCE(engine,''), COALESCE(model,''), COALESCE(error_class,''), note_id,
	proposals, cost_usd::float8, created_at`

func scanMeeting(row pgx.Row) (*Meeting, error) {
	var m Meeting
	var raw []byte
	if err := row.Scan(&m.ID, &m.Title, &m.Status, &m.MeetingAt, &m.QueuedAt, &m.StartedAt, &m.FinishedAt, &m.DurationSeconds,
		&m.Language, &m.AudioSize, &m.AudioMime, &m.Engine, &m.Model, &m.ErrorClass, &m.NoteID, &raw, &m.CostUSD, &m.CreatedAt); err != nil {
		return nil, err
	}
	m.Proposals = []Proposal{}
	_ = json.Unmarshal(raw, &m.Proposals)
	return &m, nil
}

// MeetingsAvailable reports whether a recording can be uploaded and processed.
func (s *Service) MeetingsAvailable() bool {
	return s.Space != nil && s.ASRBatch != nil && s.Complete != nil
}

// UploadMeeting is a file the user chose for recognition.
type UploadMeeting struct {
	File      io.Reader
	Filename  string
	Size      int64
	Title     string
	MeetingAt *time.Time
	Language  string
}

// Upload stores the recording in the personal space and queues it (FTR.NAB.MEM-0003 R1). The audio is the only
// thing kept: the transcript goes after the summary, and after a failure it lives a day.
func (s *Service) UploadMeeting(ctx context.Context, uid uuid.UUID, in UploadMeeting) (*Meeting, error) {
	if !s.MeetingsAvailable() {
		return nil, apperr.Unprocessable(ErrMeetingNoModel, "the model of the memory is not configured")
	}
	if in.Size > s.MeetingCfg.MaxBytes {
		return nil, apperr.TooLarge(ErrMeetingTooLarge, fmt.Sprintf("the recording is larger than %d MB", s.MeetingCfg.MaxBytes>>20)).With("maxBytes", s.MeetingCfg.MaxBytes)
	}
	language := strings.ToLower(strings.TrimSpace(in.Language))
	if language == "" {
		language = "auto"
	}
	if language != "auto" && language != "ru" && language != "en" {
		return nil, apperr.Unprocessable(ErrMeetingLanguage, "the language of a meeting is ru, en or auto").With("field", "language")
	}
	// the file goes to a temporary place first: the duration and the real size are known before the space is
	// charged (FTR.NAB.MEM-0003 R1)
	tmp, err := os.CreateTemp("", "nabu-meeting-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(tmp.Name()); _ = tmp.Close() }()
	n, err := io.Copy(tmp, io.LimitReader(in.File, s.MeetingCfg.MaxBytes+1))
	if err != nil {
		return nil, err
	}
	if n > s.MeetingCfg.MaxBytes {
		return nil, apperr.TooLarge(ErrMeetingTooLarge, fmt.Sprintf("the recording is larger than %d MB", s.MeetingCfg.MaxBytes>>20)).
			With("maxBytes", s.MeetingCfg.MaxBytes)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	seconds := wavSeconds(tmp)
	if s.MeetingCfg.MaxMinutes > 0 && seconds > s.MeetingCfg.MaxMinutes*60 {
		return nil, apperr.Unprocessable(ErrMeetingTooLong, fmt.Sprintf("the recording is longer than %d minutes", s.MeetingCfg.MaxMinutes)).With("maxMinutes", s.MeetingCfg.MaxMinutes)
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	if over, err := s.OverBudget(ctx, uid); err != nil {
		return nil, err
	} else if over {
		return nil, apperr.Unprocessable("comm_budget", "the monthly limit of the memory is spent")
	}
	title := clipRunes(strings.Join(strings.Fields(in.Title), " "), MaxTitle)
	if title == "" {
		title = clipRunes(strings.TrimSuffix(filepath.Base(in.Filename), filepath.Ext(in.Filename)), MaxTitle)
	}
	if title == "" {
		title = "Meeting"
	}
	at := s.clock()
	if in.MeetingAt != nil {
		at = *in.MeetingAt
	}
	id := uuid.New()
	ext := strings.ToLower(filepath.Ext(in.Filename))
	if ext == "" {
		ext = ".bin"
	}
	mimeType := mime.TypeByExtension(ext)
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	audioPath := "meetings/" + id.String() + "/recording" + ext
	err = s.as(ctx, uid, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO comm_meetings (id, user_id, status, title, meeting_at, language, audio_path, audio_mime, audio_size)
			VALUES ($1,$2,'queued',$3,$4,$5,$6,$7,$8)`, id, uid, title, at, language, audioPath, mimeType, n)
		return err
	})
	if err != nil {
		return nil, err
	}
	if _, err := s.Space.Put(ctx, uid, audioPath, tmp, n, "agent"); err != nil {
		_ = s.as(ctx, uid, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `DELETE FROM comm_meetings WHERE user_id = $1 AND id = $2`, uid, id)
			return err
		})
		return nil, err // space_quota_exceeded comes from the space as it is
	}
	m, err := s.Meeting(ctx, uid, id)
	if err != nil {
		return nil, err
	}
	s.publish(ctx, events.CommChanged, uid)
	if s.Bus != nil {
		value, _ := json.Marshal(map[string]any{"meetingId": id})
		_ = s.Bus.Publish(ctx, kafka.TopicMemoryMeeting, uid.String(), value)
	}
	metrics.Meetings.WithLabelValues(MeetingQueued).Inc()
	return m, nil
}

// wavSeconds reads the duration of a WAV file; 0 when the format does not tell it.
func wavSeconds(f *os.File) int {
	var h [12]byte
	if _, err := io.ReadFull(f, h[:]); err != nil || string(h[0:4]) != "RIFF" || string(h[8:12]) != "WAVE" {
		return 0
	}
	var byteRate uint32
	var data uint32
	for {
		var ch [8]byte
		if _, err := io.ReadFull(f, ch[:]); err != nil {
			return 0
		}
		size := binary.LittleEndian.Uint32(ch[4:])
		switch string(ch[0:4]) {
		case "fmt ":
			buf := make([]byte, size)
			if _, err := io.ReadFull(f, buf); err != nil || len(buf) < 12 {
				return 0
			}
			byteRate = binary.LittleEndian.Uint32(buf[8:12])
		case "data":
			data = size
			if _, err := f.Seek(int64(size), io.SeekCurrent); err != nil {
				return 0
			}
		default:
			if _, err := f.Seek(int64(size+(size&1)), io.SeekCurrent); err != nil {
				return 0
			}
		}
		if data > 0 && byteRate > 0 {
			return int(data / byteRate)
		}
	}
}

// Meeting loads one recording of the user.
func (s *Service) Meeting(ctx context.Context, uid, id uuid.UUID) (*Meeting, error) {
	var m *Meeting
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		var err error
		m, err = scanMeeting(tx.QueryRow(ctx, `SELECT `+meetingCols+` FROM comm_meetings WHERE user_id = $1 AND id = $2`, uid, id))
		return err
	})
	if postgres.IsNoRows(err) {
		return nil, apperr.NotFound(ErrMeetingNotFound, "meeting not found")
	}
	if err != nil {
		return nil, err
	}
	m.Position = s.meetingPosition(ctx, uid, m)
	return m, nil
}

// meetingPosition is the place of a recording in the queue: how many await before it.
func (s *Service) meetingPosition(ctx context.Context, uid uuid.UUID, m *Meeting) int {
	if m.Status != MeetingQueued {
		return 0
	}
	var n int
	_ = s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT count(*) FROM comm_meetings WHERE status = 'queued'
			AND (priority > (SELECT priority FROM comm_meetings WHERE id = $1) OR (priority = (SELECT priority FROM comm_meetings WHERE id = $1)
			AND queued_at < (SELECT queued_at FROM comm_meetings WHERE id = $1)))`, m.ID).Scan(&n)
	})
	return n + 1
}

// Meetings lists the queue and the recent recordings (FTR.NAB.MEM-0003 R2). status is active or all.
func (s *Service) Meetings(ctx context.Context, uid uuid.UUID, status string) ([]Meeting, error) {
	cond := `status IN ('queued','transcribing','summarizing','failed')`
	if status == "all" || status == "" {
		cond = `TRUE`
	} else if status != "active" {
		return nil, apperr.BadRequest("invalid_status", "status is active or all")
	}
	out := []Meeting{}
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+meetingCols+` FROM comm_meetings WHERE user_id = $1 AND `+cond+`
			ORDER BY queued_at DESC LIMIT 50`, uid)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			m, err := scanMeeting(rows)
			if err != nil {
				return err
			}
			out = append(out, *m)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].Position = s.meetingPosition(ctx, uid, &out[i])
	}
	return out, nil
}

// Audio opens the recording for the player (FTR.NAB.MEM-0003 R2); the caller closes it.
func (s *Service) Audio(ctx context.Context, uid, id uuid.UUID) (io.ReadCloser, *space.File, string, error) {
	var path, mimeType string
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT audio_path, audio_mime FROM comm_meetings WHERE user_id = $1 AND id = $2`, uid, id).Scan(&path, &mimeType)
	})
	if postgres.IsNoRows(err) {
		return nil, nil, "", apperr.NotFound(ErrMeetingNotFound, "meeting not found")
	}
	if err != nil {
		return nil, nil, "", err
	}
	rc, f, err := s.Space.Open(ctx, uid, path)
	return rc, f, mimeType, err
}

// CancelMeeting stops a queued or running recording and removes its audio and transcript (FTR.NAB.MEM-0003 R2).
func (s *Service) CancelMeeting(ctx context.Context, uid, id uuid.UUID) error {
	var audio, transcript, job string
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `UPDATE comm_meetings SET status = 'cancelled', finished_at = now(), updated_at = now()
			WHERE user_id = $1 AND id = $2 AND status IN ('queued','transcribing','summarizing')
			RETURNING audio_path, COALESCE(transcript_path,''), COALESCE(asr_job,'')`,
			uid, id).Scan(&audio, &transcript, &job)
	})
	if postgres.IsNoRows(err) {
		return apperr.Conflict(ErrMeetingBusy, "the recording is not in the queue or being processed")
	}
	if err != nil {
		return err
	}
	// the recognition of the lane stops with the meeting instead of reading audio nobody waits for
	if job != "" && s.ASRBatch != nil {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := s.ASRBatch.CancelJob(cctx, job); err != nil {
			slog.WarnContext(ctx, "meeting: cancel job", "meeting", id, "err", err)
		}
		cancel()
	}
	if audio != "" {
		_ = s.Space.Delete(ctx, uid, audio)
	}
	if transcript != "" {
		_ = s.Space.Delete(ctx, uid, transcript)
	}
	s.publish(ctx, events.CommChanged, uid)
	return nil
}

// RetryMeeting queues a failed recording again; when its transcript is still alive only the summary is repeated
// (FTR.NAB.MEM-0003 R2, qa MET-Q-07).
func (s *Service) RetryMeeting(ctx context.Context, uid, id uuid.UUID) (*Meeting, error) {
	// Always `queued`: the worker takes a recording from the queue only, and it keeps the live transcript by itself
	// (RunMeeting) instead of recognising the audio again. A `summarizing` row was taken by nobody and waited for the
	// sweep of a stuck recording — two hours of nothing after «Повторить».
	var retried uuid.UUID
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `UPDATE comm_meetings SET status = 'queued', attempts = 0, error_class = NULL,
				error_text = NULL, available_at = now(), finished_at = NULL, updated_at = now()
			WHERE user_id = $1 AND id = $2 AND status = 'failed' RETURNING id`, uid, id).Scan(&retried)
	})
	if postgres.IsNoRows(err) {
		return nil, apperr.Conflict(ErrMeetingBusy, "only a failed recording can be repeated")
	}
	if err != nil {
		return nil, err
	}
	if s.Bus != nil {
		value, _ := json.Marshal(map[string]any{"meetingId": id})
		_ = s.Bus.Publish(ctx, kafka.TopicMemoryMeeting, uid.String(), value)
	}
	return s.Meeting(ctx, uid, id)
}

// ConfirmItem is one proposal the user confirmed (FTR.NAB.MEM-0003 R5): who owes — the user or the person. The
// direction subordinate is never sent by the client: the server derives it from the collection settings.
type ConfirmItem struct {
	ProposalIndex int        `json:"proposalIndex"`
	Text          string     `json:"text"`
	Owe           string     `json:"owe"` // mine | person
	PersonID      *uuid.UUID `json:"personId"`
	PersonName    string     `json:"personName"`
	Due           *Date      `json:"due"`
}

// ConfirmMeetingCommitments saves the confirmed proposals as commitments of the meeting (FTR.NAB.MEM-0003 R5).
func (s *Service) ConfirmMeetingCommitments(ctx context.Context, uid, id uuid.UUID, items []ConfirmItem) (*Meeting, error) {
	if len(items) == 0 {
		return s.Meeting(ctx, uid, id)
	}
	var subordinates []string
	var rawSubordinates string
	if err := s.Pool.QueryRow(ctx, `SELECT COALESCE(settings->'subordinates', '{}')::text FROM scheduled_tasks
		WHERE user_id = $1 AND kind = 'memory_collect'`, uid).Scan(&rawSubordinates); err == nil {
		var block struct {
			Enabled bool `json:"enabled"`
			People  []struct {
				Email string `json:"email"`
			} `json:"people"`
		}
		_ = json.Unmarshal([]byte(rawSubordinates), &block)
		if block.Enabled {
			for _, p := range block.People {
				if p.Email != "" {
					subordinates = append(subordinates, strings.ToLower(p.Email))
				}
			}
		}
	}
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		m, err := scanMeeting(tx.QueryRow(ctx, `SELECT `+meetingCols+` FROM comm_meetings WHERE user_id = $1 AND id = $2 FOR UPDATE`, uid, id))
		if postgres.IsNoRows(err) {
			return apperr.NotFound(ErrMeetingNotFound, "meeting not found")
		}
		if err != nil {
			return err
		}
		if m.NoteID == nil {
			return apperr.Conflict(ErrMeetingNotReady, "the meeting has no note yet")
		}
		for _, it := range items {
			if it.Owe != Mine && it.Owe != "person" {
				return apperr.Unprocessable("invalid_owe", "owe is mine or person").With("field", "owe")
			}
			text := clipRunes(masked(strings.TrimSpace(it.Text)), MaxText)
			if text == "" && it.ProposalIndex >= 0 && it.ProposalIndex < len(m.Proposals) {
				text = m.Proposals[it.ProposalIndex].Text
			}
			if text == "" {
				return apperr.Unprocessable("invalid_commitment", "the text is required")
			}
			person, email, err := s.confirmPerson(ctx, tx, uid, it)
			if err != nil {
				return err
			}
			direction := Theirs
			if it.Owe == Mine {
				direction = Mine
			} else if email != "" && containsFold(subordinates, email) {
				direction = Subordinate
			}
			var due *time.Time
			if it.Due != nil {
				due = &it.Due.Time
			}
			var cid uuid.UUID
			// the exact duplicate anywhere in the user's open commitments is returned, not created twice
			if person != nil {
				rows, err := tx.Query(ctx, `SELECT id, text FROM commitments WHERE user_id = $1 AND state = 'open' AND direction = $2 AND person_id = $3`, uid, direction, *person)
				if err != nil {
					return err
				}
				for rows.Next() {
					var c struct {
						id   uuid.UUID
						text string
					}
					if err := rows.Scan(&c.id, &c.text); err != nil {
						rows.Close()
						return err
					}
					if commitText(c.text) == commitText(text) {
						cid = c.id
					}
				}
				rows.Close()
				if err := rows.Err(); err != nil {
					return err
				}
			}
			if cid == uuid.Nil {
				// the moment of the recording is kept in the basis: the link of the commitment opens the audio there
				basis := ""
				if it.ProposalIndex >= 0 && it.ProposalIndex < len(m.Proposals) {
					basis = fmt.Sprintf("meeting:%d", m.Proposals[it.ProposalIndex].At)
				}
				err = tx.QueryRow(ctx, `INSERT INTO commitments (user_id, note_id, text, direction, person_id, due, origin, basis_message_id)
					VALUES ($1,$2,$3,$4,$5,$6,'meeting',NULLIF($7,'')) RETURNING id`, uid, *m.NoteID, text, direction, person, due, basis).Scan(&cid)
				if err != nil {
					return err
				}
			}
			if person != nil {
				// the note of the meeting names the confirmed person (FTR.NAB.MEM-0003 R6: the cleaner keeps a
				// person who is referenced by a commitment and a note)
				if err := tagNote(ctx, tx, uid, *m.NoteID, KindPerson, *person); err != nil {
					return err
				}
			}
			if it.ProposalIndex >= 0 && it.ProposalIndex < len(m.Proposals) {
				m.Proposals[it.ProposalIndex].Saved = true
			}
		}
		if err := refreshNotes(ctx, tx, uid, *m.NoteID); err != nil {
			return err
		}
		raw, _ := json.Marshal(m.Proposals)
		_, err = tx.Exec(ctx, `UPDATE comm_meetings SET proposals = $3, updated_at = now() WHERE user_id = $1 AND id = $2`, uid, id, raw)
		return err
	})
	if err != nil {
		return nil, err
	}
	s.publish(ctx, events.CommitmentsChanged, uid)
	s.publish(ctx, events.CommChanged, uid)
	return s.Meeting(ctx, uid, id)
}

func containsFold(list []string, v string) bool {
	for _, x := range list {
		if strings.EqualFold(x, v) {
			return true
		}
	}
	return false
}

// confirmPerson finds the person of a confirmed proposal by id, email or name; a name without an email creates a
// person without one (FTR.NAB.MEM-0003 R6).
func (s *Service) confirmPerson(ctx context.Context, tx pgx.Tx, uid uuid.UUID, it ConfirmItem) (*uuid.UUID, string, error) {
	if it.PersonID != nil {
		var email string
		err := tx.QueryRow(ctx, `SELECT COALESCE(email,'') FROM comm_people WHERE user_id = $1 AND id = $2`, uid, *it.PersonID).Scan(&email)
		if postgres.IsNoRows(err) {
			return nil, "", apperr.Unprocessable("invalid_person", "the person is not in the memory").With("field", "personId")
		}
		if err != nil {
			return nil, "", err
		}
		return it.PersonID, strings.ToLower(email), nil
	}
	if strings.Contains(it.PersonName, "@") {
		id, err := upsertPerson(ctx, tx, uid, it.PersonName, "")
		return &id, strings.ToLower(strings.TrimSpace(it.PersonName)), err
	}
	if strings.TrimSpace(it.PersonName) == "" {
		return nil, "", nil
	}
	id, err := upsertPersonNamed(ctx, tx, uid, it.PersonName)
	if err != nil {
		return nil, "", err
	}
	var email string
	_ = tx.QueryRow(ctx, `SELECT COALESCE(email,'') FROM comm_people WHERE user_id = $1 AND id = $2`, uid, id).Scan(&email)
	return &id, strings.ToLower(email), nil
}

// MeetingJob is the recording a worker took.
type MeetingJob struct {
	ID        uuid.UUID
	UserID    uuid.UUID
	Title     string
	MeetingAt time.Time
	Language  string
	AudioPath string
	AudioMime string
	AudioSize int64
	Attempts  int
}

// ClaimMeeting takes one queued recording for this worker (FTR.NAB.MEM-0003 tech §4.2). It is the maintenance: the
// queue of every user is one queue.
func (s *Service) ClaimMeeting(ctx context.Context) (*MeetingJob, error) {
	var j MeetingJob
	err := postgres.AsMaintenance(ctx, s.Pool, func(tx pgx.Tx) error {
		var id uuid.UUID
		err := tx.QueryRow(ctx, `UPDATE comm_meetings SET status = 'transcribing', started_at = now(), attempts = attempts + 1, updated_at = now()
			WHERE id = (SELECT id FROM comm_meetings WHERE status = 'queued' AND available_at <= now()
				ORDER BY priority DESC, queued_at FOR UPDATE SKIP LOCKED LIMIT 1)
			RETURNING id`).Scan(&id)
		if postgres.IsNoRows(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT id, user_id, title, meeting_at, language, audio_path, audio_mime, audio_size, attempts
			FROM comm_meetings WHERE id = $1`, id).Scan(&j.ID, &j.UserID, &j.Title, &j.MeetingAt, &j.Language, &j.AudioPath, &j.AudioMime, &j.AudioSize, &j.Attempts)
	})
	if err != nil {
		return nil, err
	}
	if j.ID == uuid.Nil {
		return nil, nil
	}
	return &j, nil
}

// RunMeeting transcribes and summarizes one recording (FTR.NAB.MEM-0003 tech §5). A cancelled recording is
// discarded; a failure returns the recording to the queue until the attempts run out.
func (s *Service) RunMeeting(ctx context.Context, j *MeetingJob) error {
	if !s.MeetingsAvailable() {
		return s.failMeeting(ctx, j, "model", errors.New("the recogniser or the model of the memory is not configured"))
	}
	settings, err := s.LoadSettings(ctx)
	if err != nil {
		return s.failMeeting(ctx, j, "model", err)
	}
	choice := settings.CompactChoice()
	if choice == nil {
		return s.failMeeting(ctx, j, "model", errors.New("the model of the memory is not set"))
	}
	// the transcript of a retried recording is still here: only the summary is repeated
	transcript := ""
	var transcriptPath string
	_ = s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT COALESCE(transcript_path,'') FROM comm_meetings WHERE id = $1 AND transcript_until > now()`, j.ID).Scan(&transcriptPath)
	})
	if transcriptPath != "" {
		if rc, _, err := s.Space.Open(ctx, j.UserID, transcriptPath); err == nil {
			raw, _ := io.ReadAll(io.LimitReader(rc, 64<<20))
			rc.Close()
			transcript = string(raw)
		}
	}
	if transcript == "" {
		started := time.Now()
		tr, err := s.recognize(ctx, j)
		// FTR.NAB.MEM-0003 R9: every recognition, successful or not, leaves a row in the audit
		switch {
		case errors.Is(err, asr.ErrJobCancelled):
			// the meeting was dropped while the model read it: nothing is saved, nothing failed
			s.auditRecognition(ctx, j, started, nil, "cancelled")
			return nil
		case err != nil:
			s.auditRecognition(ctx, j, started, nil, "asr")
			return s.failMeeting(ctx, j, "asr", err)
		case strings.TrimSpace(tr.Text) == "":
			s.auditRecognition(ctx, j, started, tr, "no_words")
		default:
			s.auditRecognition(ctx, j, started, tr, "")
		}
		if s.MeetingCfg.MaxMinutes > 0 && tr.Duration > float64(s.MeetingCfg.MaxMinutes*60) {
			return s.failMeeting(ctx, j, "asr", fmt.Errorf("the recording is longer than %d minutes", s.MeetingCfg.MaxMinutes))
		}
		transcript = tr.Text
		if tr.Duration > 0 {
			j.setDuration(ctx, s, int(tr.Duration))
		}
		if err := s.as(ctx, j.UserID, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE comm_meetings SET engine = NULLIF($2,''), model = NULLIF($3,''), updated_at = now() WHERE id = $1`, j.ID, tr.Engine, tr.Model)
			return err
		}); err != nil {
			slog.WarnContext(ctx, "meeting: engine", "meeting", j.ID, "err", err)
		}
		// the transcript is temporary: it lives until the summary is saved, or a day after a failure
		path := "meetings/" + j.ID.String() + "/transcript.txt"
		if _, err := s.Space.Put(ctx, j.UserID, path, strings.NewReader(transcript), int64(len(transcript)), "agent"); err == nil {
			_ = s.as(ctx, j.UserID, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `UPDATE comm_meetings SET transcript_path = $2, transcript_until = now() + $3::interval, status = 'summarizing', updated_at = now()
					WHERE id = $1`, j.ID, path, s.MeetingCfg.TranscriptTTL.String())
				return err
			})
		}
		if strings.TrimSpace(transcript) == "" {
			return s.failMeeting(ctx, j, "asr", errors.New("no words recognized"))
		}
	}
	// a cancelled recording is not saved even if the model has already answered
	var status string
	_ = s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT status FROM comm_meetings WHERE id = $1`, j.ID).Scan(&status)
	})
	if status == MeetingCancelled {
		return nil
	}
	_ = s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE comm_meetings SET status = 'summarizing', updated_at = now() WHERE id = $1 AND status = 'transcribing'`, j.ID)
		return err
	})
	result, cost, err := s.summarize(ctx, *choice, j, transcript)
	if err != nil {
		return s.failMeeting(ctx, j, "model", err)
	}
	// the status may have changed while the model wrote
	if err := s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT status FROM comm_meetings WHERE id = $1`, j.ID).Scan(&status)
	}); err != nil {
		return err
	}
	if status == MeetingCancelled {
		return nil
	}
	note, err := s.saveMeetingNote(ctx, j, result)
	if err != nil {
		return s.failMeeting(ctx, j, "model", err)
	}
	raw, _ := json.Marshal(result.Proposals)
	err = s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE comm_meetings SET status = 'ready', note_id = $2, title = $3, proposals = $4, cost_usd = $5,
			duration_seconds = COALESCE(duration_seconds, $6), finished_at = now(), transcript_path = NULL, transcript_until = NULL, updated_at = now()
			WHERE id = $1`, j.ID, note, clipRunes(strings.TrimSpace(result.Title), MaxTitle), raw, cost, result.DurationSeconds)
		return err
	})
	if err != nil {
		return err
	}
	if transcriptPath != "" {
		_ = s.Space.Delete(ctx, j.UserID, transcriptPath)
	}
	s.publish(ctx, events.CommChanged, j.UserID)
	s.publish(ctx, events.CommitmentsChanged, j.UserID)
	metrics.Meetings.WithLabelValues(MeetingReady).Inc()
	metrics.MeetingCost.Add(cost)
	return nil
}

// recognize runs a recording through the batch lane as a job (FTR.NAB.MEM-0003 tech §2): the audio goes
// to the recogniser once, then the worker asks how the recognition is going instead of holding a request
// for an hour. A job the recogniser forgot — it restarted — is submitted again with the same key, and the
// attempt in the key makes a retry of the meeting a new job.
func (s *Service) recognize(ctx context.Context, j *MeetingJob) (*asr.Transcript, error) {
	tctx, cancel := context.WithTimeout(ctx, s.MeetingCfg.ASRTimeout)
	defer cancel()
	key := fmt.Sprintf("%s/%d", j.ID, j.Attempts)
	cancelled := func(ctx context.Context) (bool, error) { return s.meetingCancelled(ctx, j) }

	for attempt := 0; ; attempt++ {
		job, err := s.submitMeeting(tctx, j, key)
		if err != nil {
			return nil, err
		}
		s.setJob(ctx, j, job.ID)
		tr, err := s.ASRBatch.WaitLong(tctx, job.ID, s.MeetingCfg.ASRPoll, cancelled)
		if errors.Is(err, asr.ErrJobUnknown) && attempt == 0 {
			// the recogniser restarted and forgot the job: the recording is still in the space
			continue
		}
		return tr, err
	}
}

// submitMeeting opens the audio of the meeting and hands it to the recogniser.
func (s *Service) submitMeeting(ctx context.Context, j *MeetingJob, key string) (*asr.Job, error) {
	rc, f, err := s.Space.Open(ctx, j.UserID, j.AudioPath)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return s.ASRBatch.SubmitLong(ctx, rc, filepath.Base(f.Path), j.Language, key)
}

// setJob remembers the job of the recording: the api cancels it when the user drops the meeting.
func (s *Service) setJob(ctx context.Context, j *MeetingJob, id string) {
	if err := s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx,
			`UPDATE comm_meetings SET asr_job = $2, asr_job_at = now(), updated_at = now() WHERE id = $1`,
			j.ID, id)
		return err
	}); err != nil {
		slog.WarnContext(ctx, "meeting: job", "meeting", j.ID, "err", err)
	}
}

// meetingCancelled tells the wait that the user dropped the meeting: the recognition dies with it.
func (s *Service) meetingCancelled(ctx context.Context, j *MeetingJob) (bool, error) {
	var status string
	if err := s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT status FROM comm_meetings WHERE id = $1`, j.ID).Scan(&status)
	}); err != nil {
		if postgres.IsNoRows(err) {
			return true, nil // the meeting is gone: nothing to save
		}
		return false, err
	}
	return status == MeetingCancelled, nil
}

func (j *MeetingJob) setDuration(ctx context.Context, s *Service, seconds int) {
	_ = s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE comm_meetings SET duration_seconds = $2, updated_at = now() WHERE id = $1`, j.ID, seconds)
		return err
	})
}

// failMeeting returns the recording to the queue with a backoff, or fails it when the attempts are spent.
func (s *Service) failMeeting(ctx context.Context, j *MeetingJob, class string, cause error) error {
	slog.WarnContext(ctx, "meeting failed", "meeting", j.ID, "class", class, "err", cause)
	text := cause.Error()
	if len(text) > 500 {
		text = text[:500]
	}
	retries := s.MeetingCfg.Retries
	if retries <= 0 {
		retries = 3
	}
	err := s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		if j.Attempts >= retries {
			_, err := tx.Exec(ctx, `UPDATE comm_meetings SET status = 'failed', error_class = $2, error_text = $3, finished_at = now(), updated_at = now() WHERE id = $1`, j.ID, class, text)
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE comm_meetings SET status = 'queued', error_class = $2, error_text = $3,
			available_at = now() + make_interval(secs => $4), updated_at = now() WHERE id = $1`, j.ID, class, text, 60*j.Attempts)
		return err
	})
	if err != nil {
		return err
	}
	if j.Attempts >= retries {
		metrics.Meetings.WithLabelValues(MeetingFailed).Inc()
	}
	return cause
}

// MeetingResult is the JSON of the model over a transcript.
type MeetingResult struct {
	Title       string     `json:"title"`
	Summary     string     `json:"summary"`
	Topics      []string   `json:"topics"`
	People      []PersonIn `json:"people"`
	Commitments []struct {
		Text        string `json:"text"`
		Direction   string `json:"direction"`
		PersonName  string `json:"personName"`
		PersonEmail string `json:"personEmail"`
		Due         string `json:"due"`
		At          int    `json:"at"`
	} `json:"commitments"`
	DurationSeconds int        `json:"-"`
	Proposals       []Proposal `json:"-"`
}

const meetingSystem = `You summarize a recording of a meeting for the memory of communications of its owner. Answer with JSON only, no prose and no code fences: {"title":"...","summary":"...","topics":["..."],"people":[{"name":"...","email":"..."}],"commitments":[{"text":"...","direction":"mine|theirs|subordinate","personName":"...","personEmail":"...","due":"YYYY-MM-DD","at":0}]}.
The summary is what was discussed, what was decided and what stays open, up to 4000 characters, in the language of the meeting. Topics: 0 to 5 short subjects. People: those named in the meeting, an email only when the transcript gives one. Commitments: a promise or a request with a clear action, who owes what; direction is mine when the owner of the memory owes it, theirs when someone owes the owner, subordinate when the owner's subordinate owes it; personName is the other side, at is the second of the recording. Do not invent names, dates or emails. Never copy passwords, keys or tokens into the summary or a commitment.`

// summarize asks the model of the memory for the summary; a long transcript is cut into parts with an overlap and
// the parts are summarized once more (FTR.NAB.MEM-0003 tech §5.3).
func (s *Service) summarize(ctx context.Context, ch Choice, j *MeetingJob, transcript string) (*MeetingResult, float64, error) {
	limit := s.MeetingCfg.SummaryChars
	if limit <= 0 {
		limit = 60000
	}
	text := transcript
	var cost float64
	if len([]rune(transcript)) > limit {
		parts := chunkRunes(transcript, 40000, 1000)
		var summaries []string
		for i, part := range parts {
			user := fmt.Sprintf("Part %d of %d of the transcript of the meeting %q.\n\n%s", i+1, len(parts), j.Title, part)
			out, c, err := s.Complete(ctx, ch, meetingSystem, user)
			if err != nil {
				return nil, cost, err
			}
			cost += c
			summaries = append(summaries, out)
		}
		text = strings.Join(summaries, "\n\n")
	}
	user := fmt.Sprintf("The meeting %q of %s. The transcript with timestamps:\n\n%s", j.Title, j.MeetingAt.Format(time.RFC3339), text)
	out, c, err := s.Complete(ctx, ch, meetingSystem, user)
	if err != nil {
		return nil, cost, err
	}
	cost += c
	result, err := parseMeetingResult(out)
	if err != nil {
		return nil, cost, err
	}
	result.DurationSeconds = j.duration(ctx, s)
	return result, cost, nil
}

func (j *MeetingJob) duration(ctx context.Context, s *Service) int {
	var d int
	_ = s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT COALESCE(duration_seconds,0) FROM comm_meetings WHERE id = $1`, j.ID).Scan(&d)
	})
	return d
}

// parseMeetingResult reads the JSON of the model, accepting a code fence around it.
func parseMeetingResult(raw string) (*MeetingResult, error) {
	raw = strings.TrimSpace(raw)
	if i := strings.Index(raw, "{"); i > 0 {
		raw = raw[i:]
	}
	if i := strings.LastIndex(raw, "}"); i >= 0 && i < len(raw)-1 {
		raw = raw[:i+1]
	}
	var r MeetingResult
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		return nil, fmt.Errorf("the model did not answer with JSON: %w", err)
	}
	r.Summary = clipRunes(strings.TrimSpace(r.Summary), MaxSummary)
	if r.Title == "" {
		r.Title = "Meeting"
	}
	r.Proposals = []Proposal{}
	for _, c := range r.Commitments {
		owe := "person"
		if c.Direction == Mine {
			owe = Mine
		}
		p := Proposal{Index: len(r.Proposals), Text: clipRunes(masked(strings.TrimSpace(c.Text)), MaxText), Owe: owe,
			PersonName: strings.TrimSpace(c.PersonName), PersonEmail: strings.ToLower(strings.TrimSpace(c.PersonEmail)), At: c.At,
			Subordinate: c.Direction == Subordinate}
		if p.Text == "" {
			continue
		}
		if c.Due != "" {
			if d, err := ParseDate(c.Due); err == nil {
				p.Due = d.Format(dateLayout)
			}
		}
		r.Proposals = append(r.Proposals, p)
	}
	r.Commitments = nil
	return &r, nil
}

// chunkRunes cuts a text into parts of size runes with an overlap.
func chunkRunes(s string, size, overlap int) []string {
	r := []rune(s)
	if len(r) <= size {
		return []string{s}
	}
	var out []string
	for i := 0; i < len(r); i += size - overlap {
		end := min(i+size, len(r))
		out = append(out, string(r[i:end]))
		if end == len(r) {
			break
		}
	}
	return out
}

// saveMeetingNote writes the note of the meeting with its people and topics (FTR.NAB.MEM-0003 R4).
func (s *Service) saveMeetingNote(ctx context.Context, j *MeetingJob, r *MeetingResult) (uuid.UUID, error) {
	note := uuid.New()
	at := j.MeetingAt
	last := at.Add(time.Duration(r.DurationSeconds) * time.Second)
	err := s.as(ctx, j.UserID, func(tx pgx.Tx) error {
		var exists bool
		// `item_id` and `thread_key` take one value in two types: a parameter of Postgres has one type, and
		// `$2` used bare and as `$2::text` is `42P08` (v0.3.40 failed every meeting here).
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM comm_notes WHERE user_id = $1 AND item_id = $2 AND source = 'meeting' AND thread_key = $3 AND day_key = '')`,
			j.UserID, j.ID, j.ID.String()).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return tx.QueryRow(ctx, `SELECT id FROM comm_notes WHERE user_id = $1 AND item_id = $2 AND source = 'meeting' AND thread_key = $3 AND day_key = ''`,
				j.UserID, j.ID, j.ID.String()).Scan(&note)
		}
		_, err := tx.Exec(ctx, `INSERT INTO comm_notes (id, user_id, item_id, source, thread_key, day_key, title, summary, level,
			period_from, period_to, days, chars_in, first_at, last_at, message_count, time_precision)
			VALUES ($1,$2,$3,'meeting',$4,'',$5,$6,'meeting',$7,$7,1,$8,$9,$10,0,'minute')`,
			note, j.UserID, j.ID, j.ID.String(), r.Title, r.Summary, at, len([]rune(r.Summary)), at, last)
		if err != nil {
			return err
		}
		// the record counts in the counters of the memory; a repeated summary of the same meeting does not
		if _, err := tx.Exec(ctx, `UPDATE comm_settings SET notes_count = notes_count + 1 WHERE user_id = $1`, j.UserID); err != nil {
			return err
		}
		for _, p := range r.People {
			var pid uuid.UUID
			if p.Email != "" {
				pid, err = upsertPerson(ctx, tx, j.UserID, p.Email, p.Name)
			} else if p.Name != "" {
				pid, err = upsertPersonNamed(ctx, tx, j.UserID, p.Name)
			}
			if err != nil {
				return err
			}
			if pid != uuid.Nil {
				if err := tagNote(ctx, tx, j.UserID, note, KindPerson, pid); err != nil {
					return err
				}
			}
		}
		keys, err := loadTopicKeys(ctx, tx, j.UserID)
		if err != nil {
			return err
		}
		for _, name := range r.Topics[:min(len(r.Topics), MaxTopics)] {
			tid, err := upsertTopic(ctx, tx, j.UserID, name, keys)
			if err != nil {
				return err
			}
			if err := tagNote(ctx, tx, j.UserID, note, KindTopic, tid); err != nil {
				return err
			}
		}
		return refreshNotes(ctx, tx, j.UserID, note)
	})
	if err != nil {
		return uuid.Nil, err
	}
	return note, nil
}

// SweepMeetings is the housekeeping of the queue (FTR.NAB.MEM-0003 tech §4.2): it wakes the queued recordings that
// no message reached, returns the stuck ones to the queue and drops the transcripts that outlived the failure.
func (s *Service) SweepMeetings(ctx context.Context) error {
	type wake struct{ uid, id uuid.UUID }
	type expired struct {
		uid  uuid.UUID
		path string
	}
	var list []wake
	var gone []expired
	var orphan []string
	stuck := s.MeetingCfg.ASRTimeout + 10*time.Minute
	err := postgres.AsMaintenance(ctx, s.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT user_id, id FROM comm_meetings WHERE status = 'queued' AND queued_at < now() - interval '1 minute' LIMIT 100`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var w wake
			if err := rows.Scan(&w.uid, &w.id); err != nil {
				rows.Close()
				return err
			}
			list = append(list, w)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		// a recording stuck longer than the limit of its job loses that job: the lane must not read audio
		// that nobody waits for (tech §2)
		rows, err = tx.Query(ctx, `SELECT COALESCE(asr_job,'') FROM comm_meetings
			WHERE status IN ('transcribing','summarizing') AND updated_at < now() - $1::interval`, stuck.String())
		if err != nil {
			return err
		}
		for rows.Next() {
			var job string
			if err := rows.Scan(&job); err != nil {
				rows.Close()
				return err
			}
			if job != "" {
				orphan = append(orphan, job)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE comm_meetings SET status = 'queued', available_at = now(), asr_job = NULL,
			asr_job_at = NULL, updated_at = now()
			WHERE status IN ('transcribing','summarizing') AND updated_at < now() - $1::interval`, stuck.String()); err != nil {
			return err
		}
		rows, err = tx.Query(ctx, `SELECT user_id, transcript_path FROM comm_meetings WHERE transcript_path IS NOT NULL AND transcript_until < now()`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var e expired
			if err := rows.Scan(&e.uid, &e.path); err != nil {
				rows.Close()
				return err
			}
			gone = append(gone, e)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE comm_meetings SET transcript_path = NULL, transcript_until = NULL, updated_at = now()
			WHERE transcript_path IS NOT NULL AND transcript_until < now()`)
		return err
	})
	if err != nil {
		return err
	}
	for _, e := range gone {
		_ = s.Space.Delete(ctx, e.uid, e.path)
	}
	if len(orphan) > 0 && s.ASRBatch != nil {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		for _, job := range orphan {
			if err := s.ASRBatch.CancelJob(cctx, job); err != nil {
				slog.WarnContext(ctx, "meeting: cancel orphan job", "job", job, "err", err)
			}
		}
		cancel()
	}
	if s.Bus != nil {
		for _, w := range list {
			value, _ := json.Marshal(map[string]any{"meetingId": w.id})
			_ = s.Bus.Publish(ctx, kafka.TopicMemoryMeeting, w.uid.String(), value)
		}
	}
	return nil
}

// DeleteMeetingAudio removes the audio of a note that goes (FTR.NAB.MEM-0003 R7); a note deleted by the user or by
// the retention takes its recording with it.
func (s *Service) DeleteMeetingAudio(ctx context.Context, uid uuid.UUID, meetingID uuid.UUID) {
	var audio, transcript string
	err := s.as(ctx, uid, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT audio_path, COALESCE(transcript_path,'') FROM comm_meetings WHERE user_id = $1 AND id = $2`, uid, meetingID).
			Scan(&audio, &transcript); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM comm_meetings WHERE user_id = $1 AND id = $2`, uid, meetingID)
		return err
	})
	if err != nil {
		return
	}
	if s.Space != nil {
		if audio != "" {
			_ = s.Space.Delete(ctx, uid, audio)
		}
		if transcript != "" {
			_ = s.Space.Delete(ctx, uid, transcript)
		}
	}
}

// auditRecognition writes the row of a meeting recognition to the audit (FTR.NAB.MEM-0003 R9): the lane, the
// engine, the model and the length of the tape, never the text and never the audio. class is empty on success.
func (s *Service) auditRecognition(ctx context.Context, j *MeetingJob, started time.Time, tr *asr.Transcript, class string) {
	if s.Ledger == nil {
		return
	}
	e := ledger.Entry{AgentKind: "service", Agent: "nabu-asr", UserID: &j.UserID, Channel: "task:meeting",
		Tool: "memory.meeting", Result: "ok"}
	args := map[string]any{"lane": "batch", "meeting": j.ID, "seconds": time.Since(started).Seconds()}
	if tr != nil {
		args["engine"], args["model"], args["audioSeconds"] = tr.Engine, tr.Model, tr.Duration
	}
	if class != "" {
		e.Result, e.Error = "error", &class
	}
	b, _ := json.Marshal(args)
	s.Ledger.Audit(ctx, e, string(b), nil)
}
