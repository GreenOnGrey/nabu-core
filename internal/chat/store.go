// Package chat is the conversation layer of personal agents
// (FTR.NAB.CMN-0001 R3–R6, R9–R10, R22, R30; tech §3.1–3.2, §5): the main
// conversation shared by every channel, topics, messages with channel marks
// and tool steps, attachments. A message from any channel is stored and put on
// nabu.inbound; the worker's turn engine (engine.go) answers it.
package chat

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

// Conversation is the main conversation or a topic.
type Conversation struct {
	ID            uuid.UUID  `json:"id"`
	Kind          string     `json:"kind"` // main | topic
	Title         *string    `json:"title"`
	LastMessageAt *time.Time `json:"lastMessageAt"`
	ArchivedAt    *time.Time `json:"archivedAt"`
	CreatedAt     time.Time  `json:"createdAt"`
	// FTR.NAB.CMN-0002 tech §3: mail topics.
	Source      string     `json:"source"` // chat | email | group
	ProjectID   *uuid.UUID `json:"projectId,omitempty"`
	UnreadCount int        `json:"unreadCount"`
	// WritesRequireConfirmation: tools that change data wait for the user (R9).
	WritesRequireConfirmation bool `json:"writesRequireConfirmation"`
	userID                    uuid.UUID
}

// ToolStep is a step of the agent's work with a tool (R30).
type ToolStep struct {
	ID      string `json:"id"`
	Server  string `json:"server"`
	Tool    string `json:"tool"`
	Summary string `json:"summary"`
	Status  string `json:"status"` // running | done | error
	// Subagents are the tasks of a call of the tool subagent (FTR.NAB.CMN-0009 R8, tech §3).
	Subagents []SubagentTask `json:"subagents,omitempty"`
}

// SubagentTask is a task of a subagent call as the answer keeps it: the
// result only to its first 2000 characters, for the person.
type SubagentTask struct {
	Task        int    `json:"task"`
	Description string `json:"description"`
	State       string `json:"state"` // running | done | failed | timeout | aborted
	Tools       int    `json:"tools"`
	Error       string `json:"error,omitempty"`
	Result      string `json:"result,omitempty"`
}

// Attachment is a file of a message.
type Attachment struct {
	ID       uuid.UUID `json:"id"`
	FileName string    `json:"fileName"`
	MimeType string    `json:"mimeType"`
	Size     int64     `json:"size"`
}

// Message is a message of a conversation.
type Message struct {
	ID             uuid.UUID       `json:"id"`
	ConversationID uuid.UUID       `json:"conversationId"`
	Role           string          `json:"role"`
	Text           string          `json:"text"`
	Channel        string          `json:"channel"`
	Status         string          `json:"status"`
	Attachments    []Attachment    `json:"attachments"`
	ToolSteps      []ToolStep      `json:"toolSteps"`
	Context        json.RawMessage `json:"context,omitempty"`
	// Card is the structured part of a message the web chat draws instead of
	// the text: the digest of commitments (FTR.NAB.CMN-0003 tech §3.5).
	Card json.RawMessage `json:"card,omitempty"`
	// Event is an event of the conversation shown as a divider (role
	// "event"): a reset, a compaction, a change of the model
	// (FTR.NAB.CHAT-0001 R1, R2, R16).
	Event json.RawMessage `json:"event,omitempty"`
	// Skill is the skill the user called with the message (R5).
	Skill *string `json:"skill"`
	// Voice: the text was recognized from a voice message (R21).
	Voice bool `json:"voice,omitempty"`
	// ClientName and Payload belong to a notice of a product (role
	// "notice", FTR.NAB.CHAT-0002 R2): the service client that wrote it and
	// the data the product draws.
	ClientName *string         `json:"clientName,omitempty"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	Model      *string         `json:"model"`
	ErrorClass *string         `json:"errorClass"`
	ErrorText  *string         `json:"errorText"`
	Retryable  bool            `json:"retryable,omitempty"`
	ReplyTo    *uuid.UUID      `json:"replyTo"`
	CreatedAt  time.Time       `json:"createdAt"`
	// Queued: a user message waits for its answer behind the answer being
	// written (FTR.NAB.CHAT-0004 R1, tech §2).
	Queued bool `json:"queued,omitempty"`
}

// Store is the conversation repository.
type Store struct{ Pool *pgxpool.Pool }

const convCols = `id, user_id, kind, title, last_message_at, archived_at, created_at, source, project_id, unread_count, writes_require_confirmation`

func scanConv(row pgx.Row) (*Conversation, error) {
	var c Conversation
	err := row.Scan(&c.ID, &c.userID, &c.Kind, &c.Title, &c.LastMessageAt, &c.ArchivedAt, &c.CreatedAt, &c.Source, &c.ProjectID, &c.UnreadCount, &c.WritesRequireConfirmation)
	return &c, err
}

// Main returns the main conversation of a user.
func (s *Store) Main(ctx context.Context, uid uuid.UUID) (*Conversation, error) {
	c, err := scanConv(s.Pool.QueryRow(ctx, `SELECT `+convCols+` FROM conversations WHERE user_id = $1 AND kind = 'main' AND deleted_at IS NULL`, uid))
	if postgres.IsNoRows(err) {
		if _, err := s.Pool.Exec(ctx, `INSERT INTO conversations (user_id, kind) VALUES ($1,'main') ON CONFLICT DO NOTHING`, uid); err != nil {
			return nil, err
		}
		return s.Main(ctx, uid)
	}
	return c, err
}

// Get loads a conversation of the user.
func (s *Store) Get(ctx context.Context, uid, id uuid.UUID) (*Conversation, error) {
	c, err := scanConv(s.Pool.QueryRow(ctx, `SELECT `+convCols+` FROM conversations WHERE id = $1 AND user_id = $2 AND kind <> 'task' AND deleted_at IS NULL`, id, uid))
	if postgres.IsNoRows(err) {
		return nil, apperr.NotFound("not_found", "conversation not found")
	}
	return c, err
}

// GetIncludingTask loads a conversation including hidden task conversations.
// Used only by the internal plugin chat bridge (FTR.NAB.DSH-0002): public
// routes keep using Get and never see task conversations.
func (s *Store) GetIncludingTask(ctx context.Context, uid, id uuid.UUID) (*Conversation, error) {
	c, err := scanConv(s.Pool.QueryRow(ctx, `SELECT `+convCols+` FROM conversations WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL`, id, uid))
	if postgres.IsNoRows(err) {
		return nil, apperr.NotFound("not_found", "conversation not found")
	}
	return c, err
}

// List lists the main conversation and the topics (archived or active).
func (s *Store) List(ctx context.Context, uid uuid.UUID, archived bool) ([]Conversation, error) {
	if _, err := s.Main(ctx, uid); err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+convCols+` FROM conversations WHERE user_id = $1 AND kind IN ('main','topic') AND deleted_at IS NULL
		AND (kind = 'main' AND NOT $2 OR kind = 'topic' AND (archived_at IS NOT NULL) = $2)
		ORDER BY kind = 'main' DESC, COALESCE(last_message_at, created_at) DESC`, uid, archived)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Conversation{}
	for rows.Next() {
		c, err := scanConv(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *c)
	}
	return out, rows.Err()
}

// CreateKindConversation creates a conversation of an internal kind (task is
// hidden from the user's topic list; FTR.NAB.DSH-0002 plugin runs/chat).
func (s *Store) CreateKindConversation(ctx context.Context, uid uuid.UUID, kind, title string) (*Conversation, error) {
	if kind != "task" {
		return nil, apperr.Unprocessable("invalid_kind", "unsupported conversation kind")
	}
	return scanConv(s.Pool.QueryRow(ctx, `INSERT INTO conversations (user_id, kind, title) VALUES ($1,$2,$3) RETURNING `+convCols, uid, kind, title))
}

// AnswerFor returns the assistant answer of a user message (or nil while none
// has been created yet).
func (s *Store) AnswerFor(ctx context.Context, userMsgID uuid.UUID) (*Message, error) {
	m, err := scanMsg(s.Pool.QueryRow(ctx, `SELECT `+msgCols+` FROM messages m JOIN conversations c ON c.id = m.conversation_id AND c.deleted_at IS NULL
		WHERE m.reply_to=$1 AND m.role='assistant' ORDER BY m.created_at DESC LIMIT 1`, userMsgID))
	if err != nil {
		if postgres.IsNoRows(err) {
			return nil, nil
		}
		return nil, err
	}
	return m, nil
}

// CreateTopic creates a topic (R5).
func (s *Store) CreateTopic(ctx context.Context, uid uuid.UUID, title string) (*Conversation, error) {
	return s.CreateProjectTopic(ctx, uid, title, nil)
}

// CreateProjectTopic creates a topic bound to a project of the user (FTR.NAB.PRJ-0001 R4).
func (s *Store) CreateProjectTopic(ctx context.Context, uid uuid.UUID, title string, projectID *uuid.UUID) (*Conversation, error) {
	return scanConv(s.Pool.QueryRow(ctx, `INSERT INTO conversations (user_id, kind, title, project_id) VALUES ($1,'topic',$2,$3) RETURNING `+convCols, uid, title, projectID))
}

// Patch renames or archives a topic; the main conversation is never archived.
func (s *Store) Patch(ctx context.Context, uid, id uuid.UUID, title *string, archived *bool) (*Conversation, error) {
	c, err := s.Get(ctx, uid, id)
	if err != nil {
		return nil, err
	}
	if c.Kind == "main" && (archived != nil && *archived) {
		return nil, apperr.Conflict("main_not_archivable", "the main conversation cannot be archived")
	}
	_, err = s.Pool.Exec(ctx, `UPDATE conversations SET title = COALESCE($3, title),
		archived_at = CASE WHEN $4::boolean IS NULL THEN archived_at WHEN $4 THEN COALESCE(archived_at, now()) ELSE NULL END
		WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL`, id, uid, title, archived)
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, uid, id)
}

// DeleteArchived soft-deletes an archived topic of the user
// (FTR.NAB.CMN-0001 R5). The main conversation and active topics stay.
func (s *Store) DeleteArchived(ctx context.Context, uid, id uuid.UUID) (*Conversation, error) {
	c, err := s.Get(ctx, uid, id)
	if err != nil {
		return nil, err
	}
	if c.Kind == "main" {
		return nil, apperr.Conflict("main_not_deletable", "the main conversation cannot be deleted")
	}
	if c.ArchivedAt == nil {
		return nil, apperr.Conflict("conversation_not_archived", "only an archived topic can be deleted")
	}
	return s.softDeleteConversation(ctx, apperr.NotFound("not_found", "conversation not found"),
		`UPDATE conversations SET deleted_at = now()
		WHERE id = $1 AND user_id = $2 AND kind = 'topic' AND archived_at IS NOT NULL AND deleted_at IS NULL
		RETURNING `+convCols, id, uid)
}

// DeleteProjectTopic soft-deletes a topic of a project (FTR.NAB.PRJ-0001 R4).
func (s *Store) DeleteProjectTopic(ctx context.Context, uid, pid, tid uuid.UUID) (*Conversation, error) {
	return s.softDeleteConversation(ctx, apperr.NotFound("project_topic_not_found", "topic not found"),
		`UPDATE conversations SET deleted_at = now()
		WHERE id = $1 AND user_id = $2 AND project_id = $3 AND kind = 'topic' AND deleted_at IS NULL
		RETURNING `+convCols, tid, uid, pid)
}

func (s *Store) softDeleteConversation(ctx context.Context, notFound error, query string, args ...any) (*Conversation, error) {
	var c *Conversation
	err := postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		var err error
		c, err = scanConv(tx.QueryRow(ctx, query, args...))
		if postgres.IsNoRows(err) {
			return notFound
		}
		if err != nil {
			return err
		}
		return stopDeletedConversation(ctx, tx, c.ID)
	})
	if err != nil {
		return nil, err
	}
	return c, nil
}

// stopDeletedConversation stops the answer being written and drops the turns
// of a conversation that is no longer visible (FTR.NAB.CMN-0001 R5).
func stopDeletedConversation(ctx context.Context, tx pgx.Tx, conv uuid.UUID) error {
	if _, err := tx.Exec(ctx, `UPDATE messages SET stop_requested_at = COALESCE(stop_requested_at, now())
		WHERE conversation_id = $1 AND role = 'assistant' AND status IN ('pending','streaming')`, conv); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE messages SET queue = 'cancelled'
		WHERE conversation_id = $1 AND role = 'user' AND queue = 'waiting'`, conv); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM agent_queue WHERE conversation_id = $1`, conv)
	return err
}

// Read resets the unread counter of a conversation (UI-04).
func (s *Store) Read(ctx context.Context, uid, id uuid.UUID) error {
	_, err := s.Pool.Exec(ctx, `UPDATE conversations SET unread_count = 0 WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL`, id, uid)
	return err
}

// Source is the source of a conversation: chat, email or group.
func (s *Store) Source(ctx context.Context, id uuid.UUID) string {
	var src string
	_ = s.Pool.QueryRow(ctx, `SELECT source FROM conversations WHERE id = $1 AND deleted_at IS NULL`, id).Scan(&src)
	return src
}

// ArchiveIdle archives topics without activity (R5: 14 days, CONV-06).
func (s *Store) ArchiveIdle(ctx context.Context, after time.Duration) ([]uuid.UUID, error) {
	rows, err := s.Pool.Query(ctx, `UPDATE conversations SET archived_at = now() WHERE kind = 'topic' AND archived_at IS NULL AND deleted_at IS NULL
		AND COALESCE(last_message_at, created_at) < now() - make_interval(secs => $1) RETURNING user_id`, after.Seconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []uuid.UUID
	for rows.Next() {
		var u uuid.UUID
		if rows.Scan(&u) == nil {
			out = append(out, u)
		}
	}
	return out, rows.Err()
}

// waitingCond is a message waiting in the queue of its conversation, on the
// alias m; one waiting for longer than a day is not counted (FTR.NAB.CHAT-0004 R4).
const waitingCond = `queue = 'waiting' AND m.created_at > now() - interval '24 hours'`

const msgCols = `m.id, m.conversation_id, m.role, m.text, m.channel, m.status, m.attachments, m.tool_steps, m.context, m.model,
	m.error_class, m.error_text, m.reply_to, m.created_at, m.card, m.event, m.skill, m.voice,
	(SELECT sc.name FROM service_clients sc WHERE sc.id = m.client_id), m.payload,
	COALESCE(m.` + waitingCond + `, false)`

func scanMsg(row pgx.Row) (*Message, error) {
	var m Message
	var atts, steps, ctxb, card, ev, payload []byte
	if err := row.Scan(&m.ID, &m.ConversationID, &m.Role, &m.Text, &m.Channel, &m.Status, &atts, &steps, &ctxb, &m.Model,
		&m.ErrorClass, &m.ErrorText, &m.ReplyTo, &m.CreatedAt, &card, &ev, &m.Skill, &m.Voice, &m.ClientName, &payload, &m.Queued); err != nil {
		return nil, err
	}
	if len(payload) > 0 {
		m.Payload = payload
	}
	if len(card) > 0 {
		m.Card = card
	}
	if len(ev) > 0 {
		m.Event = ev
	}
	_ = json.Unmarshal(atts, &m.Attachments)
	_ = json.Unmarshal(steps, &m.ToolSteps)
	if len(ctxb) > 0 {
		m.Context = ctxb
	}
	if m.Attachments == nil {
		m.Attachments = []Attachment{}
	}
	if m.ToolSteps == nil {
		m.ToolSteps = []ToolStep{}
	}
	return &m, nil
}

// Messages lists messages, newest page first (the client reverses).
func (s *Store) Messages(ctx context.Context, conv uuid.UUID, page httpx.Page) (httpx.List[Message], error) {
	args := []any{conv, page.Limit + 1}
	cond := ""
	if page.Cursor != nil {
		cond = ` AND (m.created_at, m.id) < ($3, $4)`
		args = append(args, page.Cursor.T, page.Cursor.ID)
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+msgCols+` FROM messages m
		JOIN conversations c ON c.id = m.conversation_id AND c.deleted_at IS NULL
		WHERE m.conversation_id = $1 AND m.queue IS DISTINCT FROM 'cancelled'`+cond+
		` ORDER BY m.created_at DESC, m.id DESC LIMIT $2`, args...)
	if err != nil {
		return httpx.List[Message]{}, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		m, err := scanMsg(rows)
		if err != nil {
			return httpx.List[Message]{}, err
		}
		out = append(out, *m)
	}
	return httpx.NewList(out, page.Limit, func(m Message) (time.Time, string) { return m.CreatedAt, m.ID.String() }), rows.Err()
}

// Message loads a message of the user.
func (s *Store) Message(ctx context.Context, uid, id uuid.UUID) (*Message, error) {
	m, err := scanMsg(s.Pool.QueryRow(ctx, `SELECT `+msgCols+` FROM messages m JOIN conversations c ON c.id = m.conversation_id
		WHERE m.id = $1 AND c.user_id = $2 AND c.deleted_at IS NULL`, id, uid))
	if postgres.IsNoRows(err) {
		return nil, apperr.NotFound("not_found", "message not found")
	}
	return m, err
}

// AddUser stores a user message.
func (s *Store) AddUser(ctx context.Context, conv uuid.UUID, text, channel string, atts []Attachment, msgCtx json.RawMessage) (*Message, error) {
	return s.AddUserMessage(ctx, conv, UserMessage{Text: text, Channel: channel, Attachments: atts, Context: msgCtx})
}

// UserMessage is a user message to store.
type UserMessage struct {
	Text, Channel string
	Attachments   []Attachment
	Context       json.RawMessage
	Skill         string // FTR.NAB.CHAT-0001 R5
	Voice         bool   // R21
}

// AddUserMessage stores a user message with its skill and voice mark.
func (s *Store) AddUserMessage(ctx context.Context, conv uuid.UUID, u UserMessage) (*Message, error) {
	m, _, err := s.AddQueued(ctx, conv, u, 0)
	return m, err
}

// AddQueued stores a user message behind the queue of the conversation
// (FTR.NAB.CHAT-0004 R1, R4): queued reports an answer being written or
// messages waiting before it. With max > 0 a full queue refuses the message
// (queue_full); the row of the conversation is locked, so parallel messages
// do not pass the limit together.
func (s *Store) AddQueued(ctx context.Context, conv uuid.UUID, u UserMessage, max int) (m *Message, queued bool, err error) {
	ab, _ := json.Marshal(u.Attachments)
	var c any
	if len(u.Context) > 0 {
		c = []byte(u.Context)
	}
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// the lock first: the count below then sees the messages of the transactions it waited for
		var locked int
		if err := tx.QueryRow(ctx, `SELECT 1 FROM conversations WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`, conv).Scan(&locked); err != nil {
			if postgres.IsNoRows(err) {
				return apperr.NotFound("not_found", "conversation not found")
			}
			return err
		}
		var waiting int
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM messages WHERE conversation_id = $1 AND role = 'assistant'
				AND status IN ('pending','streaming') AND created_at > now() - make_interval(secs => $2)),
			(SELECT count(*) FROM messages m WHERE m.conversation_id = $1 AND m.`+waitingCond+`)`,
			conv, staleTurn.Seconds()).Scan(&queued, &waiting); err != nil {
			return err
		}
		queued = queued || waiting > 0
		if max > 0 && queued && waiting >= max {
			return apperr.Conflict("queue_full", "the queue of the conversation is full").With("max", max)
		}
		// a message waits until the engine begins its answer
		var err error
		m, err = scanMsg(tx.QueryRow(ctx, `WITH m AS (INSERT INTO messages (conversation_id, role, text, channel, attachments, context, skill, voice, queue)
			VALUES ($1,'user',$2,$3,$4,$5,NULLIF($6,''),$7,'waiting') RETURNING *) SELECT `+msgCols+` FROM m`, conv, u.Text, u.Channel, ab, c, u.Skill, u.Voice))
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE conversations SET last_message_at = now() WHERE id = $1`, conv)
		return err
	})
	if err != nil {
		return nil, false, err
	}
	m.Queued = queued
	return m, queued, nil
}

// AddAssistant creates the answer being written.
func (s *Store) AddAssistant(ctx context.Context, conv uuid.UUID, channel string, replyTo *uuid.UUID, model string, retryOf *uuid.UUID) (*Message, error) {
	return scanMsg(s.Pool.QueryRow(ctx, `WITH m AS (INSERT INTO messages (conversation_id, role, text, channel, status, reply_to, model, retry_of)
		VALUES ($1,'assistant','',$2,'streaming',$3,NULLIF($4,''),$5) RETURNING *) SELECT `+msgCols+` FROM m`, conv, channel, replyTo, model, retryOf))
}

// MaxAgentFiles bounds the files the agent sends with one answer or run
// (FTR.NAB.CHAT-0001 R33).
const MaxAgentFiles = 10

// Errors of the files of the agent.
var (
	ErrNoAnswer       = errors.New("no answer is being written in the conversation")
	ErrTooManyFiles   = errors.New("the answer already has the most files")
	ErrAttachmentGone = errors.New("the attachment is gone")
)

// AttachToAnswer adds a file the agent sends to the answer being written in
// the conversation (FTR.NAB.CHAT-0001 R33).
func (s *Store) AttachToAnswer(ctx context.Context, conv uuid.UUID, at Attachment) error {
	return s.appendFile(ctx, at, `SELECT id, jsonb_array_length(attachments) FROM messages
		WHERE conversation_id = $1 AND role = 'assistant' AND status = 'streaming'
		ORDER BY created_at DESC LIMIT 1 FOR UPDATE`, conv, `UPDATE messages SET attachments = attachments || $2::jsonb WHERE id = $1`)
}

// AttachToRun adds a file the agent sends during a run of a task; the file
// waits for the result of the run (FTR.NAB.CHAT-0001 R33).
func (s *Store) AttachToRun(ctx context.Context, task uuid.UUID, at Attachment) error {
	return s.appendFile(ctx, at, `SELECT id, jsonb_array_length(attachments) FROM task_runs
		WHERE task_id = $1 AND status = 'running' ORDER BY started_at DESC LIMIT 1 FOR UPDATE`, task,
		`UPDATE task_runs SET attachments = attachments || $2::jsonb WHERE id = $1`)
}

// appendFile locks the row that collects the files, checks their number and
// appends the file.
func (s *Store) appendFile(ctx context.Context, at Attachment, lock string, key uuid.UUID, update string) error {
	return postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		var id uuid.UUID
		var n int
		if err := tx.QueryRow(ctx, lock, key).Scan(&id, &n); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNoAnswer
			}
			return err
		}
		if n >= MaxAgentFiles {
			return ErrTooManyFiles
		}
		b, _ := json.Marshal([]Attachment{at})
		_, err := tx.Exec(ctx, update, id, b)
		return err
	})
}

// TakeRunFiles returns the files of a run and forgets them: they go to its
// result, or are dropped when the run fails or starts again (FTR.NAB.CHAT-0001 R33).
func (s *Store) TakeRunFiles(ctx context.Context, run uuid.UUID) ([]Attachment, error) {
	var b []byte
	err := s.Pool.QueryRow(ctx, `UPDATE task_runs r SET attachments = '[]' FROM task_runs o
		WHERE r.id = $1 AND o.id = r.id RETURNING o.attachments`, run).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	var out []Attachment
	_ = json.Unmarshal(b, &out)
	return out, err
}

// SetAttachments sets the files of a message (the result of a task, FTR.NAB.CHAT-0001 R33).
func (s *Store) SetAttachments(ctx context.Context, id uuid.UUID, atts []Attachment) error {
	b, _ := json.Marshal(atts)
	_, err := s.Pool.Exec(ctx, `UPDATE messages SET attachments = $2 WHERE id = $1`, id, b)
	return err
}

// Attachment reads an attachment of the user and the S3 key of its content;
// a missing one is ErrAttachmentGone.
func (s *Store) Attachment(ctx context.Context, uid, id uuid.UUID) (Attachment, string, error) {
	a := Attachment{ID: id}
	var key string
	err := s.Pool.QueryRow(ctx, `SELECT file_name, mime_type, size_bytes, s3_key FROM attachments WHERE id = $1 AND user_id = $2`, id, uid).
		Scan(&a.FileName, &a.MimeType, &a.Size, &key)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, "", ErrAttachmentGone
	}
	return a, key, err
}

// DeleteAttachment removes the row of an attachment that reached no message
// and returns the S3 key of its content for the caller to delete.
func (s *Store) DeleteAttachment(ctx context.Context, uid, id uuid.UUID) (string, error) {
	var key string
	err := s.Pool.QueryRow(ctx, `DELETE FROM attachments WHERE id = $1 AND user_id = $2 RETURNING s3_key`, id, uid).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrAttachmentGone
	}
	return key, err
}

// Progress stores an answer while it is being written (FTR.NAB.CHAT-0001 R11, tech §4): the history read in the
// middle of a turn — a page opened again, a visit to another section of the site and back — has the text and the
// steps of the turn so far. A finished answer is not touched.
func (s *Store) Progress(ctx context.Context, id uuid.UUID, text string, steps []ToolStep) {
	if id == uuid.Nil {
		return
	}
	sb, _ := json.Marshal(stepsWithoutNUL(steps))
	_, _ = s.Pool.Exec(ctx, `UPDATE messages SET text = $2, tool_steps = $3
		WHERE id = $1 AND role = 'assistant' AND status IN ('streaming','pending')`, id, withoutNUL(text), sb)
}

// Finish stores the final state of an answer.
func (s *Store) Finish(ctx context.Context, id uuid.UUID, text, status string, steps []ToolStep, errClass, errText string) (*Message, error) {
	sb, _ := json.Marshal(stepsWithoutNUL(steps))
	m, err := scanMsg(s.Pool.QueryRow(ctx, `WITH m AS (UPDATE messages SET text = $2, status = $3, tool_steps = $4,
		error_class = NULLIF($5,''), error_text = NULLIF($6,'') WHERE id = $1 RETURNING *) SELECT `+msgCols+` FROM m`,
		id, withoutNUL(text), status, sb, errClass, withoutNUL(errText)))
	if err == nil {
		_, _ = s.Pool.Exec(ctx, `UPDATE conversations SET last_message_at = now() WHERE id = $1`, m.ConversationID)
	}
	return m, err
}

// Fail closes an answer that a turn left unfinished (FTR.NAB.CHAT-0004 R13):
// the status and the error go in, the text and the steps the turn wrote stay.
// nil is an answer that is already over or gone — another turn closed it.
func (s *Store) Fail(ctx context.Context, id uuid.UUID, class, text string) (*Message, error) {
	if id == uuid.Nil {
		return nil, nil
	}
	m, err := scanMsg(s.Pool.QueryRow(ctx, `WITH m AS (UPDATE messages SET status = 'failed', error_class = NULLIF($2,''), error_text = NULLIF($3,'')
		WHERE id = $1 AND role = 'assistant' AND status IN ('pending','streaming') RETURNING *) SELECT `+msgCols+` FROM m`,
		id, class, withoutNUL(text)))
	if postgres.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_, _ = s.Pool.Exec(ctx, `UPDATE conversations SET last_message_at = now() WHERE id = $1`, m.ConversationID)
	return m, nil
}

// withoutNUL removes NUL characters: PostgreSQL refuses them both in text and in
// JSONB (SQLSTATE 22P05), and a result of a tool brings one into the steps of
// an answer now and then (FTR.NAB.CHAT-0004 R13).
func withoutNUL(s string) string {
	if !strings.ContainsRune(s, 0) {
		return s
	}
	return strings.ReplaceAll(s, "\x00", "")
}

func stepsWithoutNUL(steps []ToolStep) []ToolStep {
	if len(steps) == 0 {
		return steps
	}
	out := make([]ToolStep, len(steps))
	for i, s := range steps {
		s.ID, s.Server, s.Tool = withoutNUL(s.ID), withoutNUL(s.Server), withoutNUL(s.Tool)
		s.Summary, s.Status = withoutNUL(s.Summary), withoutNUL(s.Status)
		if len(s.Subagents) > 0 {
			subs := make([]SubagentTask, len(s.Subagents))
			for j, t := range s.Subagents {
				t.Description, t.State = withoutNUL(t.Description), withoutNUL(t.State)
				t.Error, t.Result = withoutNUL(t.Error), withoutNUL(t.Result)
				subs[j] = t
			}
			s.Subagents = subs
		}
		out[i] = s
	}
	return out
}

// SetModel records the model that writes an answer (FTR.NAB.CHAT-0001 R18).
func (s *Store) SetModel(ctx context.Context, id uuid.UUID, model string) {
	_, _ = s.Pool.Exec(ctx, `UPDATE messages SET model = NULLIF($2,'') WHERE id = $1`, id, model)
}

// UpsertCard creates or updates a plugin card message in a conversation of the
// user (FTR.NAB.DSH-0002 plugin chat cards). The card key is cardId inside the
// conversation; the message is updated in place on repeat.
func (s *Store) UpsertCard(ctx context.Context, uid, conv uuid.UUID, cardID, cardKey string, payload json.RawMessage, text string) (*Message, bool, error) {
	return s.upsertCard(ctx, uid, conv, false, "", cardID, cardKey, payload, text)
}

// UpsertCardIncludingTask is UpsertCard for the hidden task conversations of
// the plugin bridge (FTR.NAB.DSH-0002).
func (s *Store) UpsertCardIncludingTask(ctx context.Context, uid, conv uuid.UUID, pluginID, cardID, cardKey string, payload json.RawMessage, text string) (*Message, bool, error) {
	return s.upsertCard(ctx, uid, conv, true, pluginID, cardID, cardKey, payload, text)
}

// cardJSON builds the card stored in messages.card; pluginId must point to
// the plugin whose UI module renders the card.
func cardJSON(pluginID, cardID, cardKey string, payload json.RawMessage) []byte {
	card, _ := json.Marshal(map[string]any{"pluginId": pluginID, "cardId": cardID, "cardKey": cardKey, "payload": payload})
	return card
}

func (s *Store) upsertCard(ctx context.Context, uid, conv uuid.UUID, includeTask bool, pluginID, cardID, cardKey string, payload json.RawMessage, text string) (*Message, bool, error) {
	var err error
	if includeTask {
		_, err = s.GetIncludingTask(ctx, uid, conv)
	} else {
		_, err = s.Get(ctx, uid, conv)
	}
	if err != nil {
		return nil, false, err
	}
	card := cardJSON(pluginID, cardID, cardKey, payload)
	var existing uuid.UUID
	err = s.Pool.QueryRow(ctx, `SELECT id FROM messages WHERE conversation_id=$1 AND card->>'cardId'=$2 ORDER BY created_at DESC LIMIT 1`, conv, cardID).Scan(&existing)
	if err == nil {
		if _, err := s.Pool.Exec(ctx, `UPDATE messages SET card=$2, text=COALESCE(NULLIF($3,''), text) WHERE id=$1`, existing, []byte(card), text); err != nil {
			return nil, false, err
		}
		m, err := s.Message(ctx, uid, existing)
		return m, false, err
	}
	if !postgres.IsNoRows(err) {
		return nil, false, err
	}
	m, err := s.AddAssistant(ctx, conv, "plugin", nil, "", nil)
	if err != nil {
		return nil, false, err
	}
	final, err := s.Finish(ctx, m.ID, text, "done", nil, "", "")
	if err != nil {
		return nil, false, err
	}
	if err := s.SetCard(ctx, m.ID, card); err != nil {
		return nil, false, err
	}
	final.Card = card
	return final, true, nil
}

// UpdateCardsByCardID updates every plugin card of the user with the given
// cardId in place (FTR.NAB.DSH-0002). It is the fallback for cards created
// before the plugin stored its conversation binding.
func (s *Store) UpdateCardsByCardID(ctx context.Context, uid uuid.UUID, pluginID, cardID, cardKey string, payload json.RawMessage, text string) ([]Message, error) {
	rows, err := s.Pool.Query(ctx, `SELECT m.id FROM messages m JOIN conversations c ON c.id=m.conversation_id
		WHERE c.user_id=$1 AND c.deleted_at IS NULL AND m.card->>'cardId'=$2 AND m.card->>'pluginId'=$3
		ORDER BY m.created_at`, uid, cardID, pluginID)
	if err != nil {
		return nil, err
	}
	ids := []uuid.UUID{}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	card := cardJSON(pluginID, cardID, cardKey, payload)
	out := make([]Message, 0, len(ids))
	for _, id := range ids {
		if _, err := s.Pool.Exec(ctx, `UPDATE messages SET card=$2, text=COALESCE(NULLIF($3,''), text) WHERE id=$1`, id, []byte(card), text); err != nil {
			return nil, err
		}
		m, err := s.Message(ctx, uid, id)
		if err != nil {
			return nil, err
		}
		out = append(out, *m)
	}
	return out, nil
}

// SetCard attaches a card to a message (the digest of commitments).
func (s *Store) SetCard(ctx context.Context, id uuid.UUID, card json.RawMessage) error {
	_, err := s.Pool.Exec(ctx, `UPDATE messages SET card = $2 WHERE id = $1`, id, []byte(card))
	return err
}

// History returns the latest messages of a conversation that the agent
// knows, oldest first: the messages of the user and the answers after the
// last reset of the context (FTR.NAB.CHAT-0001 R1); events are not history.
// Notices of products count up to the last answer: later ones come with the
// next turn (NoticesForTurn, FTR.NAB.CHAT-0002 arch §4).
func (s *Store) History(ctx context.Context, conv uuid.UUID, n int) ([]Message, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+msgCols+` FROM messages m JOIN conversations c ON c.id = m.conversation_id AND c.deleted_at IS NULL
		WHERE m.conversation_id = $1
		AND (m.role IN ('user','assistant') OR m.role = 'notice' AND m.created_at < COALESCE((SELECT max(a.created_at) FROM messages a
			WHERE a.conversation_id = $1 AND a.role = 'assistant' AND a.status = 'done'), '-infinity'::timestamptz))
		AND m.created_at > COALESCE((SELECT max(e.created_at) FROM messages e WHERE e.conversation_id = $1 AND e.role = 'event'
			AND e.event->>'kind' = 'reset'), '-infinity'::timestamptz)
		AND m.queue IS DISTINCT FROM 'cancelled' -- FTR.NAB.CHAT-0004 R3: the agent never gets a cancelled message
		ORDER BY m.created_at DESC, m.id DESC LIMIT $2`, conv, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		m, err := scanMsg(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *m)
	}
	slices.Reverse(out)
	return out, rows.Err()
}

// Event kinds of a conversation (FTR.NAB.CHAT-0001 tech §3).
const (
	EventReset   = "reset"
	EventCompact = "compact"
	EventModel   = "model"
)

// Event is the payload of an event message.
type Event struct {
	Kind         string     `json:"kind"`
	Auto         bool       `json:"auto,omitempty"`
	TokensBefore int64      `json:"tokensBefore,omitempty"`
	TokensAfter  int64      `json:"tokensAfter,omitempty"`
	Summary      string     `json:"summary,omitempty"`
	ConnectionID *uuid.UUID `json:"connectionId,omitempty"`
	Model        string     `json:"model,omitempty"`
	Name         string     `json:"name,omitempty"`
}

// AddEvent stores an event of a conversation.
func (s *Store) AddEvent(ctx context.Context, conv uuid.UUID, channel string, ev Event, at ...EventAt) (*Message, error) {
	b, _ := json.Marshal(ev)
	var o EventAt
	if len(at) > 0 {
		o = at[0]
	}
	m, err := scanMsg(s.Pool.QueryRow(ctx, `WITH m AS (INSERT INTO messages (id, conversation_id, role, text, channel, event, created_at)
		VALUES (COALESCE($4, gen_random_uuid()), $1, 'event', '', $2, $3,
			COALESCE((SELECT created_at - interval '1 microsecond' FROM messages WHERE id = $5), now()))
		ON CONFLICT (id) DO NOTHING RETURNING *) SELECT `+msgCols+` FROM m`, conv, channel, b, o.ID, o.Before))
	if postgres.IsNoRows(err) {
		return nil, ErrEventExists
	}
	return m, err
}

// EventAt places an event: ID makes it idempotent (a command delivered twice
// writes one event); Before puts it right before a message.
type EventAt struct {
	ID, Before *uuid.UUID
}

// ErrEventExists: the event with this id is written already.
var ErrEventExists = errors.New("the event exists")

// PreviousModel is the model of the last answer of the conversation before
// the message (R16: a change of the model is shown where it takes effect).
func (s *Store) PreviousModel(ctx context.Context, conv, msg uuid.UUID) string {
	var m string
	_ = s.Pool.QueryRow(ctx, `SELECT model FROM messages WHERE conversation_id = $1 AND role = 'assistant' AND id <> $2 AND model IS NOT NULL
		ORDER BY created_at DESC LIMIT 1`, conv, msg).Scan(&m)
	return m
}

// Busy reports whether an answer is being written in the conversation or a
// message waits for one (R1: a reset waits for them; FTR.NAB.CHAT-0004 R5).
// An answer left streaming for longer than stale is not counted.
func (s *Store) Busy(ctx context.Context, conv uuid.UUID, stale time.Duration) bool {
	var busy bool
	_ = s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM messages WHERE conversation_id = $1 AND role = 'assistant'
		AND status IN ('pending','streaming') AND created_at > now() - make_interval(secs => $2))
		OR EXISTS (SELECT 1 FROM messages m WHERE m.conversation_id = $1 AND m.`+waitingCond+`)`,
		conv, stale.Seconds()).Scan(&busy)
	return busy
}

// Start moves a waiting message to started (FTR.NAB.CHAT-0004 tech §3): the
// engine begins its answer. The conditional update decides the race with a
// cancellation; cancelled reports that the user cancelled the message first.
func (s *Store) Start(ctx context.Context, id uuid.UUID) (cancelled bool) {
	tag, err := s.Pool.Exec(ctx, `UPDATE messages SET queue = 'started' WHERE id = $1 AND queue = 'waiting'`, id)
	if err != nil || tag.RowsAffected() > 0 {
		return false
	}
	return s.Cancelled(ctx, id)
}

// Cancelled reports that the user cancelled the message in the queue.
func (s *Store) Cancelled(ctx context.Context, id uuid.UUID) bool {
	var c bool
	_ = s.Pool.QueryRow(ctx, `SELECT queue IS NOT DISTINCT FROM 'cancelled' FROM messages WHERE id = $1`, id).Scan(&c)
	return c
}

// Cancel cancels a waiting message of the user and drops its turn from the
// queue of the pod (FTR.NAB.CHAT-0004 R3, QUE-07, QUE-19).
func (s *Store) Cancel(ctx context.Context, uid, id uuid.UUID) (uuid.UUID, error) {
	var conv, owner uuid.UUID
	err := s.Pool.QueryRow(ctx, `UPDATE messages m SET queue = 'cancelled' FROM conversations c
		WHERE m.id = $1 AND m.role = 'user' AND m.queue = 'waiting' AND c.id = m.conversation_id AND c.user_id = $2 AND c.deleted_at IS NULL
		RETURNING m.conversation_id, c.user_id`, id, uid).Scan(&conv, &owner)
	if postgres.IsNoRows(err) {
		if _, err := s.Message(ctx, uid, id); err != nil {
			return uuid.Nil, err
		}
		return uuid.Nil, apperr.Conflict("message_started", "the message is not waiting for its answer")
	}
	if err != nil {
		return uuid.Nil, err
	}
	// the turn waiting for a pod (agentpods.Manager.Drop): nobody will run it
	_, _ = s.Pool.Exec(ctx, `DELETE FROM agent_queue WHERE owner_id = $1 AND ref = $2`, owner, "m:"+id.String())
	return conv, nil
}

// RequestStop marks an answer being written to stop (FTR.NAB.CHAT-0004 R8);
// the turn sees the mark within seconds. A repeated request is accepted.
// An answer older than stale is not written by a live turn any more: the flag
// would be read by nobody, so the answer is stopped at once (R13), and the
// conversation stops waiting for it. stale comes from TurnStale.
func (s *Store) RequestStop(ctx context.Context, uid, id uuid.UUID, stale time.Duration) (*Message, error) {
	m, err := scanMsg(s.Pool.QueryRow(ctx, `UPDATE messages m SET
		stop_requested_at = COALESCE(m.stop_requested_at, now()),
		status = CASE WHEN m.created_at < now() - make_interval(secs => $3) THEN 'stopped' ELSE m.status END
		FROM conversations c
		WHERE m.id = $1 AND m.role = 'assistant' AND m.status IN ('pending','streaming') AND c.id = m.conversation_id AND c.user_id = $2
		AND c.deleted_at IS NULL
		RETURNING `+msgCols, id, uid, stale.Seconds()))
	if postgres.IsNoRows(err) {
		if _, err := s.Message(ctx, uid, id); err != nil {
			return nil, err
		}
		return nil, apperr.Conflict("not_running", "the answer is not being written")
	}
	if err != nil {
		return nil, err
	}
	return m, nil
}

// TurnStaleMargin: how long after the timeout of a turn its answer may still
// be written by that turn: the end of the turn is written outside the timeout
// (FTR.NAB.CHAT-0004 R13).
const TurnStaleMargin = time.Minute

// TurnStale is the age after which no live turn writes an answer. The answer
// of a turn that ran out of time is finished within the margin; an answer
// older than that belongs to a turn that died (FTR.NAB.CHAT-0004 R13).
func TurnStale(turnTimeout time.Duration) time.Duration {
	if turnTimeout <= 0 {
		turnTimeout = 30 * time.Minute // TURN_TIMEOUT by default
	}
	return turnTimeout + TurnStaleMargin
}

// Answers returns the answers of a user message: finished reports that one of
// them is over — the message is answered and a redelivery does not answer it
// again; unfinished are the answers a turn left behind (FTR.NAB.CHAT-0004 R13).
func (s *Store) Answers(ctx context.Context, userMsg uuid.UUID) (finished bool, unfinished []uuid.UUID, err error) {
	rows, err := s.Pool.Query(ctx, `SELECT m.id, m.status FROM messages m WHERE m.reply_to = $1 AND m.role = 'assistant'
		AND NOT EXISTS (SELECT 1 FROM agent_queue q WHERE q.resume = m.id)`, userMsg)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var status string
		if err := rows.Scan(&id, &status); err != nil {
			return false, nil, err
		}
		if status == "pending" || status == "streaming" {
			unfinished = append(unfinished, id)
			continue
		}
		finished = true
	}
	return finished, unfinished, rows.Err()
}

// ClosedAnswer is an answer closed by the sweeper: the message and the owner
// of its conversation (the events go to the owner).
type ClosedAnswer struct {
	Message
	UserID uuid.UUID `json:"-"`
}

// CloseStale closes the answers that no turn writes any more (FTR.NAB.CHAT-0004
// R13): a turn that died leaves its answer in pending or streaming, and the
// conversation counts as busy until the answer is over. At most limit answers
// per call, oldest first.
func (s *Store) CloseStale(ctx context.Context, olderThan time.Duration, class, text string, limit int) ([]ClosedAnswer, error) {
	// an answer waiting for a pod to continue it is alive: the turn is in agent_queue
	rows, err := s.Pool.Query(ctx, `SELECT m.id, c.user_id FROM messages m JOIN conversations c ON c.id = m.conversation_id
		WHERE m.role = 'assistant' AND m.status IN ('pending','streaming') AND m.created_at < now() - make_interval(secs => $1)
		AND c.deleted_at IS NULL
		AND NOT EXISTS (SELECT 1 FROM agent_queue q WHERE q.resume = m.id)
		ORDER BY m.created_at LIMIT $2`, olderThan.Seconds(), limit)
	if err != nil {
		return nil, err
	}
	owners := map[uuid.UUID]uuid.UUID{}
	var ids []uuid.UUID
	for rows.Next() {
		var id, owner uuid.UUID
		if err := rows.Scan(&id, &owner); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
		owners[id] = owner
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(ids) == 0 {
		return nil, err
	}
	// the conditional status keeps an answer that a turn finished meanwhile
	closed, err := s.Pool.Query(ctx, `UPDATE messages m SET status = 'failed', error_class = NULLIF($2,''), error_text = NULLIF($3,'')
		WHERE m.id = ANY($1) AND m.role = 'assistant' AND m.status IN ('pending','streaming')
		RETURNING `+msgCols, ids, class, withoutNUL(text))
	if err != nil {
		return nil, err
	}
	defer closed.Close()
	var out []ClosedAnswer
	convs := map[uuid.UUID]bool{}
	for closed.Next() {
		m, err := scanMsg(closed)
		if err != nil {
			return nil, err
		}
		convs[m.ConversationID] = true
		out = append(out, ClosedAnswer{Message: *m, UserID: owners[m.ID]})
	}
	if err := closed.Err(); err != nil {
		return nil, err
	}
	if len(convs) > 0 { // the conversation list shows the last activity
		ids := make([]uuid.UUID, 0, len(convs))
		for id := range convs {
			ids = append(ids, id)
		}
		_, _ = s.Pool.Exec(ctx, `UPDATE conversations SET last_message_at = now() WHERE id = ANY($1)`, ids)
	}
	return out, nil
}

// StopRequested reports that the user asked to stop the answer.
func (s *Store) StopRequested(ctx context.Context, id uuid.UUID) bool {
	var stop bool
	_ = s.Pool.QueryRow(ctx, `SELECT stop_requested_at IS NOT NULL FROM messages WHERE id = $1`, id).Scan(&stop)
	return stop
}

// Running is the answer being written in the conversation, nil — none. An
// answer older than stale is not a running turn (FTR.NAB.CHAT-0004 R13: the
// stop takes the age of a turn, not the age of a queue).
func (s *Store) Running(ctx context.Context, conv uuid.UUID, stale time.Duration) *Message {
	m, err := scanMsg(s.Pool.QueryRow(ctx, `SELECT `+msgCols+` FROM messages m WHERE m.conversation_id = $1 AND m.role = 'assistant'
		AND m.status IN ('pending','streaming') AND m.created_at > now() - make_interval(secs => $2)
		ORDER BY m.created_at DESC LIMIT 1`, conv, stale.Seconds()))
	if err != nil {
		return nil
	}
	return m
}

// LastStopped reports that the latest answer of the conversation other than
// the one being written was stopped by the user (FTR.NAB.CHAT-0004 R10: the
// agent is told in the next prompt).
func (s *Store) LastStopped(ctx context.Context, conv, current uuid.UUID) bool {
	var st string
	_ = s.Pool.QueryRow(ctx, `SELECT status FROM messages WHERE conversation_id = $1 AND role = 'assistant' AND id <> $2
		ORDER BY created_at DESC LIMIT 1`, conv, current).Scan(&st)
	return st == "stopped"
}

// ContextFill is the fill of the context window of a conversation (R3).
type ContextFill struct {
	Tokens int64 `json:"tokens"`
	Window int64 `json:"window"`
	// Empty: nothing was said since the conversation began or was reset.
	Empty bool `json:"-"`
}

// Context returns the fill of the open session of a conversation; a
// conversation without a session (new, or after a reset) is empty.
func (s *Store) Context(ctx context.Context, conv uuid.UUID) ContextFill {
	var f ContextFill
	_ = s.Pool.QueryRow(ctx, `SELECT context_tokens, context_window FROM harness_sessions WHERE conversation_id = $1 AND closed_at IS NULL`, conv).
		Scan(&f.Tokens, &f.Window)
	_ = s.Pool.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM messages m WHERE m.conversation_id = $1 AND m.role IN ('user','assistant')
		AND m.created_at > COALESCE((SELECT max(created_at) FROM messages WHERE conversation_id = $1 AND role = 'event' AND event->>'kind' = 'reset'), '-infinity'))`,
		conv).Scan(&f.Empty)
	return f
}

// LastUserChannel is the channel of the latest user message (the default
// delivery channel of tasks created in this conversation).
func (s *Store) LastUserChannel(ctx context.Context, conv uuid.UUID) string {
	var ch string
	_ = s.Pool.QueryRow(ctx, `SELECT channel FROM messages WHERE conversation_id = $1 AND role = 'user' ORDER BY created_at DESC LIMIT 1`, conv).Scan(&ch)
	return ch
}

// Notice is a notice of a product to store (FTR.NAB.CHAT-0002 R1).
type Notice struct {
	Text           string
	Payload        json.RawMessage
	IdempotencyKey string
}

// AddNotice stores a notice of a service client in a topic of the user, or
// returns the one stored with the same key (R5); created tells which. A
// topic of another user or an archived one is not found.
func (s *Store) AddNotice(ctx context.Context, uid, conv, clientID uuid.UUID, channel string, n Notice) (m *Message, created bool, err error) {
	err = postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT true FROM conversations WHERE id = $1 AND user_id = $2 AND kind <> 'task' AND archived_at IS NULL AND deleted_at IS NULL FOR SHARE`,
			conv, uid).Scan(&ok); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return apperr.NotFound("not_found", "conversation not found")
			}
			return err
		}
		var payload any
		if len(n.Payload) > 0 {
			payload = []byte(n.Payload)
		}
		m, err = scanMsg(tx.QueryRow(ctx, `WITH m AS (INSERT INTO messages (conversation_id, role, text, channel, client_id, payload, idempotency_key)
			VALUES ($1,'notice',$2,$3,$4,$5,$6) ON CONFLICT (client_id, conversation_id, idempotency_key) WHERE idempotency_key IS NOT NULL
			DO NOTHING RETURNING *) SELECT `+msgCols+` FROM m`, conv, n.Text, channel, clientID, payload, n.IdempotencyKey))
		if postgres.IsNoRows(err) {
			m, err = scanMsg(tx.QueryRow(ctx, `SELECT `+msgCols+` FROM messages m WHERE m.client_id = $1 AND m.conversation_id = $2
				AND m.idempotency_key = $3`, clientID, conv, n.IdempotencyKey))
			return err
		}
		if err != nil {
			return err
		}
		created = true
		_, err = tx.Exec(ctx, `UPDATE conversations SET last_message_at = now(), unread_count = unread_count + 1 WHERE id = $1`, conv)
		return err
	})
	return m, created, err
}

// UnreadCount is the unread counter of a conversation.
func (s *Store) UnreadCount(ctx context.Context, conv uuid.UUID) int {
	var n int
	_ = s.Pool.QueryRow(ctx, `SELECT unread_count FROM conversations WHERE id = $1 AND deleted_at IS NULL`, conv).Scan(&n)
	return n
}

// MaxTurnNotices bounds the notices put into one turn (FTR.NAB.CHAT-0002
// tech §3.2): a product cannot swell the context of the agent.
const MaxTurnNotices = 10

// NoticesForTurn returns the notices the agent has not seen before the turn
// that answers with the message answer: those after the last finished answer
// and after the last reset, at most MaxTurnNotices of the latest, oldest first.
func (s *Store) NoticesForTurn(ctx context.Context, conv, answer uuid.UUID) ([]Message, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+msgCols+` FROM messages m JOIN conversations c ON c.id = m.conversation_id AND c.deleted_at IS NULL
		WHERE m.conversation_id = $1 AND m.role = 'notice'
		AND m.created_at > COALESCE((SELECT max(a.created_at) FROM messages a WHERE a.conversation_id = $1 AND a.role = 'assistant'
			AND a.status = 'done' AND a.id <> $2), '-infinity'::timestamptz)
		AND m.created_at > COALESCE((SELECT max(e.created_at) FROM messages e WHERE e.conversation_id = $1 AND e.role = 'event'
			AND e.event->>'kind' = 'reset'), '-infinity'::timestamptz)
		ORDER BY m.created_at DESC, m.id DESC LIMIT $3`, conv, answer, MaxTurnNotices)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		m, err := scanMsg(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *m)
	}
	slices.Reverse(out)
	return out, rows.Err()
}
