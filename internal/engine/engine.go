package engine

// The test cases named in this file are also of FTR.NAB.CMN-0001.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/GreenOnGrey/nabu-core/internal/agentpods"
	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/channels"
	"github.com/GreenOnGrey/nabu-core/internal/chat"
	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/groups"
	"github.com/GreenOnGrey/nabu-core/internal/ledger"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/kafka"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
	"github.com/GreenOnGrey/nabu-core/internal/platform/storage"
	"github.com/GreenOnGrey/nabu-core/internal/plugins"
	"github.com/GreenOnGrey/nabu-core/internal/services"
	"github.com/GreenOnGrey/nabu-core/internal/space"
	"github.com/GreenOnGrey/nabu-core/internal/tasks"
	"github.com/GreenOnGrey/nabu-core/internal/users"
)

// Operator is the client of an agent operator: the pool of service agents
// or the pod of an owner.
type Operator = agentpods.Operator

// Config are the settings of the engine.
type Config struct {
	InternalURL      string // the built-in MCP and the MCP proxy
	RelayInternalURL string // the agent's calls to workspaces
	TurnTimeout      time.Duration
	// TurnSilenceTimeout is how long a turn may go without events of the
	// operator before the silence watchdog ends it (FTR.NAB.CMN-0010 R10);
	// 0 switches the watchdog off.
	TurnSilenceTimeout time.Duration
	TaskRunTimeout     time.Duration
	// RunChangesTimeout bounds the collection of the changes of a working
	// copy (FTR.HMR.CMN-0007 tech §2.6).
	RunChangesTimeout time.Duration
	SessionMaxAge     time.Duration // reopen sessions older than this (tokens)
	PiVersion         string
	// Subagents are the limits of the subagents of the sessions of agents
	// (FTR.NAB.CMN-0009 R6, R10); nil — SUBAGENTS_ENABLED=false.
	Subagents *agent.SubagentLimits
	// The stall detector of the turns (FTR.NAB.CMN-0010 R2, R4, R8).
	StallDetector                     bool
	StallRepeatLimit, StallErrorLimit int
	StallWrapupTimeout                time.Duration
}

// Engine runs agents.
type Engine struct {
	Cfg  Config
	Pool *pgxpool.Pool
	Op   Operator
	// Pods gives the pod of an owner for a turn of a conversation or a task
	// (FTR.NAB.CMN-0004); nil runs everything in Op.
	Pods      *agentpods.Manager
	Users     *users.Repo
	Chat      *chat.Store
	Models    *models.Service
	Catalog   *catalog.Service
	Tasks     *tasks.Service
	Space     *space.Service
	Sandboxes *space.Sandboxes
	// Files waits for a file of the space in the working copy of the sandbox: a file
	// of a message must be there before the turn starts (FTR.NAB.CMN-0001 SPC-09);
	// nil — the turn does not wait.
	Files    FileWaiter
	Services *services.Service
	Ledger   *ledger.Ledger
	Signer   *jwt.Signer
	S3       storage.Storage
	Events   events.Publisher
	Bus      kafka.Publisher
	Adapters map[string]channels.Adapter
	// FTR.NAB.CMN-0002: availability of channels, Telegram bindings, group
	// agents and the mail channel.
	Registry *channels.Registry
	Keys     *channels.Keys
	Groups   *groups.Service
	Mail     Mailer
	// Connected reports whether an external workspace is connected to the relay.
	Connected func(ctx context.Context, workspaceID string) bool
	// PluginPrompts returns the prompts of the active plugins of a user (FTR.NAB.PLG-0001).
	PluginPrompts func(ctx context.Context, uid uuid.UUID) []string
	// PluginProjectContext returns the project context of a project topic
	// (FTR.NAB.PRJ-0001 R14); nil — no project context.
	PluginProjectContext func(ctx context.Context, uid, projectID uuid.UUID) *plugins.AgentProjectContext

	locks sync.Map // conversation → *sync.Mutex
}

const tokenTTL = 24 * time.Hour

func (e *Engine) publish(ctx context.Context, typ string, uid uuid.UUID, data any) {
	e.Events.Publish(ctx, events.Event{Type: typ, UserID: &uid, Data: data})
}

func (e *Engine) lock(conv uuid.UUID) func() {
	m, _ := e.locks.LoadOrStore(conv, &sync.Mutex{})
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// ─── session building ───────────────────────────────────────────────

type built struct {
	req     agent.SessionRequest
	persona Persona
	secrets []string
	model   agent.ModelSpec
	// group is set in the session of a group agent.
	group *groups.Agent
	// mcpHash is the fingerprint of the catalog items of the session (FTR.NAB.CHAT-0002 tech §3.3).
	mcpHash string
	// mcpRetry: a server of the session failed to list its tools at the open of
	// the session (FTR.NAB.CMN-0001 tech §9).
	mcpRetry bool
}

// personalRequest builds the session of a personal agent: the model, the
// built-in MCP, the connected catalog items, skills and the personal space.
// override is the model of a task (FTR.NAB.TSK-0001 R1); nil — the model of
// the agent.
func (e *Engine) personalRequest(ctx context.Context, u *users.User, conv uuid.UUID, taskID, runID *uuid.UUID, label string, override *models.Choice) (*built, error) {
	if ga := e.group(ctx, u); ga != nil {
		return e.groupRequest(ctx, u, ga, conv, taskID, runID, label, override)
	}
	ag, err := e.Users.GetAgent(ctx, u.ID)
	if err != nil {
		return nil, err
	}
	conn, mid := ag.ConnectionID, ag.Model
	if override != nil {
		conn, mid = &override.ConnectionID, &override.Model
	}
	model, key, err := e.Models.ResolveUser(ctx, u.ID, conn, mid) // FTR.NAB.CMN-0007 R8
	if err != nil {
		return nil, err
	}
	convStr := ""
	if conv != uuid.Nil {
		convStr = conv.String()
	}
	cat, err := e.Catalog.ForSession(ctx, u.ID, "", convStr, tokenTTL)
	if err != nil {
		return nil, err
	}
	claims := jwt.Claims{Audience: jwt.AudMCP, Subject: "builtin", User: u.ID.String(), Conversation: convStr}
	if taskID != nil {
		claims.Task = taskID.String()
	}
	if runID != nil {
		claims.Run = runID.String()
	}
	builtinTok := e.Signer.Issue(claims, tokenTTL)
	req := agent.SessionRequest{Kind: agent.KindChat, Model: model, Label: label, LLMUserEmail: u.Email,
		Secrets: agent.Secrets{LLMKey: key, MCPHeaders: map[string]map[string]string{"nabu": {"Authorization": "Bearer " + builtinTok}}},
		MCP: []agent.MCPServer{{Name: "nabu", URL: e.Cfg.InternalURL + "/internal/v1/mcp", HeaderNames: []string{"Authorization"}, Exposure: "direct",
			Description: "Nabu: the user's memory, personal space and scheduled tasks"}}}
	secrets := []string{key, builtinTok}
	var titles []string
	for _, s := range cat.Servers {
		req.MCP = append(req.MCP, s)
		req.Secrets.MCPHeaders[s.Name] = cat.Headers[s.Name]
		secrets = append(secrets, strings.TrimPrefix(cat.Headers[s.Name]["Authorization"], "Bearer "))
		titles = append(titles, s.Description)
	}
	req.Skills = e.sessionSkills(ctx, &u.ID, cat)
	// The tree of the connected context is the read-only
	// context/ of the space, and its card follows the persona (arch A3, A4, A7).
	card := ""
	if cat.Context != nil {
		card = e.Catalog.ContextCard(ctx, cat.Context.Hash, cat.Context.InstructionsPath)
		e.ensureContext(ctx, u.ID, cat.Context)
	} else if e.Space != nil && e.Space.Enabled {
		_ = e.Space.DropContext(ctx, u.ID)
	}
	if e.Space != nil && e.Space.Enabled {
		e.ensureSkillItems(ctx, u.ID, cat)
	}
	var project *plugins.AgentProjectContext
	if conv != uuid.Nil && e.Chat != nil && e.PluginProjectContext != nil {
		if c, cerr := e.Chat.Get(ctx, u.ID, conv); cerr == nil && c.ProjectID != nil {
			project = e.PluginProjectContext(ctx, u.ID, *c.ProjectID)
		}
	}
	projectPath := ""
	workspaceNote := "The working directory is the user's personal space in Nabu: files persist between conversations and the user sees them in the Space section. Paths are relative to its root. " + SpaceNote + e.Sandboxes.ProxyNote(ctx, u.ID)
	if project != nil {
		projectPath = plugins.ProjectPath(project.ProjectID, project.Path)
		workspaceNote = "Your working directory for this project conversation is the project folder " + projectPath +
			"/ inside the user's personal space in Nabu: relative file paths and bash start there; use absolute paths " +
			"such as /work/.context/..., /work/.skills/... and /work/... for the rest of the space. " +
			plugins.ProjectInspectRule + " " + SpaceNote + e.Sandboxes.ProxyNote(ctx, u.ID)
	}
	if e.Space.Enabled {
		wsID := space.WorkspaceID(u.ID)
		call := e.Signer.Issue(jwt.Claims{Audience: jwt.AudCall, Workspace: wsID}, tokenTTL)
		secrets = append(secrets, call)
		req.Workspace = &agent.Workspace{ID: wsID, URL: e.Cfg.RelayInternalURL + "/internal/v1/workspaces/" + wsID, Token: call,
			Note: workspaceNote, Root: space.SandboxRoot, ProjectPath: projectPath}
	}
	req.Subagents = e.Cfg.Subagents // FTR.NAB.CMN-0009 tech §2.1
	var pluginPrompts []string
	if e.PluginPrompts != nil {
		pluginPrompts = e.PluginPrompts(ctx, u.ID)
	}
	p := Persona{User: u, Agent: ag, Spaces: e.Space.Enabled, Now: time.Now(), Catalog: titles, Documents: cat.Documents, Plugins: pluginPrompts, Project: project}
	req.SystemAppend = p.Instructions()
	if card != "" {
		req.SystemAppend += "\n\n" + card
	}
	mcpHash := cat.Fingerprint
	if req.Skills != nil && req.Skills.Hash != "" {
		sum := sha256.Sum256([]byte(cat.Fingerprint + ":" + req.Skills.Hash))
		mcpHash = hex.EncodeToString(sum[:])
	}
	return &built{req: req, persona: p, secrets: secrets, model: model, mcpHash: mcpHash, mcpRetry: cat.Retry}, nil
}

// ensureContext puts the snapshot of the connected context into the space
// when it changed; an unreachable snapshot is not fatal (tech §6).
func (e *Engine) ensureContext(ctx context.Context, uid uuid.UUID, ref *catalog.ContextRef) {
	if e.Space == nil || !e.Space.Enabled || ref == nil {
		return
	}
	if ref.Hash == "" {
		_ = e.Space.DropContext(ctx, uid)
		return
	}
	b, err := e.Catalog.Bundle(ctx, ref.Hash)
	if err != nil {
		slog.WarnContext(ctx, "context: bundle", "err", err)
		return
	}
	if err := e.Space.EnsureContext(ctx, uid, ref, b); err != nil {
		slog.WarnContext(ctx, "context: space", "err", err)
	}
	if err := e.Space.EnsureSkills(ctx, uid, ref.Name, ref.Hash, ref.SkillsPath, ref.Names, b); err != nil {
		slog.WarnContext(ctx, "context: skills", "err", err)
	}
}

// ensureSkillItems mirrors the skills of the connected skill items into
// .skills/<item>/; the context is handled by ensureContext.
func (e *Engine) ensureSkillItems(ctx context.Context, uid uuid.UUID, cat *catalog.SessionMCP) {
	if cat == nil {
		return
	}
	items := map[string]map[string]bool{}
	for name, item := range cat.SkillItems {
		if cat.Context != nil && item == cat.Context.Name {
			continue
		}
		if items[item] == nil {
			items[item] = map[string]bool{}
		}
		items[item][name] = true
	}
	for item, names := range items {
		hash := ""
		for name := range names {
			if h := cat.SkillSnapshots[name]; h != "" {
				hash = h
				break
			}
		}
		if hash == "" {
			continue
		}
		b, err := e.Catalog.Bundle(ctx, hash)
		if err != nil {
			slog.WarnContext(ctx, "skills: bundle", "item", item, "err", err)
			continue
		}
		list := make([]string, 0, len(names))
		for name := range names {
			list = append(list, name)
		}
		if err := e.Space.EnsureSkills(ctx, uid, item, hash, "", list, b); err != nil {
			slog.WarnContext(ctx, "skills: space", "item", item, "err", err)
		}
	}
}

func (e *Engine) bundle(hash string) func(ctx context.Context) ([]byte, error) {
	return func(ctx context.Context) ([]byte, error) { return e.Catalog.Bundle(ctx, hash) }
}

func (e *Engine) open(ctx context.Context, op Operator, req agent.SessionRequest) (agent.SessionResponse, error) {
	var b func(ctx context.Context) ([]byte, error)
	if req.Skills != nil && req.Skills.Hash != "" {
		b = e.bundle(req.Skills.Hash)
	}
	return op.Open(ctx, req, b)
}

// acquire gets the pod of the owner for one turn; agentpods.ErrQueued means
// the turn waits and comes back as the same Kafka event.
func (e *Engine) acquire(ctx context.Context, owner uuid.UUID, t agentpods.Turn) (*agentpods.Lease, error) {
	if e.Pods == nil {
		return agentpods.Local(e.Op), nil
	}
	return e.Pods.Acquire(ctx, owner, t)
}

// ─── conversation sessions ──────────────────────────────────────────

type convSession struct {
	ID          uuid.UUID
	OpSession   string
	PersonaHash string
	Model       string
	OpenedAt    time.Time
	Generation  int64
	// ContextTokens of ContextWindow: the fill after the last run (R3).
	ContextTokens, ContextWindow int64
	// Fresh: the session was opened for this turn (the first-token metric).
	Fresh bool
	// MCPHash is the fingerprint of the catalog items the session was opened with.
	MCPHash string
	// MCPRetryAt is when the session was last opened because a server of the
	// session gave no tools (FTR.NAB.CMN-0001 tech §9); nil — never.
	MCPRetryAt *time.Time
	// SkillsHash is the content hash of the skills bundle the session opened with.
	SkillsHash string
}

func snapshotKey(conv uuid.UUID) string { return "sessions/" + conv.String() + ".jsonl" }

func sessionSkillsHash(req agent.SessionRequest) string {
	if req.Skills != nil {
		return req.Skills.Hash
	}
	return ""
}

// sessionModelKey is the fingerprint of the model of an open session:
// connection/model/thinking/codemode bit and, when the connection forwards
// the user's email, a hash of the email (FTR.NAB.CMN-0012 A4).
func sessionModelKey(m agent.ModelSpec) string { return sessionModelKeyFor(m, "") }

func sessionModelKeyFor(m agent.ModelSpec, email string) string {
	bit := "c0"
	if m.Codemode() {
		bit = "c1"
	}
	return m.ConnectionID + "/" + m.ModelID + "/" + m.Thinking + "/" + bit + identitySuffix(m, email)
}

func identitySuffix(m agent.ModelSpec, email string) string {
	if !m.SendUserEmail {
		return ""
	}
	email = strings.ToLower(strings.TrimSpace(email))
	if email == "" {
		return ""
	}
	h := sha256.Sum256([]byte(email))
	return "#" + hex.EncodeToString(h[:8])
}

// sessionCodemodeBit is the codemode bit of a session fingerprint; "" for a
// fingerprint of a session opened before the bit existed.
func sessionCodemodeBit(key string) string {
	if i := strings.Index(key, "#"); i >= 0 {
		key = key[:i]
	}
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[i+1:]
	}
	return ""
}

func sessionIdentity(key string) string {
	if i := strings.Index(key, "#"); i >= 0 {
		return key[i:]
	}
	return ""
}

// canPatchSession reports whether a model change of an open session is a live
// patch (same connection and codemode bit) rather than a reopen from snapshot.
func canPatchSession(sessModel string, m agent.ModelSpec) bool {
	return canPatchSessionFor(sessModel, m, "")
}

func canPatchSessionFor(sessModel string, m agent.ModelSpec, email string) bool {
	return sessionIdentity(sessModel) == identitySuffix(m, email) &&
		strings.SplitN(sessModel, "/", 2)[0] == m.ConnectionID &&
		sessionCodemodeBit(sessModel) == sessionCodemodeBit(sessionModelKeyFor(m, email))
}

func (e *Engine) loadSession(ctx context.Context, conv uuid.UUID) (*convSession, error) {
	var s convSession
	var model *string
	err := e.Pool.QueryRow(ctx, `SELECT id, COALESCE(operator_session,''), COALESCE(persona_hash,''), model, last_active_at, COALESCE(pod_generation, 0),
		context_tokens, context_window, mcp_hash, mcp_retry_at, COALESCE(skills_hash,'')
		FROM harness_sessions WHERE conversation_id = $1 AND closed_at IS NULL`, conv).Scan(&s.ID, &s.OpSession, &s.PersonaHash, &model, &s.OpenedAt, &s.Generation,
		&s.ContextTokens, &s.ContextWindow, &s.MCPHash, &s.MCPRetryAt, &s.SkillsHash)
	if postgres.IsNoRows(err) {
		return nil, nil
	}
	if model != nil {
		s.Model = *model
	}
	return &s, err
}

// mcpRetryEvery is the pause between two opens of a session whose server gave
// no tools: a server that stays down does not reopen the session on every turn,
// a server that comes back is picked up within this pause (FTR.NAB.CMN-0001
// tech §9).
const mcpRetryEvery = 5 * time.Minute

// ensureSession opens the harness session of a conversation, restoring it
// from the S3 snapshot (CONV-07/08) or seeding it with the recent history.
func (e *Engine) ensureSession(ctx context.Context, lease *agentpods.Lease, conv uuid.UUID, b *built, fresh bool) (*convSession, error) {
	op := lease.Operator()
	cur, err := e.loadSession(ctx, conv)
	if err != nil {
		return nil, err
	}
	// LC-06: a session of a previous start of the pod went with that pod.
	gone := cur != nil && cur.Generation != lease.Generation()
	// FTR.NAB.CHAT-0002 tech §3.3: the tools of the catalog are listed when a
	// session opens; a session whose items changed opens again from its snapshot
	stale := cur != nil && cur.MCPHash != b.mcpHash
	// FTR.NAB.CMN-0001 tech §9: a server that failed to give its tools at the
	// open of the session opens it again — at once, then after the pause
	retry := cur != nil && b.mcpRetry && (cur.MCPRetryAt == nil || time.Since(*cur.MCPRetryAt) >= mcpRetryEvery)
	if cur != nil && !fresh && !gone && !stale && !retry && cur.OpSession != "" && time.Since(cur.OpenedAt) < e.Cfg.SessionMaxAge {
		if want := sessionSkillsHash(b.req); want != cur.SkillsHash {
			_, _ = e.Pool.Exec(ctx, `UPDATE harness_sessions SET skills_hash = $2 WHERE id = $1`, cur.ID, want)
			cur.SkillsHash = want
		}
		return cur, nil
	}
	if cur != nil {
		if cur.OpSession != "" && !gone {
			_ = op.Close(ctx, cur.OpSession)
		}
		_, _ = e.Pool.Exec(ctx, `UPDATE harness_sessions SET closed_at = now() WHERE id = $1`, cur.ID)
	}
	var carried contextCarry
	if cur != nil {
		carried = contextCarry{cur.ContextTokens, cur.ContextWindow}
	}
	req := b.req
	if snap, err := storage.ReadAll(ctx, e.S3, snapshotKey(conv)); err == nil && len(snap) > 0 {
		req.Snapshot = snap
	} else {
		req.History = e.history(ctx, conv, b.persona.User.Timezone)
	}
	resp, err := e.open(ctx, op, req)
	if err != nil && req.Snapshot != nil {
		var skills *agent.SkillsError
		if errors.As(err, &skills) {
			slog.WarnContext(ctx, "skills bundle unavailable", "conversation", conv, "err", err)
		} else {
			// a snapshot Pi cannot read: start over with the history
			slog.WarnContext(ctx, "restore from snapshot failed, seeding with history", "conversation", conv, "err", err)
			req.Snapshot = nil
			req.History = e.history(ctx, conv, b.persona.User.Timezone)
			resp, err = e.open(ctx, op, req)
		}
	}
	if err != nil {
		return nil, err
	}
	now := time.Now()
	s := &convSession{OpSession: resp.SessionID, PersonaHash: b.persona.Hash(), Model: sessionModelKeyFor(b.model, b.req.LLMUserEmail),
		OpenedAt: now, Generation: lease.Generation(), Fresh: true, MCPHash: b.mcpHash, SkillsHash: sessionSkillsHash(b.req)}
	if b.mcpRetry {
		s.MCPRetryAt = &now
	}
	if req.Snapshot != nil { // the restored session has the context of the closed one
		s.ContextTokens, s.ContextWindow = carried.Tokens, carried.Window
	}
	const ins = `INSERT INTO harness_sessions (conversation_id, harness, operator_session, persona_hash, model, snapshot_key, pod_generation, context_tokens, context_window, mcp_hash, mcp_retry_at, skills_hash)
		VALUES ($1,'pi',$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING id`
	err = e.Pool.QueryRow(ctx, ins, conv, s.OpSession, s.PersonaHash, s.Model, snapshotKey(conv), s.Generation, s.ContextTokens, s.ContextWindow, s.MCPHash, s.MCPRetryAt, s.SkillsHash).Scan(&s.ID)
	if postgres.IsUniqueViolation(err) {
		_, _ = e.Pool.Exec(ctx, `UPDATE harness_sessions SET closed_at = now() WHERE conversation_id = $1 AND closed_at IS NULL`, conv)
		err = e.Pool.QueryRow(ctx, ins, conv, s.OpSession, s.PersonaHash, s.Model, snapshotKey(conv), s.Generation, s.ContextTokens, s.ContextWindow, s.MCPHash, s.MCPRetryAt, s.SkillsHash).Scan(&s.ID)
	}
	return s, err
}

func (e *Engine) saveSnapshot(ctx context.Context, op Operator, conv uuid.UUID, opSession string) {
	snap, err := op.Snapshot(ctx, opSession)
	if err != nil || len(snap) == 0 {
		return
	}
	if err := e.S3.Put(ctx, snapshotKey(conv), bytes.NewReader(snap), int64(len(snap)), "application/x-ndjson"); err != nil {
		slog.WarnContext(ctx, "save session snapshot", "conversation", conv, "err", err)
	}
	_, _ = e.Pool.Exec(ctx, `UPDATE harness_sessions SET last_active_at = now() WHERE conversation_id = $1 AND closed_at IS NULL`, conv)
}

// contextCarry is the fill of a closed session carried to the session
// restored from its snapshot.
type contextCarry struct{ Tokens, Window int64 }

// ─── the stream of a turn ───────────────────────────────────────────

// collector turns the operator's events into the answer, tool steps,
// usage and audit.
type collector struct {
	e        *Engine
	ctx      context.Context
	uid      uuid.UUID
	msgID    uuid.UUID
	conv     uuid.UUID
	stream   bool // publish deltas to the user
	audit    ledger.Entry
	secrets  []string
	usage    ledger.UsageRow
	text     strings.Builder
	pending  strings.Builder
	lastPush time.Time
	lastSave time.Time
	steps    []chat.ToolStep
	parents  map[string]string // child call id → parent call id (codemode scripts)
	args     map[string]string
	failure  *agent.Event
	total    agent.Usage
	// FTR.NAB.CHAT-0001 R2, R3: compactions the harness made in the run and
	// the fill of the context after it.
	compactions                  []agent.Event
	contextTokens, contextWindow int64
	onEvent                      func(agent.Event)
	// costUnknown marks the usage of a turn on a model without a known price (FTR.HMR.DEV-0004 R6).
	costUnknown bool
	// first is called once, with the first piece of the answer.
	first func()
	// FTR.NAB.CMN-0010: the stall detector of the turn. abort stops the running
	// prompt; stalled is the reason once it fired; wrapup marks the final
	// request, where any tool call ends the turn (R4).
	stall                *stallDetector
	stallKind            string
	stalled, stalledTool string
	stopReason           string
	outputTokens         int64
	reasoningTokens      int64
	wrapup               bool
	abort                func()
	// The silence watchdog (FTR.NAB.CMN-0010 R10): the moment of the last
	// event of the operator, the tools running now (a running tool is not
	// silence) and the mark that the watchdog fired.
	lastEvent    atomic.Int64
	toolInFlight atomic.Int32
	silent       atomic.Bool
}

// touch marks an event of the operator: the silence watchdog counts from it.
func (c *collector) touch() { c.lastEvent.Store(time.Now().UnixNano()) }

// quiet reports how long the operator has brought no events and whether a tool
// runs now: the turn waits for a running tool, and that is not silence.
func (c *collector) quiet() (time.Duration, bool) {
	return time.Since(time.Unix(0, c.lastEvent.Load())), c.toolInFlight.Load() > 0
}

func stepTitle(server, tool string) string {
	if server == "" {
		return tool
	}
	return server + ": " + tool
}

func (c *collector) flush() {
	if c.pending.Len() == 0 || !c.stream {
		return
	}
	c.e.publish(c.ctx, events.MessageDelta, c.uid, map[string]any{"messageId": c.msgID, "conversationId": c.conv, "delta": c.pending.String()})
	c.pending.Reset()
	c.lastPush = time.Now()
	// a page opened again in the middle of the turn shows the answer as it stands; the saved copy follows it
	// once a second, the events keep the open pages (FTR.NAB.CHAT-0001 R11, tech §4)
	if time.Since(c.lastSave) > time.Second {
		c.save()
	}
}

// save stores the answer as it is being written: the history of a conversation read in the middle of a turn, or after
// a visit to another section of the site, has the text and the steps of the turn so far, not an empty message.
func (c *collector) save() {
	if !c.stream || c.msgID == uuid.Nil {
		return
	}
	c.e.Chat.Progress(c.ctx, c.msgID, c.text.String(), c.steps)
	c.lastSave = time.Now()
}

func (c *collector) handle(ev agent.Event) {
	c.touch() // FTR.NAB.CMN-0010 R10: the silence watchdog counts the events of the operator
	switch ev.Type {
	case agent.EventToolCall:
		c.toolInFlight.Add(1)
	case agent.EventToolResult:
		if c.toolInFlight.Add(-1) < 0 {
			c.toolInFlight.Store(0)
		}
	}
	if (ev.Type == agent.EventToolCall || ev.Type == agent.EventToolResult) && ev.Parent != "" {
		if c.parents == nil {
			c.parents = map[string]string{}
		}
		c.parents[ev.ID] = ev.Parent
	}
	if ev.Type == agent.EventUsage && c.costUnknown { // FTR.HMR.DEV-0004 R6: zero is not free
		f := false
		ev.CostKnown = &f
	}
	if c.onEvent != nil {
		c.onEvent(ev)
	}
	if c.first != nil && (ev.Type == agent.EventTextDelta || ev.Type == agent.EventThinkingDelta) {
		c.first()
		c.first = nil
	}
	if ev.Of != "" { // a tool of a subagent: audited, not a step of the answer
		c.subagentTool(ev)
		return
	}
	switch ev.Type {
	case agent.EventTextDelta:
		c.text.WriteString(ev.Delta)
		c.pending.WriteString(ev.Delta)
		if time.Since(c.lastPush) > 120*time.Millisecond {
			c.flush()
		}
	case agent.EventToolCall:
		if c.wrapup {
			c.abortTurn()
		}
		c.flush()
		server, tool := ledger.SplitTool(ev.Name)
		if c.args == nil {
			c.args = map[string]string{}
		}
		c.args[ev.ID] = string(ev.Args)
		st := chat.ToolStep{ID: ev.ID, Server: server, Tool: tool, Summary: stepTitle(server, tool), Status: "running"}
		c.steps = append(c.steps, st)
		c.save()
		if c.stream {
			c.e.publish(c.ctx, events.ToolStep, c.uid, map[string]any{"messageId": c.msgID, "conversationId": c.conv, "step": st})
		}
	case agent.EventToolResult:
		server, tool := ledger.SplitTool(ev.Name)
		status, result := "done", "ok"
		var errText *string
		if ev.IsError {
			status, result = "error", "error"
			t := ev.Summary
			errText = &t
		}
		for i := range c.steps {
			if c.steps[i].ID == ev.ID {
				c.steps[i].Status = status
				if s := firstLine(ev.Summary); s != "" {
					c.steps[i].Summary = stepTitle(server, tool) + " — " + clip(s, 140)
				}
				c.save()
				if c.stream {
					c.e.publish(c.ctx, events.ToolStep, c.uid, map[string]any{"messageId": c.msgID, "conversationId": c.conv, "step": c.steps[i]})
				}
			}
		}
		a := c.audit
		a.Tool, a.Result, a.Error = tool, result, errText
		if server != "" {
			a.Server = &server
		}
		c.e.Ledger.Audit(c.ctx, a, c.args[ev.ID], c.secrets) // AUD-01
		c.observeStall(ev)
	case agent.EventUsage:
		c.total.Add(ev.Usage)
		u := c.usage
		u.Usage = ev.Usage
		c.e.Ledger.Usage(c.ctx, u)
	case agent.EventSubagent: // FTR.NAB.CMN-0009 R8, R9: the task in the step of its call, its cost in the answer
		if sa := ev.Subagent; sa != nil {
			c.subagent(*sa)
		}
		if !ev.IsZero() {
			c.handle(agent.Event{Type: agent.EventUsage, Usage: ev.Usage})
		}
	case agent.EventError:
		if c.stalled != "" || c.silent.Load() { // FTR.NAB.CMN-0010 R4, R10: the abort of the detector or of the watchdog during a request to the model
			return
		}
		ev := ev
		c.failure = &ev
	case agent.EventCompaction:
		c.compactions = append(c.compactions, ev)
	case agent.EventContext:
		c.contextTokens, c.contextWindow = ev.ContextTokens, ev.ContextWindow
	case agent.EventSettled:
		c.stopReason, c.outputTokens, c.reasoningTokens = ev.StopReason, ev.OutputTokens, ev.ReasoningTokens
	}
}

// auditModelError records a failed turn in the audit (FTR.NAB.CMN-0001 R28): the class of the provider's error
// and the message of the provider next to the tool calls, so an administrator sees what the model answered. The
// text of the conversation stays out of the audit, as in R30.
func (c *collector) auditModelError(class, text string) {
	a := c.audit
	a.Tool, a.Result = "model", "error"
	if text != "" {
		t := text
		a.Error = &t
	}
	c.e.Ledger.Audit(c.ctx, a, class, c.secrets)
}

// answerSteps is the steps of the answer: a codemode call whose script called
// other tools is not shown beside them, a script without tool calls stays.
func (c *collector) answerSteps() []chat.ToolStep {
	if len(c.parents) == 0 {
		return c.steps
	}
	parent := make(map[string]bool, len(c.parents))
	for _, p := range c.parents {
		parent[p] = true
	}
	out := make([]chat.ToolStep, 0, len(c.steps))
	for _, st := range c.steps {
		if st.Server == "" && st.Tool == "codemode" && parent[st.ID] {
			continue
		}
		out = append(out, st)
	}
	return out
}

// subagentTool audits a tool call of a subagent like one of the agent
// (FTR.NAB.CMN-0009 R9).
func (c *collector) subagentTool(ev agent.Event) {
	key := ev.Of + ":" + ev.ID
	if ev.Type == agent.EventToolCall {
		if c.args == nil {
			c.args = map[string]string{}
		}
		c.args[key] = string(ev.Args)
		return
	}
	server, tool := ledger.SplitTool(ev.Name)
	mark := ev.Of + " " + c.taskDescription(ev.Of) // R9: the call and the task the user saw
	mark = strings.TrimSpace(mark)
	a := c.audit
	a.Tool, a.Result, a.Subagent = tool, "ok", &mark
	if ev.IsError {
		t := ev.Summary
		a.Result, a.Error = "error", &t
	}
	if server != "" {
		a.Server = &server
	}
	c.e.Ledger.Audit(c.ctx, a, c.args[key], c.secrets)
	delete(c.args, key)
}

// taskDescription is the description of the task "<call>/<task>" in the
// step of its call, "" — not known yet.
func (c *collector) taskDescription(of string) string {
	call, n, _ := strings.Cut(of, "/")
	for _, st := range c.steps {
		if st.ID != call {
			continue
		}
		for _, t := range st.Subagents {
			if strconv.Itoa(t.Task) == n {
				return t.Description
			}
		}
	}
	return ""
}

// subagent puts the state of a task into the step of its call.
func (c *collector) subagent(sa agent.SubagentState) {
	for i := range c.steps {
		if c.steps[i].ID != sa.Call {
			continue
		}
		t := chat.SubagentTask{Task: sa.Task, Description: sa.Description, State: sa.State, Tools: sa.Tools, Error: sa.Error, Result: sa.Result}
		list := c.steps[i].Subagents
		j := slices.IndexFunc(list, func(x chat.SubagentTask) bool { return x.Task == sa.Task })
		if j < 0 {
			list = append(list, t)
			slices.SortFunc(list, func(a, b chat.SubagentTask) int { return a.Task - b.Task })
		} else {
			list[j] = t
		}
		c.steps[i].Subagents = list
		if c.stream {
			c.e.publish(c.ctx, events.ToolStep, c.uid, map[string]any{"messageId": c.msgID, "conversationId": c.conv, "step": c.steps[i]})
		}
		return
	}
}

// deadline is the end of the turn the operator keeps subagents within.
func deadline(ctx context.Context) time.Time {
	d, _ := ctx.Deadline()
	return d
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return s
}

func clip(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// ─── personal turns ─────────────────────────────────────────────────

// HandleInbound answers one user message (a Kafka handler of nabu.inbound).
func (e *Engine) HandleInbound(ctx context.Context, key, value []byte) error {
	var in chat.Inbound
	if err := json.Unmarshal(value, &in); err != nil {
		return nil // malformed: drop
	}
	unlock := e.lock(in.ConversationID)
	defer unlock()
	u, err := e.Users.Get(ctx, in.UserID)
	if err != nil {
		return err
	}
	if u == nil {
		e.Chat.Start(ctx, in.MessageID) // FTR.NAB.CHAT-0004 tech §3: nobody answers, it does not wait
		return nil
	}
	if in.Command != "" { // FTR.NAB.CHAT-0001 R1, R2
		return e.handleCommand(ctx, key, value, in, u)
	}
	turn := agentpods.Turn{Kind: agentpods.KindMessage, Ref: "m:" + in.MessageID.String(), Topic: kafka.TopicInbound, Key: string(key),
		Value: value, ConversationID: in.ConversationID, MessageID: in.MessageID, Channel: in.Channel}
	if in.RetryOf != nil {
		turn.Ref += ":r:" + in.RetryOf.String()
	}
	userMsg, err := e.Chat.Message(ctx, in.UserID, in.MessageID)
	if err != nil {
		e.Pods.Drop(ctx, u.ID, turn.Ref) // nobody will run it: the later turns of the owner go on
		return nil
	}
	if in.RetryOf == nil && e.Chat.Cancelled(ctx, userMsg.ID) { // FTR.NAB.CHAT-0004 R3: no pod for a cancelled message
		e.Pods.Drop(ctx, u.ID, turn.Ref)
		return nil
	}
	// At-least-once delivery: an answered message is not answered again. An
	// answer left unfinished by a turn that lost its pod does not count: the
	// turn waits in the queue to continue it (agent_queue.resume). Any other
	// unfinished answer was left by a turn that died: this delivery closes it
	// (FTR.NAB.CHAT-0004 R13) instead of leaving the conversation busy forever.
	if in.RetryOf == nil {
		finished, unfinished, err := e.Chat.Answers(ctx, userMsg.ID)
		if err != nil {
			return err
		}
		for _, id := range unfinished {
			e.closeAnswer(ctx, u, in.Channel, id)
		}
		if finished || len(unfinished) > 0 {
			e.Chat.Start(ctx, userMsg.ID)
			e.Pods.Drop(ctx, u.ID, turn.Ref)
			return nil
		}
	}
	// The pod of the owner (FTR.NAB.CMN-0004): without one the turn waits in
	// the queue and this event comes back when the pod is ready.
	lease := agentpods.Local(e.Op)
	if u.Status != "blocked" && u.Status != "archived" {
		lease, err = e.acquire(ctx, u.ID, turn)
		if errors.Is(err, agentpods.ErrQueued) {
			// FTR.NAB.CHAT-0004 R3: the message waits for a place in the pod — it is
			// in the queue and may be cancelled, as the listing shows it
			if in.RetryOf == nil && userMsg.Queued {
				e.publish(ctx, events.MessageCreated, u.ID, userMsg)
			}
			return nil
		}
		if err != nil {
			return err
		}
		defer lease.Release(ctx)
	}
	// FTR.NAB.CHAT-0004 R2, R3: the message leaves the queue when its turn has
	// a pod; until then the user may cancel it. A retry and the continuation
	// of an answer after a lost pod were started before.
	if in.RetryOf == nil && lease.Resume == uuid.Nil && e.Chat.Start(ctx, userMsg.ID) {
		e.Pods.Drop(ctx, u.ID, turn.Ref)
		return nil
	}
	// R17: the time to the first piece of the answer counts from the message,
	// for a retry — from the retry.
	asked := userMsg.CreatedAt
	if in.RetryOf != nil {
		asked = time.Now()
	}
	ctx, cancel := context.WithTimeout(ctx, e.Cfg.TurnTimeout)
	defer cancel()
	var asst *chat.Message
	if lease.Resume != uuid.Nil {
		asst, _ = e.Chat.Message(ctx, in.UserID, lease.Resume) // R5: the answer the lost pod did not begin
	}
	if asst == nil {
		if asst, err = e.Chat.AddAssistant(ctx, in.ConversationID, in.Channel, &userMsg.ID, "", in.RetryOf); err != nil {
			return err
		}
		e.publish(ctx, events.MessageCreated, u.ID, asst)
	}
	if u.Status == "blocked" || u.Status == "archived" {
		e.fail(ctx, u, asst.ID, in.Channel, "user_blocked", "Access to the agent is closed for this user.", nil)
		return nil
	}
	started := time.Now()
	mctx := parseContext(in.Context)
	var seg *segmenter
	if domain.Messenger(in.Channel) && e.Chat.Source(ctx, in.ConversationID) != "email" {
		prefix := ""
		if ga := e.group(ctx, u); ga != nil {
			prefix = "**" + ga.Name + " " + groupMark(u.Language) + "**\n\n" // design §5 #4: the group agent signs its answers
		}
		seg = newSegmenter(ctx, e, u.ID, in.Channel, prefix) // R14: the text before a tool goes at once
		if ad := e.Adapters[in.Channel]; ad != nil {
			if chatID, ok := e.chatOf(ctx, u, in.Channel); ok {
				tctx, stop := context.WithCancel(ctx)
				defer stop()
				go func() {
					t := time.NewTicker(4 * time.Second) // tech §7: typing every 4 seconds until the answer
					defer t.Stop()
					for {
						ad.Typing(tctx, chatID)
						select {
						case <-tctx.Done():
							return
						case <-t.C:
						}
					}
				}()
			}
		}
	}
	text, images := e.promptOf(ctx, u, userMsg, in)
	if e.Chat.LastStopped(ctx, in.ConversationID, asst.ID) { // FTR.NAB.CHAT-0004 R10
		text = "[The user stopped your previous answer.]\n" + text
	}
	var author *uuid.UUID
	if mctx.Group != nil && mctx.Group.AuthorID != uuid.Nil {
		author = &mctx.Group.AuthorID
	}
	skill := ""
	if userMsg.Skill != nil {
		skill = *userMsg.Skill
	}
	var override *models.Choice
	if in.ModelConnectionID != "" && in.Model != "" {
		if cid, err := uuid.Parse(in.ModelConnectionID); err == nil {
			override = &models.Choice{ConnectionID: cid, Model: in.Model}
		}
	}
	res := e.personalTurn(ctx, lease, asked, u, in.ConversationID, asst.ID, in.Channel, in.ClientID, text, images, author, seg, skill, override, in.PluginID, in.PluginKind)
	// FTR.NAB.CHAT-0004 R13: the end of the turn — the answer, its events and
	// its delivery — is written outside the timeout of the turn. A turn that
	// ran out of time used to fail to store its own result, and its answer
	// stayed streaming forever.
	ctx, finishCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer finishCancel()
	if res.podLost {
		// R5, LC-04: the pod went away before the answer began — the turn goes
		// back to the queue and continues this answer in a new pod.
		if err := e.Pods.Requeue(ctx, lease, turn, asst.ID); err == nil {
			return nil
		}
		slog.WarnContext(ctx, "requeue a turn", "conversation", in.ConversationID, "err", err)
	}
	status := res.status()
	if status == "stopped" { // FTR.NAB.CHAT-0004 R9: what was written stays, without an error
		res.errClass, res.errText = "", ""
	}
	final, err := e.Chat.Finish(ctx, asst.ID, res.text, status, res.steps, res.errClass, res.errText)
	if err != nil {
		// R13: the last attempt — an answer must not stay streaming forever.
		slog.ErrorContext(ctx, "finish an answer", "message", asst.ID, "err", err)
		e.closeAnswer(ctx, u, in.Channel, asst.ID)
		return nil
	}
	final.Retryable = status != "done"
	metrics.Turns.WithLabelValues(channelLabel(in.Channel), turnLabel[status]).Inc()
	if status == "failed" {
		e.publish(ctx, events.ChatError, u.ID, map[string]any{"messageId": asst.ID, "conversationId": in.ConversationID,
			"errorClass": res.errClass, "retryable": retryable(res.errClass), "text": res.errText})
	}
	e.publish(ctx, events.MessageDone, u.ID, final)
	switch {
	case e.Chat.Source(ctx, in.ConversationID) == "email":
		// R8: a letter in the thread when the bot was the only recipient,
		// otherwise the topic with an unread mark; a failure goes by letter too
		// so the user sees what happened without opening the site.
		if e.Mail != nil && (status == "done" || status == "failed") {
			text := res.text
			files := e.outFiles(u.ID, final.Attachments)
			if status == "failed" {
				text = errorText(u.Language, res.errClass)
				files = nil
			}
			if err := e.Mail.Reply(context.WithoutCancel(ctx), u.ID, in.ConversationID, text, files, started); err != nil {
				slog.WarnContext(ctx, "mail reply", "conversation", in.ConversationID, "err", err)
			}
		}
	case domain.Messenger(in.Channel):
		// R14: what the agent wrote before its tools went already; the rest follows
		out := seg.rest()
		switch status {
		case "stopped": // FTR.NAB.CHAT-0004 tech §3
			out = strings.TrimSpace(out + "\n\n" + channels.T(u.Language, "answer.stopped"))
		case "failed":
			out = errorText(u.Language, res.errClass)
		}
		e.deliver(ctx, u.ID, in.Channel, out)
		if status != "failed" {
			e.deliverFiles(ctx, u.ID, in.Channel, final.Attachments) // FTR.NAB.CHAT-0001 R33: the files go after the text
		}
	}
	return nil
}

func groupMark(lang string) string {
	if lang == "ru" {
		return "(групповой)"
	}
	return "(group)"
}

func channelLabel(ch string) string {
	if i := strings.IndexByte(ch, ':'); i > 0 {
		return ch[:i]
	}
	return ch
}

// retryable: every failed answer keeps «Retry» (R30); after an
// administrator fixes the connection the retry succeeds (CONV-09).
func retryable(string) bool { return true }

// emptyAnswerClass is the class of a turn that ended without visible text,
// tool steps and attachments: an exhausted output limit is told apart from
// other empty answers (FTR.NAB.CMN-0001 R21).
func emptyAnswerClass(stopReason string) string {
	if stopReason == "length" {
		return string(agent.ErrOutputLimit)
	}
	return string(agent.ErrEmptyAnswer)
}

// closeAnswer closes an answer that no turn writes any more (FTR.NAB.CHAT-0004
// R13): the user sees the failure and the Retry button, and the conversation
// stops waiting for the answer. The text and the steps the turn wrote stay.
func (e *Engine) closeAnswer(ctx context.Context, u *users.User, ch string, id uuid.UUID) {
	const text = "the turn did not finish: the worker stopped while the answer was being written"
	class := string(agent.ErrAgentCrashed)
	final, err := e.Chat.Fail(ctx, id, class, text)
	if err != nil {
		slog.WarnContext(ctx, "close an abandoned answer", "message", id, "err", err)
		return
	}
	if final == nil {
		return // another turn closed the answer meanwhile
	}
	e.announceClosed(ctx, u.ID, final, class, text)
	if domain.Messenger(ch) {
		e.deliver(ctx, u.ID, ch, errorText(u.Language, class))
	}
}

// announceClosed tells the site that an answer is over and why: the failure of
// its turn (FTR.NAB.CHAT-0004 R13).
func (e *Engine) announceClosed(ctx context.Context, uid uuid.UUID, m *chat.Message, class, text string) {
	m.Retryable = true
	e.publish(ctx, events.ChatError, uid, map[string]any{"messageId": m.ID, "conversationId": m.ConversationID,
		"errorClass": class, "retryable": true, "text": text})
	e.publish(ctx, events.MessageDone, uid, m)
}

// CloseStaleAnswers closes the answers that a dead turn left streaming
// (FTR.NAB.CHAT-0004 R13): the sweeper of the worker calls it. The age comes
// from the timeout of a turn: a live turn finishes its answer within it.
func (e *Engine) CloseStaleAnswers(ctx context.Context) {
	const text = "the turn did not finish within its time"
	class := string(agent.ErrAgentCrashed)
	closed, err := e.Chat.CloseStale(ctx, chat.TurnStale(e.Cfg.TurnTimeout), class, text, 200)
	if err != nil {
		slog.WarnContext(ctx, "close stale answers", "err", err)
		return
	}
	for _, a := range closed {
		e.announceClosed(ctx, a.UserID, &a.Message, class, text)
		if !domain.Messenger(a.Channel) {
			continue
		}
		u, err := e.Users.Get(ctx, a.UserID)
		if err != nil || u == nil {
			continue
		}
		e.deliver(ctx, a.UserID, a.Channel, errorText(u.Language, class))
	}
}

func (e *Engine) fail(ctx context.Context, u *users.User, msgID uuid.UUID, ch, class, text string, steps []chat.ToolStep) {
	final, err := e.Chat.Finish(ctx, msgID, "", "failed", steps, class, text)
	if err != nil {
		// R13: a failed answer is no reason to leave the answer streaming.
		slog.WarnContext(ctx, "fail an answer", "message", msgID, "err", err)
		if final, err = e.Chat.Fail(ctx, msgID, class, text); err != nil || final == nil {
			return
		}
	}
	e.publish(ctx, events.ChatError, u.ID, map[string]any{"messageId": msgID, "conversationId": final.ConversationID, "errorClass": class, "retryable": false, "text": text})
	e.publish(ctx, events.MessageDone, u.ID, final)
	if domain.Messenger(ch) {
		e.deliver(ctx, u.ID, ch, errorText(u.Language, class))
	}
}

// FileWaiter is the wait of a file of the space for the working copy of the sandbox.
type FileWaiter interface {
	WaitFor(ctx context.Context, uid uuid.UUID, p string, timeout time.Duration) (space.File, error)
}

// attachmentsWait bounds the wait of the files of a message for the working copy:
// the sandbox pulls the space every 15 seconds, so the file of a message is there
// within one pull — or the turn says how to wait for it (FTR.NAB.CMN-0001 SPC-09).
const attachmentsWait = 10 * time.Second

// attachmentPrompt is one attachment of a message: the file in the space and what
// the prompt says about it.
type attachmentPrompt struct {
	name, mime string
	size       int64
	// path is the path in the space; "" — the file did not reach the space.
	path string
	// inline — the image went into the model itself, so the working copy is not
	// waited for: an image the model does not take is read from the space instead,
	// and `read` names the wait of the file (SPC-09).
	inline bool
	// text is the content of a small text file, already in the prompt.
	text string
}

// line is the line of the prompt about the attachment: the content of a small text
// file, or the path in the space with the advice when the working copy did not have
// it in time.
func (a attachmentPrompt) line(present bool) string {
	switch {
	case a.text != "":
		return fmt.Sprintf("[Attached file %s]\n%s", a.name, a.text)
	case a.path == "":
		return fmt.Sprintf("[The user attached %s (%s, %d bytes).]", a.name, a.mime, a.size)
	case present:
		return fmt.Sprintf("[The user attached %s (%s, %d bytes); it is in your space at %s.]", a.name, a.mime, a.size, a.path)
	default:
		return fmt.Sprintf("[The user attached %s (%s, %d bytes); it is in your space at %s, and the working copy may not have it yet: if reading it fails, call space_wait(\"%s\").]",
			a.name, a.mime, a.size, a.path, a.path)
	}
}

// waitAttachments waits, within one budget for the message, until the working copy
// has the files; it answers the paths that are there. A space without a running
// sandbox is the only copy, so the wait returns at once (SPC-09).
func (e *Engine) waitAttachments(ctx context.Context, uid uuid.UUID, paths []string, budget time.Duration) map[string]bool {
	present := map[string]bool{}
	if e.Files == nil || len(paths) == 0 {
		return present
	}
	deadline := time.Now().Add(budget)
	for i, p := range paths {
		// an equal share each: one file that never comes does not take the budget of
		// the others
		left := time.Until(deadline) / time.Duration(len(paths)-i)
		if left <= 0 {
			metrics.AttachmentWaits.WithLabelValues("timeout").Inc()
			continue
		}
		_, err := e.Files.WaitFor(ctx, uid, p, left)
		switch {
		case err == nil:
			present[p] = true
			metrics.AttachmentWaits.WithLabelValues("present").Inc()
		case errors.Is(err, space.ErrWaitTimeout):
			metrics.AttachmentWaits.WithLabelValues("timeout").Inc()
		default:
			// a cancelled turn or a path of the space: not a file that was late
			metrics.AttachmentWaits.WithLabelValues("failed").Inc()
		}
	}
	return present
}

// promptOf builds the prompt: the channel rules, the context of a client's
// screen (into the instructions of the turn, not into the stored text: R22),
// the text and the attachments (images inline; files copied to the space).
func (e *Engine) promptOf(ctx context.Context, u *users.User, m *chat.Message, in chat.Inbound) (string, []agent.Image) {
	var b strings.Builder
	b.WriteString(channelRules(in.Channel, time.Now(), u.Timezone))
	b.WriteByte('\n')
	mc := parseContext(in.Context)
	if len(in.Context) > 0 && mc.Email == nil && mc.Group == nil && mc.Confirmation == nil {
		b.WriteString("[Context of the user's current screen in " + strings.TrimPrefix(in.Channel, "client:") + ": " + clip(string(in.Context), 8000) + "]\n")
	}
	// the lines of the attachments wait for the working copy: the pull of the sandbox
	// reaches the file a moment after the message is stored (SPC-09)
	var atts []attachmentPrompt
	var images []agent.Image
	for _, a := range m.Attachments {
		var key string
		if err := e.Pool.QueryRow(ctx, `SELECT s3_key FROM attachments WHERE id = $1`, a.ID).Scan(&key); err != nil {
			continue
		}
		inline := false
		if strings.HasPrefix(a.MimeType, "image/") && a.Size <= 5<<20 {
			if data, err := storage.ReadAll(ctx, e.S3, key); err == nil {
				images = append(images, agent.Image{MimeType: a.MimeType, Data: base64.StdEncoding.EncodeToString(data)})
				inline = true
			}
		}
		if e.Space.Enabled {
			rc, err := e.S3.Get(ctx, key)
			if err == nil {
				p := "attachments/" + a.FileName
				_, perr := e.Space.Put(ctx, u.ID, p, rc, a.Size, "user") // R10: attachments land in the space
				rc.Close()
				if perr == nil {
					atts = append(atts, attachmentPrompt{name: a.FileName, mime: a.MimeType, size: a.Size, path: p, inline: inline})
					continue
				}
			}
		}
		if strings.HasPrefix(a.MimeType, "text/") && a.Size <= 200<<10 {
			if data, err := storage.ReadAll(ctx, e.S3, key); err == nil {
				atts = append(atts, attachmentPrompt{name: a.FileName, mime: a.MimeType, size: a.Size, text: clip(string(data), 50000)})
				continue
			}
		}
		atts = append(atts, attachmentPrompt{name: a.FileName, mime: a.MimeType, size: a.Size})
	}
	var pending []string
	for _, a := range atts {
		if a.path != "" && !a.inline {
			pending = append(pending, a.path)
		}
	}
	present := e.waitAttachments(ctx, u.ID, pending, attachmentsWait)
	for _, a := range atts {
		b.WriteString(a.line(a.inline || present[a.path]))
		b.WriteByte('\n')
	}
	if m.Voice { // FTR.NAB.CHAT-0001 R21
		b.WriteString("[Voice message: the text below was recognized from speech and may contain recognition errors.]\n")
	}
	switch {
	case mc.Email != nil:
		b.WriteString(emailPrompt(mc, m.Text))
	case mc.Group != nil:
		b.WriteString(groupPrompt(mc, m.Text))
	default:
		b.WriteString(m.Text)
	}
	return b.String(), images
}

type turnResult struct {
	text, errClass, errText string
	steps                   []chat.ToolStep
	// podLost: the pod of the owner went away before the answer began; the
	// caller may put the turn back into the queue.
	podLost bool
	// stopped: the user stopped the answer (FTR.NAB.CHAT-0004 R8).
	stopped bool
	// stalled: the reason the stall detector or the silence watchdog ended the
	// turn (FTR.NAB.CMN-0010 R2, R10); "" — neither did.
	stalled string
}

// turnLabel is the result label of nabu_turns_total by the status of the answer.
var turnLabel = map[string]string{"done": "ok", "failed": "failed", "stopped": "stopped"}

// status is the status of the answer: done, failed, or stopped by the user.
func (r turnResult) status() string {
	switch {
	case r.stopped:
		return "stopped"
	case r.errClass != "":
		return "failed"
	}
	return "done"
}

// podLost reports a failure of the pod itself, not of the turn: the operator
// is not there, or the address belongs to another pod now.
func (e *Engine) podLost(lease *agentpods.Lease, err error) bool {
	if e.Pods == nil || lease.Generation() == 0 || lease.Attempts > 0 || err == nil {
		return false // no pods of owners, or the turn lost a pod already
	}
	var api *agent.APIError
	var busy *agent.BusyError
	var skills *agent.SkillsError
	if errors.As(err, &api) || errors.As(err, &busy) || errors.As(err, &skills) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	return true
}

// modelChanged writes the divider "Model: …" right before the first answer
// of another model in the conversation (FTR.NAB.CHAT-0001 R16, SEL-03): the
// answer that was being written when the user chose finishes on the old one.
func (e *Engine) modelChanged(ctx context.Context, uid, conv, msgID uuid.UUID, ch string, m agent.ModelSpec, name string) {
	prev := e.Chat.PreviousModel(ctx, conv, msgID)
	if prev == "" || prev == name {
		return
	}
	var cid *uuid.UUID
	if id, err := uuid.Parse(m.ConnectionID); err == nil {
		cid = &id
	}
	ev, err := e.Chat.AddEvent(ctx, conv, eventChannel(ch), chat.Event{Kind: chat.EventModel, ConnectionID: cid, Model: m.ModelID, Name: name},
		chat.EventAt{Before: &msgID})
	if err != nil {
		slog.WarnContext(ctx, "model event", "conversation", conv, "err", err)
		return
	}
	e.publish(ctx, events.MessageCreated, uid, ev)
}

// requestClass is the class of a failure to build the session of a turn or a
// command.
func requestClass(ctx context.Context, err error) string {
	if e, ok := apperr.As(err); ok && e.Code == "no_models_granted" { // FTR.NAB.CMN-0007 RES-03
		return e.Code
	}
	if strings.Contains(err.Error(), "agent_not_configured") {
		return "agent_not_configured"
	}
	slog.ErrorContext(ctx, "build session", "err", err)
	return string(agent.ErrAgentCrashed)
}

func (e *Engine) personalTurn(ctx context.Context, lease *agentpods.Lease, asked time.Time, u *users.User, conv, msgID uuid.UUID, ch string, clientID *uuid.UUID, text string, images []agent.Image,
	author *uuid.UUID, seg *segmenter, skill string, override *models.Choice, pluginID, pluginKind string) (res turnResult) {
	b, err := e.personalRequest(ctx, u, conv, nil, nil, "conv "+conv.String()[:8], override)
	if err != nil {
		return turnResult{errClass: requestClass(ctx, err), errText: err.Error()}
	}
	col := &collector{e: e, ctx: ctx, uid: u.ID, msgID: msgID, conv: conv, stream: true, secrets: b.secrets,
		audit: ledger.Entry{AgentKind: "personal", Agent: b.persona.Agent.Name, UserID: &u.ID, ClientID: clientID, Channel: ch}}
	col.touch()
	// FTR.NAB.CMN-0010 R11: a turn that had its session and still ended as no usual answer
	// leaves its reason in the audit. A failure of the request itself is not a turn.
	defer func() { e.auditTurn(ctx, col, res) }()
	if skill != "" && !hasSkill(b.req.Skills, skill) { // FTR.NAB.CHAT-0001 tech §4: the skill set of the session
		return turnResult{errClass: "skill_unavailable", errText: "the skill " + skill + " is not available in this session"}
	}
	if e.Sandboxes != nil && e.Space.Enabled {
		go func() {
			if err := e.Sandboxes.Ensure(context.WithoutCancel(ctx), u.ID); err != nil {
				slog.Warn("sandbox start", "user_id", u.ID, "err", err)
			}
		}()
	}
	connID, _ := uuid.Parse(b.model.ConnectionID)
	col.usage = ledger.UsageRow{UserID: &u.ID, ClientID: clientID, Agent: "", Model: b.model.ModelID, ConnectionID: &connID, PluginID: pluginID, PluginKind: pluginKind}
	if b.group != nil {
		// GR-08: the cost and the audit of a group agent go to the group; the audit names the author
		col.audit.Agent, col.audit.UserID, col.audit.GroupAgentID = b.group.Name+" (group)", author, &b.group.ID
		col.usage = ledger.UsageRow{GroupAgentID: &b.group.ID, Agent: "group agent", Model: b.model.ModelID, ConnectionID: &connID}
	}
	if seg != nil {
		col.onEvent = seg.event
	}
	if b.group != nil {
		e.watchStall(col, "group")
	} else {
		e.watchStall(col, "personal")
	}
	op := lease.Operator()
	stop := e.watchStop(ctx, op, msgID)
	defer stop.end()
	images, text = imagesFor(b.model, images, text, e.Space.Enabled)
	name := b.model.ModelID
	if d := modelDef(b.model); d != nil && d.Name != "" {
		name = d.Name
	}
	e.modelChanged(ctx, u.ID, conv, msgID, ch, b.model, name)
	e.Chat.SetModel(ctx, msgID, name) // R18: the answer names its model
	var sess *convSession
	for attempt := 0; attempt < 2; attempt++ {
		sess, err = e.ensureSession(ctx, lease, conv, b, attempt > 0)
		if err != nil {
			return turnResult{errClass: operatorClass(err), errText: operatorText(err), podLost: e.podLost(lease, err)}
		}
		start := "hot"
		switch {
		case lease.Start != "":
			start = lease.Start // the turn waited for its pod
		case sess.Fresh:
			start = "warm"
		}
		col.first = func() { metrics.TurnFirstToken.WithLabelValues(start).Observe(time.Since(asked).Seconds()) }
		prompt := text
		if sess.PersonaHash != b.persona.Hash() {
			// MEM-02, CONV-01: the open session gets the new profile with this message.
			prompt = b.persona.Update() + "\n\n" + prompt
			_, _ = e.Pool.Exec(ctx, `UPDATE harness_sessions SET persona_hash = $2 WHERE id = $1`, sess.ID, b.persona.Hash())
		}
		if want := sessionModelKeyFor(b.model, b.req.LLMUserEmail); sess.Model != want {
			if canPatchSessionFor(sess.Model, b.model, b.req.LLMUserEmail) {
				if err := op.Patch(ctx, sess.OpSession, agent.PatchRequest{ModelID: b.model.ModelID, Thinking: b.model.Thinking}); err == nil {
					_, _ = e.Pool.Exec(ctx, `UPDATE harness_sessions SET model = $2 WHERE id = $1`, sess.ID, want)
				}
			} else if attempt == 0 {
				continue // another connection or codemode mode: a new session (from the snapshot)
			}
		}
		// R17, CTX-11: a context too large for the model of the turn is compacted first
		if w := modelWindow(b.model); w > 0 && float64(sess.ContextTokens) > autoCompactShare*float64(w) {
			if _, cerr := e.compact(ctx, op, u, b, conv, sess, "", true, ch); cerr != nil {
				slog.WarnContext(ctx, "compaction before the turn", "conversation", conv, "err", cerr)
			}
		}
		if skill != "" { // R5: the skill's instructions come into the context with the request
			prompt = skillPrompt(skill, prompt)
		}
		// FTR.NAB.CHAT-0002 R3: the notices since the last answer come first
		prompt = e.turnNotices(ctx, conv, msgID, u.Timezone) + prompt
		if stop.stopped.Load() {
			break // stopped before the answer began
		}
		stop.session(sess.OpSession)
		openSession := sess.OpSession
		col.abort = func() { _ = op.Abort(context.WithoutCancel(ctx), openSession) }
		// FTR.NAB.CMN-0010 R10: the watchdog covers the request to the model, not
		// the work of the engine before it (a session of a cold pod is slow, and
		// that is not the silence of a model).
		col.touch()
		silence := e.watchSilence(ctx, col)
		err = op.Prompt(stop.ctx, sess.OpSession, agent.PromptRequest{Text: prompt, Images: images, Deadline: deadline(ctx)}, col.handle)
		silence()
		if col.silent.Load() && col.stalled == "" {
			// the answer may have come at the same tick as the check: then the turn
			// is not silent, and the abort is all that happened
			if quiet, _ := col.quiet(); quiet >= e.Cfg.TurnSilenceTimeout {
				col.stalled = stallNoOutput // FTR.NAB.CMN-0010 R10: the abort was the watchdog, not the provider
			}
		}
		if col.stalled != "" {
			break // R4, R10: the detector or the watchdog ended the turn; no second attempt
		}
		if errors.Is(err, agent.ErrSessionGone) || errors.Is(err, agent.ErrStreamBroken) {
			_, _ = e.Pool.Exec(ctx, `UPDATE harness_sessions SET closed_at = now() WHERE id = $1`, sess.ID)
			if col.text.Len() == 0 && len(col.steps) == 0 {
				continue // CONV-08: the session moves to another pod from the snapshot
			}
		}
		break
	}
	if col.stalled != "" && col.stalled != stallNoOutput && err == nil && col.failure == nil && sess != nil && !stop.stopped.Load() { // FTR.NAB.CMN-0010 R4, R5
		e.finishStalled(stop.ctx, op, sess.OpSession, col)
		if !stop.stopped.Load() {
			stallNote(col, u.Language)
		}
	}
	col.flush()
	if sess != nil {
		for _, c := range col.compactions { // R2: compactions the harness made itself
			c.Auto = true
			if _, cerr := e.compactionEvent(ctx, u, conv, ch, c); cerr != nil {
				slog.WarnContext(ctx, "compaction event", "err", cerr)
			}
		}
		e.recordContext(ctx, u.ID, conv, sess.ID, col.contextTokens, col.contextWindow)
	}
	// FTR.NAB.CHAT-0004 tech §3: a stopped turn keeps its part too, also one cancelled after the grace
	if (err == nil || stop.stopped.Load() || col.stalled != "") && sess != nil {
		e.saveSnapshot(context.WithoutCancel(ctx), op, conv, sess.OpSession)
	}
	e.Models.RecordResult(ctx, b.model.ConnectionID, func() agent.ErrorClass {
		if col.failure != nil {
			return col.failure.ErrorClass
		}
		return ""
	}())
	res = turnResult{text: col.text.String(), steps: col.answerSteps(), stopped: stop.stopped.Load(), stalled: col.stalled}
	if res.stopped {
		return res
	}
	res.podLost = col.failure == nil && col.stalled == "" && col.text.Len() == 0 && len(res.steps) == 0 && e.podLost(lease, err)
	switch {
	case col.failure != nil:
		res.errClass, res.errText = string(col.failure.ErrorClass), col.failure.Message
		col.auditModelError(res.errClass, res.errText) // R28: what the provider answered, for the administrator
	case col.stalled == stallNoOutput:
		// FTR.NAB.CMN-0010 R10: the user gets the usual «the work did not fit its
		// time» with «Retry», the administrator — the reason and the limit.
		res.errClass, res.errText = string(agent.ErrTimeout), "no events of the model for "+e.Cfg.TurnSilenceTimeout.String()
	case err != nil:
		res.errClass, res.errText = operatorClass(err), operatorText(err)
	}
	if res.errClass == "" && res.stalled == "" && !res.podLost && strings.TrimSpace(res.text) == "" && len(res.steps) == 0 {
		hasAttachments := false
		if m, merr := e.Chat.Message(ctx, u.ID, msgID); merr == nil && len(m.Attachments) > 0 {
			hasAttachments = true
		}
		if !hasAttachments {
			res.errClass = emptyAnswerClass(col.stopReason)
			res.errText = fmt.Sprintf("stopReason=%s output=%d reasoning=%d", col.stopReason, col.outputTokens, col.reasoningTokens)
			slog.WarnContext(ctx, "empty model answer", "agent", b.persona.Agent.Name, "model", b.model.ModelID,
				"channel", ch, "stop_reason", col.stopReason, "output_tokens", col.outputTokens,
				"reasoning_tokens", col.reasoningTokens, "error_class", res.errClass)
		}
	}
	return res
}

// stopWatch follows the stop of an answer by the user (FTR.NAB.CHAT-0004
// R8, tech §3): every 2 s it reads the mark of the answer and aborts the
// session of the turn; a prompt the operator does not end within 5 s after
// the abort is cancelled.
type stopWatch struct {
	ctx     context.Context
	stopped atomic.Bool
	sess    atomic.Pointer[string]
	end     context.CancelFunc
}

const (
	stopPoll  = 2 * time.Second
	stopGrace = 5 * time.Second
)

func (w *stopWatch) session(id string) { w.sess.Store(&id) }

func (e *Engine) watchStop(ctx context.Context, op Operator, answer uuid.UUID) *stopWatch {
	w := &stopWatch{}
	var cancel context.CancelFunc
	w.ctx, cancel = context.WithCancel(ctx)
	done := make(chan struct{})
	w.end = func() { cancel(); <-done }
	go func() {
		defer close(done)
		t := time.NewTicker(stopPoll)
		defer t.Stop()
		for {
			select {
			case <-w.ctx.Done():
				return
			case <-t.C:
			}
			if !e.Chat.StopRequested(w.ctx, answer) {
				continue
			}
			w.stopped.Store(true)
			if s := w.sess.Load(); s != nil {
				_ = op.Abort(context.WithoutCancel(ctx), *s)
			}
			select {
			case <-w.ctx.Done():
			case <-time.After(stopGrace):
				cancel()
			}
			return
		}
	}()
	return w
}

func operatorClass(err error) string {
	var busy *agent.BusyError
	switch {
	case errors.As(err, &busy):
		return "agent_busy"
	case strings.Contains(err.Error(), "agent_not_configured"):
		return "agent_not_configured"
	case errors.Is(err, context.DeadlineExceeded):
		return string(agent.ErrUnavailable)
	}
	return string(agent.ErrAgentCrashed)
}

func operatorText(err error) string {
	var busy *agent.BusyError
	if errors.As(err, &busy) {
		return "The agent is busy, try again in a minute."
	}
	return err.Error()
}

// ─── delivery ───────────────────────────────────────────────────────

// Outbound is the payload of nabu.outbound.
type Outbound struct {
	UserID  uuid.UUID `json:"userId"`
	Channel string    `json:"channel"`
	Text    string    `json:"text"`
	// Attachments are files of an answer: one file, or an album of photos or
	// of documents. They go apart from the text, so that a retry of their
	// delivery does not repeat it (FTR.NAB.CHAT-0001 R33).
	Attachments []uuid.UUID `json:"attachmentIds,omitempty"`
	Photos      bool        `json:"photos,omitempty"`
}

// deliverFiles sends the files of an answer to a messenger after its text:
// where the messenger has albums — the photos as one album, then the
// documents as another; elsewhere one by one.
func (e *Engine) deliverFiles(ctx context.Context, uid uuid.UUID, ch string, atts []chat.Attachment) {
	publish := func(ids []uuid.UUID, photos bool) {
		b, _ := json.Marshal(Outbound{UserID: uid, Channel: ch, Attachments: ids, Photos: photos})
		if err := e.Bus.Publish(ctx, kafka.TopicOutbound, uid.String(), b); err != nil {
			slog.ErrorContext(ctx, "publish outbound files", "err", err)
		}
	}
	if _, ok := e.Adapters[ch].(channels.AlbumSender); !ok {
		for _, a := range atts {
			publish([]uuid.UUID{a.ID}, false)
		}
		return
	}
	var photos, docs []uuid.UUID
	for _, a := range atts {
		if channels.Photo(a.MimeType, a.Size) {
			photos = append(photos, a.ID)
		} else {
			docs = append(docs, a.ID)
		}
	}
	for _, g := range []struct {
		ids    []uuid.UUID
		photos bool
	}{{photos, true}, {docs, false}} {
		for ids := g.ids; len(ids) > 0; ids = ids[min(len(ids), channels.MaxAlbum):] {
			publish(ids[:min(len(ids), channels.MaxAlbum)], g.photos)
		}
	}
}

// outFiles are attachments of the user read when they are sent; a file that
// is gone opens with errFileGone, other failures are worth a retry.
func (e *Engine) outFiles(uid uuid.UUID, atts []chat.Attachment) []channels.OutFile {
	out := make([]channels.OutFile, 0, len(atts))
	for _, a := range atts {
		id := a.ID
		out = append(out, channels.OutFile{Name: a.FileName, MimeType: a.MimeType, Size: a.Size,
			Open: func(ctx context.Context) (io.ReadCloser, error) {
				_, key, err := e.Chat.Attachment(ctx, uid, id)
				if errors.Is(err, chat.ErrAttachmentGone) {
					return nil, errFileGone
				}
				if err != nil {
					return nil, err
				}
				rc, err := e.S3.Get(ctx, key)
				if errors.Is(err, storage.ErrNotFound) {
					return nil, errFileGone
				}
				return rc, err
			}})
	}
	return out
}

var errFileGone = errors.New("the attachment is gone")

func (e *Engine) deliver(ctx context.Context, uid uuid.UUID, ch, text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	b, _ := json.Marshal(Outbound{UserID: uid, Channel: ch, Text: text})
	if err := e.Bus.Publish(ctx, kafka.TopicOutbound, uid.String(), b); err != nil {
		slog.ErrorContext(ctx, "publish outbound", "err", err)
	}
}

// HandleOutbound sends an answer to the messenger (a Kafka handler).
func (e *Engine) HandleOutbound(ctx context.Context, _, value []byte) error {
	var o Outbound
	if err := json.Unmarshal(value, &o); err != nil {
		return nil
	}
	ad := e.Adapters[o.Channel]
	if ad == nil {
		return nil
	}
	u, err := e.Users.Get(ctx, o.UserID)
	if err != nil || u == nil {
		return err
	}
	// arch §2.2: the availability is checked when the answer is delivered too
	if u.CreatedVia != "group" && e.Registry != nil && !e.Registry.Open(ctx, o.UserID, o.Channel) {
		metrics.ChannelOutbound.WithLabelValues(o.Channel, "unavailable").Inc()
		return nil
	}
	chatID, ok := e.chatOf(ctx, u, o.Channel)
	if !ok {
		return nil
	}
	send := func() error { return ad.Send(ctx, chatID, o.Text) }
	if len(o.Attachments) > 0 {
		send = func() error { return e.sendFiles(ctx, ad, o, chatID) }
	}
	if err := send(); err != nil {
		var refusal interface{ Permanent() bool }
		if errors.As(err, &refusal) && refusal.Permanent() {
			slog.WarnContext(ctx, "channel delivery", "channel", o.Channel, "err", err)
			return nil
		}
		return err // a transient failure: the consumer retries the delivery
	}
	return nil
}

// sendFiles sends a file or an album to a messenger chat. A file that is
// gone is left out and not retried (FTR.NAB.CHAT-0001 tech §2.7): an album
// that loses one goes again file by file.
func (e *Engine) sendFiles(ctx context.Context, ad channels.Adapter, o Outbound, chatID string) error {
	var atts []chat.Attachment
	for _, id := range o.Attachments {
		a, _, err := e.Chat.Attachment(ctx, o.UserID, id)
		if errors.Is(err, chat.ErrAttachmentGone) {
			slog.WarnContext(ctx, "outbound file is gone", "attachment", id)
			continue
		}
		if err != nil {
			return err // transient: the consumer retries the delivery
		}
		atts = append(atts, a)
	}
	files := e.outFiles(o.UserID, atts)
	if as, ok := ad.(channels.AlbumSender); ok && len(files) > 1 {
		err := as.SendAlbum(ctx, chatID, o.Photos, files)
		if !errors.Is(err, errFileGone) {
			return err
		}
	}
	fs, ok := ad.(channels.FileSender)
	if !ok {
		return nil
	}
	for _, f := range files {
		if err := fs.SendFile(ctx, chatID, f); err != nil && !errors.Is(err, errFileGone) {
			return err
		}
	}
	return nil
}

var errorTexts = map[string]map[string]string{
	"en": {
		"insufficient_balance": "The model provider has no balance left. An administrator needs to top it up.",
		"auth":                 "The model connection was rejected. An administrator needs to check its key.",
		"rate_limit":           "The model is overloaded. Please try again in a minute.",
		"unavailable":          "The model is temporarily unavailable. Please try again later.",
		"bad_request":          "The model rejected the request.",
		"budget_exceeded":      "Your personal limit is exhausted. Contact your administrator.",
		"context_overflow":     "The conversation became too long for the model. Start a new topic on the site.",
		"agent_crashed":        "The agent stopped unexpectedly. Please try again.",
		"timeout":              "The work did not fit its time. Please try again later.",
		"agent_busy":           "The agent is busy. Please try again in a minute.",
		"queue_busy":           "The agent is busy, I will answer as soon as a place is free.",
		"agent_not_configured": "The agent is not configured yet: an administrator has to add a model connection.",
		"user_blocked":         "Access to the agent is closed for your account.",
		"no_models_granted":    "No model is available to you — ask an administrator.",
		"skill_unavailable":    "The skill is not available in this conversation — pick it again from the list.",
		"output_limit":         "The model used up its output limit and returned no answer. Please try again or choose another model.",
		"empty_answer":         "The model returned no answer. Please try again.",
	},
	"ru": {
		"insufficient_balance": "У провайдера моделей закончился баланс. Его должен пополнить администратор.",
		"auth":                 "Подключение к модели отклонено. Администратору нужно проверить ключ.",
		"rate_limit":           "Модель перегружена. Повторите через минуту.",
		"unavailable":          "Модель временно недоступна. Повторите позже.",
		"bad_request":          "Модель отклонила запрос.",
		"budget_exceeded":      "Личный лимит исчерпан. Обратитесь к администратору.",
		"context_overflow":     "Разговор стал слишком длинным для модели. Начните новую тему на сайте.",
		"agent_crashed":        "Агент неожиданно остановился. Повторите запрос.",
		"timeout":              "Работа не уложилась в отведённое время. Повторите позже.",
		"agent_busy":           "Агент занят. Повторите через минуту.",
		"queue_busy":           "Агент занят, отвечу, как только освободится место.",
		"agent_not_configured": "Агент ещё не настроен: администратор должен добавить подключение к моделям.",
		"user_blocked":         "Доступ к агенту для вашей учётной записи закрыт.",
		"no_models_granted":    "Вам не доступна ни одна модель — обратитесь к администратору.",
		"skill_unavailable":    "Скилл недоступен в этом разговоре — выберите его заново из списка.",
		"output_limit":         "Модель исчерпала лимит вывода и не вернула ответ. Повторите запрос или выберите другую модель.",
		"empty_answer":         "Модель не вернула ответ. Повторите запрос.",
	},
}

func errorText(lang, class string) string {
	m, ok := errorTexts[lang]
	if !ok {
		m = errorTexts["en"]
	}
	if t, ok := m[class]; ok {
		return t
	}
	return m["agent_crashed"]
}

// noticeLine is a notice of a product as the agent reads it
// (FTR.NAB.CHAT-0002 tech §3.2).
func noticeLine(m chat.Message, tz string) string {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		loc = time.UTC
	}
	client := strings.TrimPrefix(m.Channel, "client:")
	if m.ClientName != nil {
		client = *m.ClientName
	}
	return "[Notice of " + client + ", " + m.CreatedAt.In(loc).Format("15:04") + "]\n" + m.Text
}

// turnNotices is the block of the notices the agent has not seen before the
// turn that writes the answer; "" without notices.
func (e *Engine) turnNotices(ctx context.Context, conv, answer uuid.UUID, tz string) string {
	ns, err := e.Chat.NoticesForTurn(ctx, conv, answer)
	if err != nil {
		slog.WarnContext(ctx, "notices of the turn", "conversation", conv, "err", err)
		return ""
	}
	var b strings.Builder
	for _, n := range ns {
		b.WriteString(noticeLine(n, tz))
		b.WriteString("\n\n")
	}
	return b.String()
}

// history seeds a session without a snapshot: the messages the agent knows,
// notices of products as user lines with their mark (FTR.NAB.CHAT-0002 arch §4).
func (e *Engine) history(ctx context.Context, conv uuid.UUID, tz string) []agent.HistoryMessage {
	hist, _ := e.Chat.History(ctx, conv, 30)
	var out []agent.HistoryMessage
	for _, m := range hist {
		if m.Queued { // FTR.NAB.CHAT-0004 R3: a message of the queue is not said yet
			continue
		}
		if m.Status == "stopped" && strings.TrimSpace(m.Text) != "" { // FTR.NAB.CHAT-0004 R10: the part written before the stop
			out = append(out, agent.HistoryMessage{Role: m.Role, Text: m.Text + "\n[The user stopped this answer.]"})
			continue
		}
		if m.Status != "done" || strings.TrimSpace(m.Text) == "" {
			continue
		}
		if m.Role == "notice" {
			out = append(out, agent.HistoryMessage{Role: "user", Text: noticeLine(m, tz)})
			continue
		}
		out = append(out, agent.HistoryMessage{Role: m.Role, Text: m.Text})
	}
	return out
}
