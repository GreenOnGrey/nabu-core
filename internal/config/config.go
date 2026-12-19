// Package config reads every environment variable of Nabu
// (FTR.NAB.CMN-0001 tech §11). A new variable is added here and to the
// documentation of the nabu repository (docs/configuration.md).
package config

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the configuration of the api, worker, relay, cleaner and migrate modes.
type Config struct {
	LogLevel     string
	OTLPEndpoint string

	HTTPAddr     string // public API (:8080)
	InternalAddr string // internal API: MCP, MCP proxy, sandbox sync (:8081)
	ServiceAddr  string // health and metrics (:9100)
	RelayAddr    string // relay mode (:8085)

	PublicWebURL      string
	PublicAPIURL      string
	InternalURL       string // http://api-internal.<ns>.svc:8081 — agent sessions reach the built-in MCP here
	RelayInternalURL  string // http://relay.<ns>.svc:8085 — the agent's calls to workspaces
	RelaySandboxWSURL string // ws://relay.<ns>.svc:8085/v1/workspaces/connect — sandboxes inside the cluster

	// FTR.HMR.CMN-0007 tech §10: working copies of runs and the egress gateway.
	RunFilesMaxFiles   int
	RunFilesMaxBytes   int64
	RunFilesUploadTTL  time.Duration
	RunFilesKeep       time.Duration
	RunChangesTimeout  time.Duration
	EgressURL          string // http://nabu-egress.<ns>.svc:3128 — sandboxes with proxies; "" — off
	EgressListen       string // egress mode (:3128)
	CORSAllowedOrigins []string
	CookieDomain       string

	// Sign-in (tech §2).
	AuthProvider       string // oidc | github
	OIDCIssuer         string
	OIDCClientID       string
	OIDCClientSecret   string
	OIDCScopes         string
	OIDCProviderName   string // shown on the button: "Keycloak"
	GitHubClientID     string
	GitHubClientSecret string
	GitHubAllowedOrg   string
	GitHubBaseURL      string // https://github.com (OAuth) — fakes in tests
	GitHubAPIURL       string // https://api.github.com
	BootstrapAdmins    []string
	// BootstrapClients are the first service clients (FTR.NAB.CMN-0001 R17a): api creates them at
	// the start and keeps the secret of a client it created in step with the configuration until the
	// secret is reissued in the administration.
	BootstrapClients []BootstrapClient

	SecretsKey []byte

	DatabaseURL  string
	KafkaBrokers []string
	S3Endpoint   string
	S3AccessKey  string
	S3SecretKey  string
	S3Bucket     string
	S3UseSSL     bool

	TelegramBotToken      string
	TelegramWebhookSecret string
	TelegramAPIURL        string

	// FTR.NAB.CMN-0002 tech §12.
	KeyPepper       []byte // KEY_PEPPER: HMAC key of Telegram keys; derived from SECRETS_KEY when empty
	EmailReplyLimit int
	EmailAttachMax  int64
	EmailInboundMax int64
	ConfirmationTTL time.Duration
	PurgeSchedule   string // cron, the time zone of DEFAULT_TIMEZONE
	TGTableMaxCols  int

	AgentAddr         string // http://agent.<ns>.svc:8090
	AgentServiceToken string
	AgentIdleTimeout  time.Duration
	TurnTimeout       time.Duration
	// TurnSilenceTimeout bounds the silence of the model inside a turn
	// (FTR.NAB.CMN-0010 R10): no events of the operator for this long ends the
	// turn as a failure; 0 switches the watchdog off.
	TurnSilenceTimeout time.Duration
	InboundWorkers     int

	// FTR.NAB.CMN-0004 tech §7.1: the pods of agents.
	AgentExecutor        string // k8s | local
	AgentNamespace       string
	AgentImage           string
	AgentPodCPURequest   string
	AgentPodCPU          string
	AgentPodMemRequest   string
	AgentPodMemory       string
	AgentPodWork         int64
	AgentPodMaxSessions  int
	AgentPodIdleTimeout  time.Duration
	AgentPodMinIdle      time.Duration
	AgentPodsMax         int
	AgentStartParallel   int
	AgentStartTimeout    time.Duration
	AgentScheduleTimeout time.Duration
	AgentQueueTimeout    time.Duration
	AgentWarmWindow      time.Duration
	AgentWarmShare       float64
	AgentWarmMax         int

	SandboxExecutor    string // k8s | none
	SandboxNamespace   string
	SandboxImage       string
	SandboxIdleTimeout time.Duration
	SandboxCPU         string
	SandboxMemory      string
	SpaceQuota         int64
	SandboxEgressAllow []string
	SandboxExclude     []string
	// FTR.NAB.CMN-0008: built-in profiles (name → image), default
	// assignments (personal, group, service → profile), the image of the
	// init container that puts the nabu binary into a sandbox, custom images.
	SandboxProfiles      map[string]string
	SandboxDefaults      map[string]string
	SandboxInitImage     string
	SandboxCustomImages  bool
	SandboxImagePrefixes []string
	SandboxPullSecrets   []string
	SandboxProbeTimeout  time.Duration
	// FTR.NAB.CHAT-0003 tech §6.1: the converters of previews of office files.
	PreviewConvertURL, PreviewConvertUser, PreviewConvertPassword string
	PreviewLegacyURL, PreviewDocgenURL, PreviewDocgenKey          string
	PreviewMaxBytes                                               int64
	PreviewParallel                                               int

	AuditRetention    time.Duration
	TopicArchiveAfter time.Duration

	TaskTick        time.Duration
	TaskRunTimeout  time.Duration
	TaskMinInterval time.Duration
	TaskMaxActive   int
	TaskMaxFailures int
	// FTR.NAB.CMN-0003 tech §12: the memory of communications.
	MemoryGraphMaxNodes      int
	MemoryGraphNodeEdges     int // FTR.NAB.MEM-0001 R24: links of a node in the answer of the graph
	MemoryGraphMaxEdges      int // and links in all
	MemoryCollectConcurrency int
	MemoryBatchThreads       int
	MemoryRunTimeout         time.Duration
	MemoryBackfillDays       int
	MemoryHousekeepingEvery  time.Duration
	// FTR.NAB.MEM-0001 tech §10: the compaction of the records
	MemoryCompactEnabled     bool
	MemoryCompactEvery       time.Duration
	MemoryCompactConcurrency int
	MemoryCompactGroups      int
	MemoryCompactTimeout     time.Duration
	MemoryCompactMaxKey      int
	MemoryBackfillPoolShare  float64
	MemoryEmbedBatch         int
	MemoryGmailOverlap       time.Duration
	// FTR.NAB.ADM-0001 tech §6: the source VK WorkSpace.
	MemoryVKOverlap   time.Duration
	MemoryVKChatLimit int
	// MemoryAgentAddr is the pool of the collector agent (agent-memory); empty — the common pool.
	MemoryAgentAddr   string
	TaskCatchupWindow time.Duration
	DefaultTimezone   string
	DefaultLanguage   string

	UploadMaxBytes int64
	WhisperURL     string
	// ASRURL is the live lane of the recogniser (voice messages), ASRBatchURL the batch lane (meetings); the old
	// WHISPER_URL remains an alias of ASRURL (FTR.NAB.MEM-0003 tech §7).
	ASRURL      string
	ASRBatchURL string
	PiVersion   string
	// FTR.NAB.MEM-0003: the limits of a recording of a meeting.
	MeetingMaxBytes   int64
	MeetingMaxMinutes int
	MeetingASRTimeout time.Duration
	// MeetingASRPoll is the pause between two questions about the job of a meeting (FTR.NAB.MEM-0003 tech §2).
	MeetingASRPoll       time.Duration
	MeetingConcurrency   int
	MeetingRetries       int
	MeetingTranscriptTTL time.Duration
	MeetingSummaryChars  int
	// FTR.NAB.CHAT-0001: the longest voice recording (R20), the extra root
	// of GigaChat's certificates (R13) and the schedule of the refresh of the
	// models of connections (R10).
	TranscribeMaxSeconds int
	// ChatQueueMax bounds the messages waiting in a conversation (FTR.NAB.CHAT-0004 R4).
	ChatQueueMax int
	// FTR.NAB.CMN-0009 R6, R10: the subagents of agents and their limits.
	// FTR.NAB.CMN-0010: the stall detector.
	StallDetectorEnabled bool
	StallRepeatLimit     int
	StallErrorLimit      int
	StallWrapupTimeout   time.Duration
	SubagentsEnabled     bool
	SubagentMaxParallel  int
	SubagentMaxPerTurn   int
	SubagentTimeout      time.Duration
	SubagentResultChars  int
	SubagentSlotWait     time.Duration
	GigaChatCAFile       string
	ModelsRefreshCron    string

	// BootstrapLLM: an OpenAI-compatible connection created on the first
	// start when there is none (the stand gets its DeepSeek key this way).
	BootstrapLLMKey  string
	BootstrapLLMURL  string
	BootstrapLLMType string

	// FTR.NAB.PLG-0001: installed plugins (the registry entry is put in by the installer).
	Plugins              []PluginConfig
	PluginsEnabled       bool
	PluginGatewayTimeout time.Duration
	PluginGatewayMaxBody int64
}

// PluginConfig is one installed plugin as the installer declares it.
type PluginConfig struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	URL    string `json:"url"`
	Secret string `json:"secret"`
}

// envAny reads the first of the variables that is set.
func envAny(keys []string, def string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return def
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok && v != "" {
		return v
	}
	return def
}

func list(k string) []string {
	var out []string
	for _, f := range strings.FieldsFunc(os.Getenv(k), func(r rune) bool { return r == ',' || r == ' ' || r == '\n' || r == ';' }) {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

type parser struct{ errs []error }

// BootstrapClient is a service client created at the start of api if it is absent
// (FTR.NAB.CMN-0001 R17a, tech §5): the installer knows the secret and gives its hash.
type BootstrapClient struct {
	Name         string   `json:"name"`
	SecretSHA256 string   `json:"secretSha256"`
	URL          string   `json:"url"`
	Agents       []string `json:"agents"`
}

func (p *parser) plugins(k string) []PluginConfig {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return nil
	}
	var out []PluginConfig
	if err := json.Unmarshal([]byte(v), &out); err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: a JSON array of {id, name, url, secret} is expected: %w", k, err))
		return nil
	}
	return out
}

func (p *parser) bootstrapClients(k string) []BootstrapClient {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return nil
	}
	// The shape only: the rules of a client are checked by clients.ValidateBootstrap at the start of api.
	var out []BootstrapClient
	dec := json.NewDecoder(strings.NewReader(v))
	dec.DisallowUnknownFields()
	err := dec.Decode(&out)
	if err == nil && dec.More() {
		err = errors.New("text after the array")
	}
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: a JSON array of {name, secretSha256, url, agents} is expected: %w", k, err))
		return nil
	}
	return out
}

func (p *parser) dur(k, def string) time.Duration {
	v := env(k, def)
	if strings.HasSuffix(v, "d") {
		if n, err := strconv.Atoi(strings.TrimSuffix(v, "d")); err == nil {
			return time.Duration(n) * 24 * time.Hour
		}
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", k, err))
	}
	return d
}

func (p *parser) int(k string, def int) int {
	v := env(k, strconv.Itoa(def))
	n, err := strconv.Atoi(v)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", k, err))
	}
	return n
}

func (p *parser) float(k string, def float64) float64 {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", k, err))
		return def
	}
	return f
}

func (p *parser) bool(k string, def bool) bool {
	v := env(k, strconv.FormatBool(def))
	b, err := strconv.ParseBool(v)
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", k, err))
	}
	return b
}

// pairs reads a list of name=value (SANDBOX_PROFILES=base=ghcr.io/…,documents=…).
func (p *parser) pairs(k string) map[string]string {
	out := map[string]string{}
	for _, f := range list(k) {
		name, value, ok := strings.Cut(f, "=")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !ok || name == "" || value == "" {
			p.errs = append(p.errs, fmt.Errorf("%s: %q is not name=value", k, f))
			continue
		}
		if _, dup := out[name]; dup {
			p.errs = append(p.errs, fmt.Errorf("%s: %s is given twice", k, name))
			continue
		}
		out[name] = value
	}
	return out
}

func (p *parser) bytes(k, def string) int64 {
	n, err := ParseBytes(env(k, def))
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s: %w", k, err))
	}
	return n
}

// ParseBytes reads 5GB, 512MB, 1GiB or a number of bytes.
func ParseBytes(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	mult := int64(1)
	for _, u := range []struct {
		suf string
		m   int64
	}{{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10}, {"GB", 1 << 30}, {"MB", 1 << 20}, {"KB", 1 << 10}, {"G", 1 << 30}, {"M", 1 << 20}, {"B", 1}} {
		if strings.HasSuffix(s, u.suf) {
			mult, s = u.m, strings.TrimSuffix(s, u.suf)
			break
		}
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	return n * mult, err
}

// DecodeKey reads a 32-byte key given as hex, base64 or 32 raw characters.
func DecodeKey(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	if b, err := hex.DecodeString(s); err == nil && len(b) == 32 {
		return b, nil
	}
	if b, err := base64.StdEncoding.DecodeString(s); err == nil && len(b) == 32 {
		return b, nil
	}
	if len(s) == 32 {
		return []byte(s), nil
	}
	return nil, errors.New("SECRETS_KEY must be 32 bytes: 64 hex characters, base64 or 32 characters")
}

// Load reads the environment.
func Load() (*Config, error) {
	p := &parser{}
	c := &Config{
		LogLevel: env("LOG_LEVEL", "info"), OTLPEndpoint: os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
		HTTPAddr: env("HTTP_ADDR", ":8080"), InternalAddr: env("INTERNAL_ADDR", ":8081"),
		ServiceAddr: env("SERVICE_ADDR", ":9100"), RelayAddr: env("RELAY_ADDR", ":8085"),
		PublicWebURL: strings.TrimRight(env("PUBLIC_WEB_URL", "http://localhost:5173"), "/"),
		PublicAPIURL: strings.TrimRight(env("PUBLIC_API_URL", "http://localhost:8080"), "/"),
		InternalURL:  strings.TrimRight(env("INTERNAL_URL", "http://localhost:8081"), "/"),
		CookieDomain: os.Getenv("COOKIE_DOMAIN"), CORSAllowedOrigins: list("CORS_ALLOWED_ORIGINS"),

		AuthProvider: env("AUTH_PROVIDER", "github"),
		OIDCIssuer:   strings.TrimRight(os.Getenv("OIDC_ISSUER"), "/"), OIDCClientID: os.Getenv("OIDC_CLIENT_ID"),
		OIDCClientSecret: os.Getenv("OIDC_CLIENT_SECRET"), OIDCScopes: env("OIDC_SCOPES", "openid email profile"),
		OIDCProviderName: env("OIDC_PROVIDER_NAME", "Keycloak"),
		GitHubClientID:   os.Getenv("GITHUB_CLIENT_ID"), GitHubClientSecret: os.Getenv("GITHUB_CLIENT_SECRET"),
		GitHubAllowedOrg: os.Getenv("GITHUB_ALLOWED_ORG"),
		GitHubBaseURL:    strings.TrimRight(env("GITHUB_BASE_URL", "https://github.com"), "/"),
		GitHubAPIURL:     strings.TrimRight(env("GITHUB_API_URL", "https://api.github.com"), "/"),
		BootstrapAdmins:  list("BOOTSTRAP_ADMINS"),
		BootstrapClients: p.bootstrapClients("BOOTSTRAP_CLIENTS"),

		DatabaseURL: os.Getenv("DATABASE_URL"), KafkaBrokers: list("KAFKA_BROKERS"),
		S3Endpoint: os.Getenv("S3_ENDPOINT"), S3AccessKey: os.Getenv("S3_ACCESS_KEY"), S3SecretKey: os.Getenv("S3_SECRET_KEY"),
		S3Bucket: env("S3_BUCKET", "nabu"), S3UseSSL: p.bool("S3_USE_SSL", false),

		TelegramBotToken: os.Getenv("TELEGRAM_BOT_TOKEN"), TelegramWebhookSecret: os.Getenv("TELEGRAM_WEBHOOK_SECRET"),
		TelegramAPIURL:  strings.TrimRight(env("TELEGRAM_API_URL", "https://api.telegram.org"), "/"),
		KeyPepper:       []byte(os.Getenv("KEY_PEPPER")),
		EmailReplyLimit: p.int("EMAIL_REPLY_LIMIT_PER_HOUR", 20), EmailAttachMax: p.bytes("EMAIL_ATTACH_MAX", "10MB"),
		EmailInboundMax: p.bytes("EMAIL_INBOUND_MAX", "25MB"), ConfirmationTTL: p.dur("CONFIRMATION_TTL", "24h"),
		PurgeSchedule: env("PURGE_SCHEDULE", "30 3 * * *"), TGTableMaxCols: p.int("TG_TABLE_MAX_COLS", 8),

		AgentAddr: strings.TrimRight(env("AGENT_ADDR", "http://localhost:8090"), "/"), AgentServiceToken: os.Getenv("AGENT_SERVICE_TOKEN"),
		AgentIdleTimeout: p.dur("AGENT_IDLE_TIMEOUT", "15m"), TurnTimeout: p.dur("TURN_TIMEOUT", "30m"),
		TurnSilenceTimeout: p.dur("TURN_SILENCE_TIMEOUT", "3m"),
		InboundWorkers:     p.int("INBOUND_WORKERS", 4),

		AgentExecutor: env("AGENT_EXECUTOR", "local"), AgentNamespace: env("AGENT_NAMESPACE", "nabu-agents"),
		AgentImage:         os.Getenv("AGENT_IMAGE"),
		AgentPodCPURequest: env("AGENT_POD_CPU_REQUEST", "100m"), AgentPodCPU: env("AGENT_POD_CPU", "1"),
		AgentPodMemRequest: env("AGENT_POD_MEMORY_REQUEST", "256Mi"), AgentPodMemory: env("AGENT_POD_MEMORY", "1Gi"),
		AgentPodWork: p.bytes("AGENT_POD_WORK", "1GB"), AgentPodMaxSessions: p.int("AGENT_POD_MAX_SESSIONS", 8),
		AgentPodIdleTimeout: p.dur("AGENT_POD_IDLE_TIMEOUT", "15m"), AgentPodMinIdle: p.dur("AGENT_POD_MIN_IDLE", "60s"),
		AgentPodsMax: p.int("AGENT_PODS_MAX", 0), AgentStartParallel: p.int("AGENT_START_PARALLEL", 10),
		AgentStartTimeout: p.dur("AGENT_START_TIMEOUT", "60s"), AgentScheduleTimeout: p.dur("AGENT_SCHEDULE_TIMEOUT", "15s"),
		AgentQueueTimeout: p.dur("AGENT_QUEUE_TIMEOUT", "10m"), AgentWarmWindow: p.dur("AGENT_WARM_WINDOW", "3h"),
		AgentWarmShare: p.float("AGENT_WARM_SHARE", 0.3), AgentWarmMax: p.int("AGENT_WARM_MAX", 0),

		SandboxExecutor: env("SANDBOX_EXECUTOR", "none"), SandboxNamespace: env("SANDBOX_NAMESPACE", "nabu-sandboxes"),
		SandboxImage: os.Getenv("SANDBOX_IMAGE"), SandboxIdleTimeout: p.dur("SANDBOX_IDLE_TIMEOUT", "30m"),
		SandboxCPU: env("SANDBOX_CPU", "1"), SandboxMemory: env("SANDBOX_MEMORY", "1Gi"),
		SpaceQuota: p.bytes("SPACE_QUOTA", "20GB"), SandboxEgressAllow: list("SANDBOX_EGRESS_ALLOW"),
		SandboxExclude:  append([]string{"node_modules/", ".venv/", "__pycache__/", "*.tmp"}, list("SANDBOX_EXCLUDE")...),
		SandboxProfiles: p.pairs("SANDBOX_PROFILES"), SandboxDefaults: p.pairs("SANDBOX_DEFAULTS"),
		SandboxInitImage: os.Getenv("SANDBOX_INIT_IMAGE"), SandboxCustomImages: p.bool("SANDBOX_CUSTOM_IMAGES", false),
		SandboxImagePrefixes: list("SANDBOX_IMAGE_PREFIXES"), SandboxPullSecrets: list("SANDBOX_PULL_SECRETS"),
		SandboxProbeTimeout: p.dur("SANDBOX_PROBE_TIMEOUT", "5m"),
		PreviewConvertURL:   os.Getenv("PREVIEW_CONVERT_URL"), PreviewConvertUser: os.Getenv("PREVIEW_CONVERT_USER"),
		PreviewConvertPassword: os.Getenv("PREVIEW_CONVERT_PASSWORD"), PreviewLegacyURL: os.Getenv("PREVIEW_LEGACY_URL"),
		PreviewDocgenURL: os.Getenv("PREVIEW_DOCGEN_URL"), PreviewDocgenKey: os.Getenv("PREVIEW_DOCGEN_KEY"),
		PreviewMaxBytes: p.bytes("PREVIEW_MAX_BYTES", "25MB"), PreviewParallel: p.int("PREVIEW_PARALLEL", 2),

		AuditRetention: p.dur("AUDIT_RETENTION", "365d"), TopicArchiveAfter: p.dur("TOPIC_ARCHIVE_AFTER", "14d"),

		TaskTick: p.dur("TASK_TICK", "15s"), TaskRunTimeout: p.dur("TASK_RUN_TIMEOUT", "30m"),
		TaskMinInterval: p.dur("TASK_MIN_INTERVAL", "15m"), TaskMaxActive: p.int("TASK_MAX_ACTIVE", 20),
		MemoryGraphMaxNodes:      p.int("MEMORY_GRAPH_MAX_NODES", 150),
		MemoryGraphNodeEdges:     p.int("MEMORY_GRAPH_NODE_EDGES", 8),
		MemoryGraphMaxEdges:      p.int("MEMORY_GRAPH_MAX_EDGES", 600),
		MemoryCollectConcurrency: p.int("MEMORY_COLLECT_CONCURRENCY", 40), MemoryBatchThreads: p.int("MEMORY_BATCH_THREADS", 8),
		MemoryRunTimeout: p.dur("MEMORY_RUN_TIMEOUT", "20m"), MemoryBackfillDays: p.int("MEMORY_BACKFILL_DAYS", 30),
		MemoryHousekeepingEvery:  p.dur("MEMORY_HOUSEKEEPING_EVERY", "10m"),
		MemoryCompactEnabled:     p.bool("MEMORY_COMPACT_ENABLED", true),
		MemoryCompactEvery:       p.dur("MEMORY_COMPACT_EVERY", "10m"),
		MemoryCompactConcurrency: p.int("MEMORY_COMPACT_CONCURRENCY", 4),
		MemoryCompactGroups:      p.int("MEMORY_COMPACT_GROUPS", 20),
		MemoryCompactTimeout:     p.dur("MEMORY_COMPACT_TIMEOUT", "20m"),
		MemoryCompactMaxKey:      p.int("MEMORY_COMPACT_MAX_KEY_MESSAGES", 20),
		MemoryBackfillPoolShare:  p.float("MEMORY_BACKFILL_POOL_SHARE", 0.3), MemoryEmbedBatch: p.int("MEMORY_EMBED_BATCH", 64),
		MemoryGmailOverlap: p.dur("MEMORY_GMAIL_OVERLAP", "24h"),
		MemoryVKOverlap:    p.dur("MEMORY_VK_OVERLAP", "1h"), MemoryVKChatLimit: p.int("MEMORY_VK_CHAT_LIMIT", 1000),
		MemoryAgentAddr: strings.TrimRight(os.Getenv("MEMORY_AGENT_ADDR"), "/"),
		TaskMaxFailures: p.int("TASK_MAX_FAILURES", 3), TaskCatchupWindow: p.dur("TASK_CATCHUP_WINDOW", "1h"),
		DefaultTimezone: env("DEFAULT_TIMEZONE", "Europe/Moscow"), DefaultLanguage: env("DEFAULT_LANGUAGE", "en"),

		RunFilesMaxFiles: p.int("RUN_FILES_MAX_FILES", 5000), RunFilesMaxBytes: p.bytes("RUN_FILES_MAX_BYTES", "200MB"),
		RunFilesUploadTTL: p.dur("RUN_FILES_UPLOAD_TTL", "1h"), RunFilesKeep: p.dur("RUN_FILES_KEEP", "24h"),
		RunChangesTimeout: p.dur("RUN_CHANGES_TIMEOUT", "2m"), EgressURL: strings.TrimRight(os.Getenv("EGRESS_URL"), "/"),
		EgressListen: env("EGRESS_LISTEN", ":3128"), UploadMaxBytes: p.bytes("UPLOAD_MAX_BYTES", "50MB"),
		WhisperURL:           strings.TrimRight(envAny([]string{"ASR_URL", "WHISPER_URL"}, ""), "/"),
		ASRURL:               strings.TrimRight(envAny([]string{"ASR_URL", "WHISPER_URL"}, ""), "/"),
		ASRBatchURL:          strings.TrimRight(envAny([]string{"ASR_BATCH_URL", "ASR_URL", "WHISPER_URL"}, ""), "/"),
		PiVersion:            env("PI_VERSION", "dev"),
		TranscribeMaxSeconds: p.int("TRANSCRIBE_MAX_SECONDS", 300), ChatQueueMax: p.int("CHAT_QUEUE_MAX", 10),
		MeetingMaxBytes: p.bytes("MEETING_MAX_BYTES", "500MB"), MeetingMaxMinutes: p.int("MEETING_MAX_MINUTES", 120),
		MeetingASRTimeout: p.dur("MEETING_ASR_TIMEOUT", "2h"), MeetingASRPoll: p.dur("MEETING_ASR_POLL", "5s"),
		MeetingConcurrency: p.int("MEETING_CONCURRENCY", 1),
		MeetingRetries:     p.int("MEETING_RETRIES", 3), MeetingTranscriptTTL: p.dur("MEETING_TRANSCRIPT_TTL", "24h"),
		MeetingSummaryChars:  p.int("MEETING_SUMMARY_CHARS", 60000),
		StallDetectorEnabled: p.bool("STALL_DETECTOR_ENABLED", true), StallRepeatLimit: p.int("STALL_REPEAT_LIMIT", 5),
		StallErrorLimit: p.int("STALL_ERROR_LIMIT", 5), StallWrapupTimeout: p.dur("STALL_WRAPUP_TIMEOUT", "2m"),
		SubagentsEnabled: p.bool("SUBAGENTS_ENABLED", true), SubagentMaxParallel: p.int("SUBAGENT_MAX_PARALLEL", 4),
		SubagentMaxPerTurn: p.int("SUBAGENT_MAX_PER_TURN", 8), SubagentTimeout: p.dur("SUBAGENT_TIMEOUT", "15m"),
		SubagentResultChars: p.int("SUBAGENT_RESULT_CHARS", 16000), SubagentSlotWait: p.dur("SUBAGENT_SLOT_WAIT", "1m"), GigaChatCAFile: os.Getenv("GIGACHAT_CA_FILE"),
		ModelsRefreshCron: env("MODELS_REFRESH_CRON", "17 4 * * *"),

		BootstrapLLMKey: os.Getenv("BOOTSTRAP_LLM_API_KEY"), BootstrapLLMURL: env("BOOTSTRAP_LLM_BASE_URL", "https://api.deepseek.com"),
		BootstrapLLMType: env("BOOTSTRAP_LLM_TYPE", "deepseek"),
		Plugins:          p.plugins("PLUGINS"), PluginsEnabled: p.bool("PLUGINS_ENABLED", true),
		PluginGatewayTimeout: p.dur("PLUGIN_GATEWAY_TIMEOUT", "30s"), PluginGatewayMaxBody: p.bytes("PLUGIN_GATEWAY_MAX_BODY", "1MiB"),
	}
	if len(c.SandboxPullSecrets) == 0 {
		c.SandboxPullSecrets = []string{"ghcr-pull"}
	}
	if c.SandboxInitImage == "" {
		c.SandboxInitImage = c.AgentImage
	}
	for _, t := range []string{"personal", "group", "service"} {
		if c.SandboxDefaults[t] == "" {
			c.SandboxDefaults[t] = "base"
		}
	}
	c.RelayInternalURL = strings.TrimRight(env("RELAY_INTERNAL_URL", "http://localhost"+c.RelayAddr), "/")
	c.RelaySandboxWSURL = env("RELAY_SANDBOX_WS_URL", strings.Replace(c.RelayInternalURL, "http", "ws", 1)+"/v1/workspaces/connect")
	if k := os.Getenv("SECRETS_KEY"); k != "" {
		key, err := DecodeKey(k)
		if err != nil {
			p.errs = append(p.errs, err)
		}
		c.SecretsKey = key
	}
	return c, errors.Join(p.errs...)
}

// Validate checks what the mode needs.
func (c *Config) Validate(mode string) error {
	var errs []error
	need := func(k, v string) {
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is required", k))
		}
	}
	need("DATABASE_URL", c.DatabaseURL)
	if mode == "migrate" {
		return errors.Join(errs...)
	}
	if len(c.SecretsKey) == 0 {
		errs = append(errs, errors.New("SECRETS_KEY is required"))
	}
	if mode == "relay" || mode == "egress" {
		return errors.Join(errs...)
	}
	if len(c.KafkaBrokers) == 0 && mode != "cleaner" {
		errs = append(errs, errors.New("KAFKA_BROKERS is required"))
	}
	need("S3_ENDPOINT", c.S3Endpoint)
	if mode == "api" {
		switch c.AuthProvider {
		case "oidc":
			need("OIDC_ISSUER", c.OIDCIssuer)
			need("OIDC_CLIENT_ID", c.OIDCClientID)
			need("OIDC_CLIENT_SECRET", c.OIDCClientSecret)
		case "github":
			need("GITHUB_CLIENT_ID", c.GitHubClientID)
			need("GITHUB_CLIENT_SECRET", c.GitHubClientSecret)
		default:
			errs = append(errs, fmt.Errorf("AUTH_PROVIDER must be oidc or github, not %q", c.AuthProvider))
		}
	}
	if mode == "worker" {
		need("AGENT_SERVICE_TOKEN", c.AgentServiceToken)
		switch c.AgentExecutor {
		case "k8s":
			need("AGENT_IMAGE", c.AgentImage)
		case "local":
		default:
			errs = append(errs, fmt.Errorf("AGENT_EXECUTOR must be k8s or local"))
		}
		if c.AgentWarmShare < 0 || c.AgentWarmShare > 1 {
			errs = append(errs, fmt.Errorf("AGENT_WARM_SHARE must be between 0 and 1"))
		}
		if c.AgentPodMinIdle >= c.AgentPodIdleTimeout {
			errs = append(errs, fmt.Errorf("AGENT_POD_MIN_IDLE must be less than AGENT_POD_IDLE_TIMEOUT"))
		}
		if c.SandboxExecutor == "k8s" {
			if len(c.SandboxProfiles) == 0 {
				need("SANDBOX_IMAGE", c.SandboxImage)
			} else {
				need("SANDBOX_INIT_IMAGE", c.SandboxInitImage)
			}
		} else if c.SandboxExecutor != "none" {
			errs = append(errs, fmt.Errorf("SANDBOX_EXECUTOR must be k8s or none"))
		}
	}
	errs = append(errs, c.validateSandboxProfiles()...)
	return errors.Join(errs...)
}

// validateSandboxProfiles checks the profiles of FTR.NAB.CMN-0008: defaults
// name declared profiles (base without SANDBOX_PROFILES), custom images need
// prefixes that end with a slash.
func (c *Config) validateSandboxProfiles() []error {
	var errs []error
	for t, name := range c.SandboxDefaults {
		switch t {
		case "personal", "group", "service":
		default:
			errs = append(errs, fmt.Errorf("SANDBOX_DEFAULTS: unknown target %q (personal, group, service)", t))
			continue
		}
		// without profiles the single image is the profile base
		legacyBase := len(c.SandboxProfiles) == 0 && name == "base"
		if _, ok := c.SandboxProfiles[name]; !ok && !legacyBase {
			errs = append(errs, fmt.Errorf("SANDBOX_DEFAULTS: %s=%s is not in SANDBOX_PROFILES", t, name))
		}
	}
	for name := range c.SandboxProfiles {
		if !ProfileName(name) {
			errs = append(errs, fmt.Errorf("SANDBOX_PROFILES: bad profile name %q", name))
		}
	}
	if c.SandboxCustomImages {
		if len(c.SandboxImagePrefixes) == 0 {
			errs = append(errs, errors.New("SANDBOX_IMAGE_PREFIXES is required with SANDBOX_CUSTOM_IMAGES"))
		}
		for _, pfx := range c.SandboxImagePrefixes {
			if !strings.HasSuffix(pfx, "/") {
				errs = append(errs, fmt.Errorf("SANDBOX_IMAGE_PREFIXES: %q must end with /", pfx))
			}
		}
	}
	return errs
}

// ProfileName tells a valid name of a sandbox profile: lower case letters,
// digits and dashes, up to 40 characters (FTR.NAB.CMN-0008 tech §4).
func ProfileName(s string) bool {
	if s == "" || len(s) > 40 || s[0] == '-' {
		return false
	}
	for _, r := range s {
		allowed := r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-'
		if !allowed {
			return false
		}
	}
	return true
}
