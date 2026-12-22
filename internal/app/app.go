// Package app assembles dependencies and runs the modes of the nabu binary
// (FTR.NAB.CMN-0001 arch §3): api, worker, agent, relay, sandbox, migrate,
// cleaner.
package app

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/robfig/cron/v3"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"golang.org/x/sync/errgroup"

	"github.com/GreenOnGrey/nabu-core/internal/access"
	"github.com/GreenOnGrey/nabu-core/internal/accounts"
	"github.com/GreenOnGrey/nabu-core/internal/admin"
	"github.com/GreenOnGrey/nabu-core/internal/agentpods"
	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/auth"
	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/channels"
	"github.com/GreenOnGrey/nabu-core/internal/channels/email"
	"github.com/GreenOnGrey/nabu-core/internal/chat"
	"github.com/GreenOnGrey/nabu-core/internal/clients"
	"github.com/GreenOnGrey/nabu-core/internal/config"
	"github.com/GreenOnGrey/nabu-core/internal/confirm"
	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/egress"
	"github.com/GreenOnGrey/nabu-core/internal/engine"
	"github.com/GreenOnGrey/nabu-core/internal/groups"
	"github.com/GreenOnGrey/nabu-core/internal/importer"
	"github.com/GreenOnGrey/nabu-core/internal/ledger"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/models/gigachat"
	"github.com/GreenOnGrey/nabu-core/internal/pkgsignals"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent/operator"
	"github.com/GreenOnGrey/nabu-core/internal/platform/asr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/k8s"
	"github.com/GreenOnGrey/nabu-core/internal/platform/kafka"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
	"github.com/GreenOnGrey/nabu-core/internal/platform/storage"
	"github.com/GreenOnGrey/nabu-core/internal/plugins"
	"github.com/GreenOnGrey/nabu-core/internal/preview"
	"github.com/GreenOnGrey/nabu-core/internal/proxies"
	"github.com/GreenOnGrey/nabu-core/internal/relay"
	"github.com/GreenOnGrey/nabu-core/internal/sandboxprofile"
	"github.com/GreenOnGrey/nabu-core/internal/services"
	"github.com/GreenOnGrey/nabu-core/internal/space"
	"github.com/GreenOnGrey/nabu-core/internal/tasks"
	"github.com/GreenOnGrey/nabu-core/internal/users"
)

// core holds the dependencies shared by api and worker.
type core struct {
	cfg       *config.Config
	pool      *pgxpool.Pool
	s3        storage.Storage
	box       *crypto.Box
	signer    *jwt.Signer
	events    *events.PGPublisher
	operator  *agent.Client
	users     *users.Repo
	models    *models.Service
	catalog   *catalog.Service
	tasks     *tasks.Service
	space     *space.Service
	snapshots *space.Snapshots
	// FTR.NAB.CMN-0008: sandbox profiles and requests of libraries.
	profiles *sandboxprofile.Service
	pkgs     *pkgsignals.Service
	chat     *chat.Store
	services *services.Service
	// FTR.HMR.CMN-0007: proxies of sandboxes.
	proxies  *proxies.Service
	ledger   *ledger.Ledger
	clients  *clients.Service
	producer *kafka.Producer
	// FTR.NAB.CMN-0002: channels, group agents, accounts.
	registry *channels.Registry
	access   *access.Service
	keys     *channels.Keys
	chanAPI  *channels.API
	tg       *channels.Telegram
	vk       *channels.VKTeams
	mail     *email.Mail
	groups   *groups.Service
	accounts *accounts.Service
	chatAPI  *chat.API
	plugins  *plugins.Service
	// api: this process registers the Telegram webhook.
	api bool
}

func newCore(ctx context.Context, cfg *config.Config) (*core, error) {
	pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return nil, err
	}
	box, err := crypto.NewBox(cfg.SecretsKey)
	if err != nil {
		return nil, err
	}
	s3, err := storage.NewS3(ctx, cfg.S3Endpoint, cfg.S3AccessKey, cfg.S3SecretKey, cfg.S3Bucket, cfg.S3UseSSL)
	if err != nil {
		return nil, fmt.Errorf("s3: %w", err)
	}
	signer := jwt.NewSigner(cfg.PublicAPIURL, cfg.SecretsKey)
	pub := events.NewPGPublisher(pool)
	producer := kafka.NewProducer(cfg.KafkaBrokers)
	op := &agent.Client{BaseURL: cfg.AgentAddr, Token: cfg.AgentServiceToken}
	c := &core{cfg: cfg, pool: pool, s3: s3, box: box, signer: signer, events: pub, operator: op, producer: producer}
	c.users = &users.Repo{Pool: pool, DefaultLanguage: cfg.DefaultLanguage, DefaultTimezone: cfg.DefaultTimezone, SpaceQuota: cfg.SpaceQuota}
	c.models = &models.Service{Pool: pool, Box: box, Check: func(ctx context.Context, req agent.LLMCheckRequest) (*agent.LLMCheckResponse, error) {
		r, err := op.CheckLLM(ctx, req)
		return &r, err
	}, Signer: signer, InternalURL: cfg.InternalURL, AutoRefresh: true}
	// FTR.NAB.CHAT-0001 R13: GigaChat through the bridge of api
	if gc, err := gigachat.New(cfg.GigaChatCAFile); err != nil {
		return nil, err
	} else {
		c.models.GigaChat = gc
	}
	c.catalog = &catalog.Service{Pool: pool, Box: box, S3: s3, Signer: signer, Events: pub, InternalURL: cfg.InternalURL,
		PublicAPIURL: cfg.PublicAPIURL, WebURL: cfg.PublicWebURL, GitToken: os.Getenv("SKILLS_GIT_TOKEN"),
		CheckMCP: func(ctx context.Context, req agent.MCPCheckRequest) (*agent.MCPCheckResponse, error) {
			r, err := op.CheckMCP(ctx, req)
			return &r, err
		}}
	c.models.Embed = pingEmbeddings
	c.tasks = &tasks.Service{Pool: pool, Events: pub, Bus: producer, Rules: tasks.Rules{MinInterval: cfg.TaskMinInterval, MaxActive: cfg.TaskMaxActive},
		Catchup: cfg.TaskCatchupWindow, Tick: cfg.TaskTick, MaxFailures: cfg.TaskMaxFailures, DefaultTimezone: cfg.DefaultTimezone, Models: c.models}
	c.space = &space.Service{Pool: pool, S3: s3, Signer: signer, Events: pub, Quota: cfg.SpaceQuota, MaxFile: cfg.UploadMaxBytes,
		Enabled: cfg.SandboxExecutor == "k8s", RelayURL: cfg.RelayInternalURL, HTTP: http.DefaultClient}
	c.catalog.Space = c.space
	c.profiles = &sandboxprofile.Service{Pool: pool, Cfg: sandboxprofile.Config{Profiles: cfg.SandboxProfiles, Defaults: cfg.SandboxDefaults,
		LegacyImage: cfg.SandboxImage, CustomImages: cfg.SandboxCustomImages, Prefixes: cfg.SandboxImagePrefixes, ProfilesDir: "/opt/nabu/profiles"}}
	c.pkgs = &pkgsignals.Service{Pool: pool, Profiles: c.profiles, Signer: signer}
	if c.space.Enabled {
		c.space.Profiles = c.profiles
	}
	// FTR.NAB.CMN-0006 R14: file arguments of catalog MCP servers
	c.snapshots = &space.Snapshots{Space: c.space, Relay: &space.RelayStore{Pool: pool, Events: pub}}
	if c.space.Enabled {
		c.snapshots.RelayURL = cfg.RelayInternalURL
	}
	c.catalog.Files = c.snapshots.Snapshot
	c.catalog.Results = c.snapshots // FTR.NAB.CHAT-0003 R10
	c.chat = &chat.Store{Pool: pool}
	c.services = &services.Service{Pool: pool, Models: c.models, Signer: signer, Bus: producer, Events: pub,
		PublicAPIURL: cfg.PublicAPIURL,
		Harnesses:    []services.Harness{{Name: "pi", Version: cfg.PiVersion, Status: "ok"}}, ProfileReady: c.profiles.Ready}
	c.ledger = &ledger.Ledger{Pool: pool}
	c.clients = &clients.Service{Pool: pool, Signer: signer}
	// FTR.HMR.CMN-0007: proxies, working copies of runs.
	adminAudit := func(ctx context.Context, actor, tool string, args any) {
		b, _ := json.Marshal(args)
		c.ledger.Audit(ctx, ledger.Entry{AgentKind: "personal", Agent: "nabu", UserID: proxies.ActorUUID(actor), Channel: "admin", Tool: tool, Result: "ok"}, string(b), nil)
	}
	c.proxies = &proxies.Service{Pool: pool, Box: box, Audit: adminAudit}
	c.services.ProxiesExist = c.proxies.Exists
	c.services.Files = &services.Files{Store: s3, Cfg: services.FilesConfig{MaxFiles: cfg.RunFilesMaxFiles, MaxBytes: cfg.RunFilesMaxBytes,
		UploadTTL: cfg.RunFilesUploadTTL, Keep: cfg.RunFilesKeep}}
	c.profiles.ProxiesExist = c.proxies.Exists
	c.profiles.Audit = adminAudit

	pepper := cfg.KeyPepper
	if len(pepper) == 0 {
		pepper = channels.DerivePepper(cfg.SecretsKey)
	}
	c.registry = &channels.Registry{Pool: pool, Box: box, Events: pub}
	// FTR.NAB.CMN-0007: the access of users by groups
	c.access = &access.Service{Pool: pool, Events: pub}
	installs := make([]plugins.Install, 0, len(cfg.Plugins))
	for _, p := range cfg.Plugins {
		installs = append(installs, plugins.Install{ID: p.ID, Name: p.Name, URL: p.URL, Secret: p.Secret})
	}
	c.plugins = &plugins.Service{Pool: pool, Signer: signer, Access: c.access, Events: pub, Ledger: c.ledger,
		Services: c.services, Models: c.models, Enabled: cfg.PluginsEnabled, Timeout: cfg.PluginGatewayTimeout, MaxBody: cfg.PluginGatewayMaxBody, Installs: installs}
	c.services.PluginAgentRuns = c.plugins.ServiceAgentRuns
	c.services.PluginAgentStats = c.plugins.ServiceAgentStats
	c.plugins.PostMessage = func(ctx context.Context, uid uuid.UUID, title, text string, card json.RawMessage) error {
		conv, err := c.chat.Main(ctx, uid)
		if err != nil {
			return err
		}
		m, err := c.chat.AddAssistant(ctx, conv.ID, "plugin", nil, "", nil)
		if err != nil {
			return err
		}
		final, err := c.chat.Finish(ctx, m.ID, text, "done", nil, "", "")
		if err != nil {
			return err
		}
		if len(card) > 0 {
			if err := c.chat.SetCard(ctx, m.ID, card); err == nil {
				final.Card = card
			}
		}
		c.events.Publish(ctx, events.Event{Type: events.MessageCreated, UserID: &uid, Data: final})
		c.events.Publish(ctx, events.Event{Type: events.MessageDone, UserID: &uid, Data: final})
		return nil
	}
	c.plugins.CallSource = func(ctx context.Context, uid, itemID uuid.UUID, tool string, args json.RawMessage) (string, error) {
		return c.catalog.CallSource(ctx, uid, itemID, tool, args)
	}
	if cfg.ASRBatchURL != "" {
		c.plugins.TranscribeMeeting = func(ctx context.Context, audio io.Reader, filename, language, key string) (*asr.Transcript, error) {
			client := asr.New(cfg.ASRBatchURL)
			job, err := client.SubmitLong(ctx, audio, filename, language, key)
			if err != nil {
				return nil, err
			}
			return client.WaitLong(ctx, job.ID, cfg.MeetingASRPoll, func(context.Context) (bool, error) { return false, nil })
		}
	}
	c.registry.Granted = c.access.Channels
	c.models.Access = c.access.Effective
	c.catalog.Access = c.access
	c.registry.Changed = c.configureChannel
	c.keys = &channels.Keys{Pool: pool, Pepper: pepper, Events: pub}
	c.tg = channels.NewTelegram(cfg.TelegramAPIURL, "", "")
	c.tg.TableMaxCols = cfg.TGTableMaxCols
	c.vk = channels.NewVKTeams()
	c.chatAPI = &chat.API{Store: c.chat, Pool: pool, Users: c.users, Models: c.models, Bus: producer, Events: pub, S3: s3,
		Ledger: c.ledger, MaxFile: cfg.UploadMaxBytes,
		// FTR.NAB.CHAT-0007 R1: the site on another host opens the dictation WebSocket with its Origin.
		StreamOrigins: cfg.CORSAllowedOrigins,
		// FTR.NAB.CHAT-0001 R20: 5 minutes of opus at up to 192 kbit/s
		MaxVoiceSeconds: cfg.TranscribeMaxSeconds, QueueMax: cfg.ChatQueueMax, TurnTimeout: cfg.TurnTimeout}
	if cfg.ASRURL != "" { // the site (api) and the voice messages of messengers (api, worker)
		asr := asr.New(cfg.ASRURL)
		c.chatAPI.ASR = asr
		// FTR.NAB.CHAT-0007 R1: live dictation of the site goes through the same recogniser address.
		c.chatAPI.Stream = asr
	}
	c.chatAPI.Skills = func(ctx context.Context, uid uuid.UUID) ([]chat.Skill, error) {
		return ChatSkills(ctx, c.catalog, c.groups, c.space, uid)
	}
	// FTR.NAB.DSH-0002: internal chat bridge for the dashboards plugin.
	c.plugins.ChatCreate = func(ctx context.Context, uid uuid.UUID, title string) (uuid.UUID, error) {
		conv, err := c.chat.CreateKindConversation(ctx, uid, "task", title)
		if err != nil {
			return uuid.Nil, err
		}
		return conv.ID, nil
	}
	c.plugins.ChatPost = func(ctx context.Context, pluginID string, uid, conv uuid.UUID, text, channel string, msgCtx json.RawMessage, attachmentIDs []uuid.UUID, voice bool, modelConn, model, pluginKind string) (uuid.UUID, error) {
		m, err := c.chatAPI.PostMessage(ctx, uid, &conv, chat.PostInput{Text: text, Channel: channel, Context: msgCtx,
			Attachments: attachmentIDs, Voice: voice, ModelConnectionID: modelConn, Model: model, PluginID: pluginID, PluginKind: pluginKind, AllowTask: true})
		if err != nil {
			return uuid.Nil, err
		}
		return m.ID, nil
	}
	c.plugins.UserReadOnlyMCP = func(ctx context.Context, uid uuid.UUID, runID string, ttl time.Duration) ([]services.CallerMCP, error) {
		servers, headers, err := c.catalog.ForUserReadOnly(ctx, uid, runID, ttl)
		if err != nil {
			return nil, err
		}
		out := make([]services.CallerMCP, 0, len(servers))
		for _, srv := range servers {
			out = append(out, services.CallerMCP{Name: srv.Name, URL: srv.URL, Headers: headers[srv.Name]})
		}
		return out, nil
	}
	c.plugins.ChatCard = func(ctx context.Context, pluginID string, uid, conv uuid.UUID, cardID, cardKey string, payload json.RawMessage, text string) (*chat.Message, bool, error) {
		m, created, err := c.chat.UpsertCard(ctx, uid, conv, cardID, cardKey, payload, text)
		if err != nil {
			return nil, false, err
		}
		card, _ := json.Marshal(map[string]any{"pluginId": pluginID, "cardId": cardID, "cardKey": cardKey, "payload": payload})
		m.Card = card
		typ := events.MessageDone
		if created {
			typ = events.MessageCreated
		}
		c.events.Publish(ctx, events.Event{Type: typ, UserID: &uid, Data: m})
		c.events.Publish(ctx, events.Event{Type: events.MessageDone, UserID: &uid, Data: m})
		return m, created, nil
	}
	c.plugins.ChatAnswer = func(ctx context.Context, uid, userMsgID uuid.UUID) (status, text, errClass, errText string, err error) {
		_ = uid
		m, err := c.chat.AnswerFor(ctx, userMsgID)
		if err != nil {
			return "", "", "", "", err
		}
		if m == nil {
			return "running", "", "", "", nil
		}
		status = m.Status
		if status == "pending" || status == "streaming" {
			status = "running"
		}
		return status, m.Text, derefString(m.ErrorClass), derefString(m.ErrorText), nil
	}
	c.accounts = &accounts.Service{Pool: pool, S3: s3, Events: pub, Ledger: c.ledger}
	c.accounts.Lifecycle = func(ctx context.Context, uid uuid.UUID, event string) {
		c.plugins.EmitUser(ctx, uid, event)
	}
	c.groups = &groups.Service{Pool: pool, Registry: c.registry, Users: c.users, Inbox: c.chatAPI,
		RetentionDays: c.accounts.Retention, DeleteData: c.accounts.DeleteUserData}
	c.accounts.Groups = c.groups
	c.mail = &email.Mail{Pool: pool, Registry: c.registry, Inbox: c.chatAPI, Attachments: c.chatAPI.Attachments(), Events: pub,
		WebURL: cfg.PublicWebURL, ReplyLimit: cfg.EmailReplyLimit, AttachMax: cfg.EmailAttachMax, InboundMax: cfg.EmailInboundMax,
		Accounts: func(ctx context.Context, addr string) (*email.Account, error) {
			u, err := c.users.ByEmail(ctx, addr)
			if err != nil || u == nil {
				return nil, err
			}
			return &email.Account{ID: u.ID, Status: u.Status, Language: u.Language}, nil
		}}
	c.chanAPI = &channels.API{Registry: c.registry, Keys: c.keys,
		Validators: map[string]channels.Validator{domain.ChannelTelegram: channels.ValidateTelegram, domain.ChannelVKTeams: channels.ValidateVKTeams,
			domain.ChannelEmail: email.Validate},
		Checkers: map[string]channels.Checker{
			domain.ChannelTelegram: c.checkTelegram,
			domain.ChannelVKTeams:  c.checkVKTeams,
			domain.ChannelEmail:    c.mail.Check,
		}}
	c.chatAPI.Channels = c.chanAPI.Mine
	// results of tasks go only to channels that can deliver now (R5)
	c.tasks.Deliverable = (&engine.Engine{Pool: pool, Users: c.users, Registry: c.registry, Keys: c.keys, Groups: c.groups}).Deliverable
	// FTR.NAB.MEM-0003 R7: the size chosen by the installer reaches every user, not only the new ones
	if cfg.SpaceQuota > 0 {
		if _, err := pool.Exec(ctx, `UPDATE spaces SET quota_bytes = $1 WHERE quota_bytes <> $1`, cfg.SpaceQuota); err != nil {
			slog.Warn("space quota: reconcile", "err", err)
		}
	}
	return c, nil
}

// seedChannels moves the Telegram configuration of FTR.NAB.CMN-0001 from the
// environment into the channel (once) and configures the adapters.
func (c *core) seedChannels(ctx context.Context) {
	if c.cfg.TelegramBotToken != "" {
		if err := c.registry.SeedSecrets(ctx, domain.ChannelTelegram, map[string]string{"botToken": c.cfg.TelegramBotToken,
			"webhookSecret": c.cfg.TelegramWebhookSecret}); err != nil {
			slog.Error("seed telegram channel", "err", err)
		}
	}
	for _, k := range []string{domain.ChannelTelegram, domain.ChannelVKTeams} {
		c.configureChannel(ctx, k)
	}
}

func randomSecret() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// configureChannel applies the settings of a channel to its adapter; it runs
// at start and whenever an administrator changes the channel (any pod).
func (c *core) configureChannel(ctx context.Context, kind string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	switch kind {
	case domain.ChannelTelegram:
		sec, enabled, err := c.registry.Config(ctx, kind, nil)
		if err != nil {
			slog.Error("telegram channel settings", "err", err)
			return
		}
		token := sec["botToken"]
		if token != "" && sec["webhookSecret"] == "" && c.api {
			// a bot set in the administration gets its webhook secret here
			if _, err := c.registry.Update(ctx, kind, channels.Patch{Secrets: map[string]string{"webhookSecret": randomSecret()}}, nil); err != nil {
				slog.Error("telegram webhook secret", "err", err)
			}
			return // the update configures the channel again
		}
		c.tg.Configure(token, sec["webhookSecret"])
		if token == "" || !enabled || !c.api {
			return
		}
		if err := c.tg.Setup(ctx, c.cfg.PublicAPIURL); err != nil {
			slog.Error("telegram webhook setup failed", "err", err)
			c.registry.SetStatus(ctx, kind, "error", err.Error())
			return
		}
		c.registry.SetSetting(ctx, kind, "username", c.tg.Username())
		c.registry.SetStatus(ctx, kind, "ok", "")
		slog.Info("telegram webhook registered", "bot", c.tg.Username())
	case domain.ChannelVKTeams:
		var st channels.VKTeamsSettings
		sec, enabled, err := c.registry.Config(ctx, kind, &st)
		if err != nil {
			slog.Error("vkteams channel settings", "err", err)
			return
		}
		c.vk.Configure(st.APIURL, sec["token"], st.BotID)
		if st.APIURL == "" || sec["token"] == "" || !enabled {
			return
		}
		info, err := c.vk.Me(ctx)
		if err != nil {
			c.registry.SetStatus(ctx, kind, "error", err.Error())
			return
		}
		c.registry.SetSetting(ctx, kind, "botNick", info.Nick)
		c.registry.SetSetting(ctx, kind, "botId", info.ID)
		c.registry.SetStatus(ctx, kind, "ok", "")
	case domain.ChannelEmail:
		c.mail.Reset()
	}
}

// checkTelegram checks the bot with the stored token: the adapter of this
// pod may not have re-read the channel yet (the change arrives as an event).
func (c *core) checkTelegram(ctx context.Context) error {
	sec, _, err := c.registry.Config(ctx, domain.ChannelTelegram, nil)
	if err != nil {
		return err
	}
	c.tg.Configure(sec["botToken"], sec["webhookSecret"])
	_, _, err = c.tg.Me(ctx)
	return err
}

// checkVKTeams checks the bot with the stored settings, like checkTelegram.
func (c *core) checkVKTeams(ctx context.Context) error {
	var st channels.VKTeamsSettings
	sec, _, err := c.registry.Config(ctx, domain.ChannelVKTeams, &st)
	if err != nil {
		return err
	}
	c.vk.Configure(st.APIURL, sec["token"], st.BotID)
	_, err = c.vk.Me(ctx)
	return err
}

func (c *core) close() {
	_ = c.producer.Close()
	c.pool.Close()
}

func (c *core) ready(ctx context.Context) error {
	if err := c.pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	if err := kafka.Ping(ctx, c.cfg.KafkaBrokers); err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	return nil
}

// serviceServer exposes /healthz, /readyz and /metrics on the service port.
func serviceServer(addr string, ready func(context.Context) error) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := ready(ctx); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle("/metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	return &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
}

// serve runs servers until ctx is done, then shuts them down gracefully: a stream that outlives the grace is a
// warning, not a failure of the process — the pod leaves anyway (FTR.NAB.CMN-0001 tech §3.2).
func serve(ctx context.Context, g *errgroup.Group, servers ...*http.Server) {
	for _, s := range servers {
		s := s
		g.Go(func() error {
			slog.Info("listening", "addr", s.Addr)
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		})
		g.Go(func() error {
			<-ctx.Done()
			sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := s.Shutdown(sctx); err != nil {
				// a stream that outlived the grace is not a reason to report the pod as failed: it is leaving
				// anyway, and a real failure is a listener that could not start (FTR.NAB.CMN-0001 tech §3.2)
				slog.Warn("shutdown did not finish", "addr", s.Addr, "err", err)
			}
			return nil
		})
	}
}

func (c *core) provider() auth.Provider {
	if c.cfg.AuthProvider == "oidc" {
		return &auth.OIDC{Issuer: c.cfg.OIDCIssuer, ClientID: c.cfg.OIDCClientID, Secret: c.cfg.OIDCClientSecret, Scopes: c.cfg.OIDCScopes, Name: c.cfg.OIDCProviderName}
	}
	return &auth.GitHub{BaseURL: c.cfg.GitHubBaseURL, APIURL: c.cfg.GitHubAPIURL, ClientID: c.cfg.GitHubClientID, Secret: c.cfg.GitHubClientSecret,
		AllowedOrg: c.cfg.GitHubAllowedOrg}
}

// PublicConfig is GET /api/v1/config.
type PublicConfig struct {
	AuthProvider    string   `json:"authProvider"`
	ProviderLabel   string   `json:"providerLabel"`
	AllowedOrg      string   `json:"allowedOrg,omitempty"`
	Languages       []string `json:"languages"`
	DefaultLanguage string   `json:"defaultLanguage"`
	UploadMaxBytes  int64    `json:"uploadMaxBytes"`
	Voice           bool     `json:"voice"`
	// VoiceStream: live dictation of the site (FTR.NAB.CHAT-0007 R3, R4); disabled — the voice is recorded.
	VoiceStream chat.Dictation `json:"voiceStream"`
	// VoiceMaxSeconds bounds a recording of the site (FTR.NAB.CHAT-0001 R20).
	VoiceMaxSeconds int `json:"voiceMaxSeconds"`
	// TurnStaleSeconds: an answer older than this is not being written any
	// more (FTR.NAB.CHAT-0004 R13): the site does not wait for it.
	TurnStaleSeconds int  `json:"turnStaleSeconds"`
	Spaces           bool `json:"spaces"`
	// PreviewOffice: documents and spreadsheets open in the preview (FTR.NAB.CHAT-0003 R22).
	PreviewOffice bool            `json:"previewOffice"`
	Channels      map[string]bool `json:"channels"`
	Version       string          `json:"version"`
	// BootstrapAdminsConfigured lets deploy checks confirm the first administrator.
	BootstrapAdminsConfigured bool `json:"bootstrapAdminsConfigured"`
	// FTR.NAB.PLG-0001: plugins available to the signed-in user and the top bar order.
	Plugins []plugins.PublicPlugin `json:"plugins"`
	Menu    []plugins.MenuItem     `json:"menu"`
}

// RunAPI serves the public API (:8080) and the internal API (:8081).
func RunAPI(ctx context.Context, cfg *config.Config, version string) error {
	c, err := newCore(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.close()
	if err := kafka.EnsureTopics(ctx, cfg.KafkaBrokers, kafka.AllTopics...); err != nil {
		slog.Warn("could not ensure kafka topics (auto-creation will be used)", "err", err)
	}
	c.api = true
	hub := events.NewHub()
	// the streams of the site end before the server shutdown: an open SSE never becomes idle, and the graceful
	// shutdown waited its whole grace for it (FTR.NAB.CMN-0001 tech §3.2)
	go func() {
		<-ctx.Done()
		hub.Close()
	}()
	go hub.Listen(ctx, c.pool)
	go c.registry.Listen(ctx, hub)
	c.seedChannels(ctx)
	if err := c.models.Bootstrap(ctx, cfg.BootstrapLLMType, cfg.BootstrapLLMURL, cfg.BootstrapLLMKey); err != nil {
		slog.Error("bootstrap model connection", "err", err)
	}
	// FTR.NAB.CMN-0001 R17a: a product of the same install signs in without an administrator. A wrong
	// configuration stops api; a failed write is logged like the other bootstrap steps and retried at the next start.
	if err := clients.ValidateBootstrap(cfg.BootstrapClients); err != nil {
		return err
	}
	if created, repaired, err := c.clients.Bootstrap(ctx, cfg.BootstrapClients); err != nil {
		slog.Error("bootstrap service clients", "err", err)
	} else if len(created) > 0 || len(repaired) > 0 {
		slog.Info("bootstrap service clients", "created", created, "repaired", repaired)
	}
	// FTR.NAB.CMN-0008 tech §5.2: the built-in profiles of this version.
	c.profiles.Cfg.Version = version
	if ms, err := c.profiles.SyncBuiltins(ctx); err != nil {
		slog.Error("sync sandbox profiles", "err", err)
	} else {
		for _, m := range ms {
			if err := c.pkgs.MarkAdded(ctx, m); err != nil {
				slog.Warn("mark added packages", "profile", m.Name, "err", err)
			}
		}
	}
	if err := c.plugins.Sync(ctx); err != nil {
		slog.Error("sync plugins", "err", err)
	}
	if err := c.catalog.StarterCatalog(ctx); err != nil {
		slog.Error("starter catalog", "err", err)
	}
	// FTR.HMR.CMN-0007: the built-in proxy, its checks and the files of runs.
	if err := c.proxies.EnsureBuiltin(ctx); err != nil {
		slog.Error("built-in proxies", "err", err)
	}
	go every(ctx, time.Minute, func() { c.proxies.CheckAll(ctx, c.proxyChecker()) })
	go every(ctx, 10*time.Minute, func() { c.services.SweepFiles(ctx) })
	// FTR.NAB.SPC-0001: sections follow the connections and the orphaned bundles go hourly.
	go every(ctx, 10*time.Minute, func() {
		if err := c.space.Reconcile(ctx); err != nil {
			slog.Warn("space reconcile", "err", err)
		}
	})
	go every(ctx, time.Hour, func() {
		if r, err := c.space.SweepBundles(ctx); err != nil {
			slog.Warn("space bundles", "err", err)
		} else if r.Total.Files > 0 {
			slog.Info("cleaned", "what", "space bundles", "files", r.Total.Files, "bytes", r.Total.Bytes)
		}
	})
	// FTR.NAB.CHAT-0003 tech §6: previews of office files
	previews := &preview.Service{Pool: c.pool, S3: c.s3, Cfg: preview.Config{ConvertURL: cfg.PreviewConvertURL, ConvertUser: cfg.PreviewConvertUser,
		ConvertPassword: cfg.PreviewConvertPassword, LegacyURL: cfg.PreviewLegacyURL, DocgenURL: cfg.PreviewDocgenURL, DocgenKey: cfg.PreviewDocgenKey,
		MaxBytes: cfg.PreviewMaxBytes, Parallel: cfg.PreviewParallel}}
	go every(ctx, time.Hour, func() {
		if n, err := previews.Sweep(ctx); err != nil {
			slog.Warn("sweep previews", "err", err)
		} else if n > 0 {
			slog.Info("cleaned", "what", "previews", "objects", n)
		}
	})
	// FTR.NAB.CMN-0006 tech §3.6: copies of files for MCP servers live an hour
	go every(ctx, 10*time.Minute, func() {
		if n, err := c.snapshots.Sweep(ctx); err != nil {
			slog.Warn("sweep copies of space files", "err", err)
		} else if n > 0 {
			slog.Info("cleaned", "what", "copies of space files", "objects", n)
		}
	})

	chatAPI := c.chatAPI
	chatAPI.PreviewOffice = previews.Cfg.Enabled()
	allowedModel := func(ctx context.Context, owner uuid.UUID, m groups.ModelChoice) bool {
		avail, err := c.models.AvailableFor(ctx, owner)
		if err != nil {
			return false
		}
		for _, a := range avail {
			if a.ConnectionID == m.ConnectionID && a.Model == m.Model {
				return true
			}
		}
		return false
	}

	bootstrap := map[string]bool{}
	for _, e := range cfg.BootstrapAdmins {
		bootstrap[domain.NormalizeEmail(e)] = true
	}
	prov := c.provider()
	authH := &auth.Handlers{Provider: prov, Users: c.users, PublicAPIURL: cfg.PublicAPIURL, WebURL: cfg.PublicWebURL,
		CookieDomain: cfg.CookieDomain, Secure: strings.HasPrefix(cfg.PublicAPIURL, "https://"), BootstrapAdmins: bootstrap,
		OnArchived: func(ctx context.Context, u *users.User, id *users.Identity) {
			var ni *accounts.Identity
			if id != nil {
				ni = &accounts.Identity{Issuer: id.Issuer, Subject: id.Subject}
			}
			if err := c.accounts.RequestRestore(ctx, u.ID, ni); err != nil {
				slog.ErrorContext(ctx, "restore request", "err", err)
			}
		}}
	pubCfg := PublicConfig{AuthProvider: prov.Kind(), ProviderLabel: prov.Label(), AllowedOrg: cfg.GitHubAllowedOrg, Languages: domain.Languages,
		DefaultLanguage: cfg.DefaultLanguage, UploadMaxBytes: cfg.UploadMaxBytes, Voice: c.chatAPI.ASR != nil, PreviewOffice: previews.Cfg.Enabled(),
		VoiceMaxSeconds: c.chatAPI.MaxVoiceSeconds, TurnStaleSeconds: int(chat.TurnStale(cfg.TurnTimeout).Seconds()), Spaces: c.space.Enabled,
		Version: version, BootstrapAdminsConfigured: len(cfg.BootstrapAdmins) > 0}
	if prov.Kind() == "oidc" {
		pubCfg.AllowedOrg = ""
	}
	actorOf := func(ctx context.Context, uid uuid.UUID) access.Actor {
		email, _ := c.userEmail(ctx, uid)
		return access.Actor{ID: uid, Email: email}
	}
	adminUsers := &admin.Users{Repo: c.users,
		Channels:      func(ctx context.Context, uid uuid.UUID) (any, error) { return c.registry.OfUser(ctx, uid) },
		GroupAgents:   func(ctx context.Context, uid uuid.UUID) (any, error) { return c.groups.List(ctx, "", &uid) },
		AccessChanged: c.access.Changed}
	c.users.RoleChanged = func(ctx context.Context, tx pgx.Tx, actor, uid uuid.UUID, admin bool) error {
		return c.access.AdminChanged(ctx, tx, actorOf(ctx, actor), uid, admin)
	}
	builtin := mcp.NewServer(c.signer)
	confirms := &confirm.Service{Pool: c.pool, Box: c.box, Events: c.events, TTL: cfg.ConfirmationTTL,
		Execute: func(ctx context.Context, p *confirm.Pending, args json.RawMessage) (string, bool, error) {
			if p.ItemID == nil {
				return builtin.Execute(ctx, mcp.Grant{UserID: p.UserID, Conversation: p.ConversationID, Channel: domain.ChannelWeb}, p.Tool, args)
			}
			return c.catalog.CallTool(ctx, p.UserID, *p.ItemID, p.Tool, args)
		},
		FollowUp: func(ctx context.Context, uid, conv uuid.UUID, text string, meta json.RawMessage) error {
			_, err := chatAPI.Post(ctx, uid, &conv, text, domain.ChannelWeb, nil, nil, meta)
			return err
		}}
	imp := &importer.Importer{Models: c.models, Catalog: c.catalog, Services: c.services}

	r := chi.NewRouter()
	r.Use(httpx.Observe)
	r.Use(httpx.CORS(cfg.CORSAllowedOrigins))
	authH.Routes(r)
	r.Get("/.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=600")
		httpx.JSON(w, 200, c.signer.JWKS())
	})
	c.clients.TokenRoute(r)
	r.Route("/api/v1", func(r chi.Router) {
		r.With(authH.Authenticate).Get("/config", func(w http.ResponseWriter, r *http.Request) {
			cfg := pubCfg
			cfg.VoiceStream = c.chatAPI.Dictation(r.Context())
			cfg.Channels = map[string]bool{}
			for _, k := range []string{domain.ChannelTelegram, domain.ChannelVKTeams, domain.ChannelEmail} {
				cfg.Channels[k] = c.registry.Enabled(r.Context(), k)
			}
			cfg.Plugins = []plugins.PublicPlugin{}
			cfg.Menu = []plugins.MenuItem{}
			if p, _ := httpx.MustPrincipal(r); p != nil {
				if pl, err := c.plugins.Available(r.Context(), p.UserID); err == nil {
					cfg.Plugins = pl
				}
				if menu, err := c.plugins.Menu(r.Context(), p.UserID); err == nil {
					cfg.Menu = menu
				}
			}
			httpx.JSON(w, 200, cfg)
		})
		c.catalog.CallbackRoute(r)
		r.Group(func(r chi.Router) {
			r.Use(authH.Authenticate, auth.RequireSession)
			r.Get("/session", func(w http.ResponseWriter, r *http.Request) { httpx.JSON(w, 200, map[string]bool{"ok": true}) })
			r.Group(func(r chi.Router) {
				r.Use(auth.RequireActive)
				chatAPI.Routes(r, true)
				previews.Routes(r)
				r.HandleFunc("/plugins/{id}/*", c.plugins.ProxyPublic)
				c.tasks.Routes(r)
				c.space.Routes(r)
				c.space.TreeRoutes(r)
				c.space.SkillRoutes(r)
				c.catalog.Routes(r)
				c.chanAPI.Routes(r)
				c.groups.Routes(r, allowedModel)
				confirms.Routes(r)
				c.ledger.UserRoutes(r)
				r.Get("/events", events.SSEHandler(hub, c.pool))
			})
		})
	})
	r.Route("/admin/api/v1", func(r chi.Router) {
		r.Use(authH.Authenticate, auth.RequireSession, auth.RequireAdmin)
		adminUsers.Routes(r)
		c.models.AdminRoutes(r)
		c.access.Routes(r, func(r *http.Request) access.Actor { // FTR.NAB.CMN-0007 tech §2
			p, _ := httpx.MustPrincipal(r)
			if p == nil {
				return access.Actor{}
			}
			return actorOf(r.Context(), p.UserID)
		}, c.models.ModelInfo)
		// FTR.NAB.CHAT-0001 R22, FTR.NAB.MEM-0003 R8: the state of both lanes of the recognizer of speech
		wc, _ := c.chatAPI.ASR.(*asr.Client)
		var bc *asr.Client
		if cfg.ASRBatchURL != "" {
			bc = asr.New(cfg.ASRBatchURL)
		}
		r.Get("/voice", asr.StatusHandlerLanes(cfg.ASRURL, cfg.ASRBatchURL, wc, bc))
		c.catalog.AdminRoutes(r, cfg.SecretsKey)
		c.services.AdminRoutes(r)
		c.profiles.AdminRoutes(r)
		c.proxies.AdminRoutes(r, c.proxyChecker)
		c.pkgs.AdminRoutes(r)
		c.clients.AdminRoutes(r)
		c.ledger.AdminRoutes(r)
		c.chanAPI.AdminRoutes(r)
		c.mail.LogRoute(r)
		c.accounts.AdminRoutes(r)
		c.plugins.AdminRoutes(r)
		r.HandleFunc("/plugins/{id}/*", c.plugins.ProxyAdmin)
		c.groups.AdminRoutes(r, allowedModel)
		c.space.AdminRoutes(r)
		(&agentpods.Admin{Pool: c.pool, Local: cfg.AgentExecutor != "k8s", Audit: func(ctx context.Context, admin, owner uuid.UUID, title string) {
			args, _ := json.Marshal(map[string]any{"owner": owner, "title": title})
			c.ledger.Audit(ctx, ledger.Entry{AgentKind: "personal", Agent: "nabu", UserID: &admin, Channel: "admin", Tool: "agent_pod.stop", Result: "ok"}, string(args), nil)
		}}).AdminRoutes(r)
	})
	c.services.EventsRoute(r, hub, func(r *http.Request) (uuid.UUID, bool) {
		cl, err := c.signer.Verify(httpx.Bearer(r), jwt.AudClient)
		if err != nil {
			return uuid.Nil, false
		}
		id, err := uuid.Parse(strings.TrimPrefix(cl.Subject, "client:"))
		return id, err == nil
	})
	r.Route("/client/v1", func(r chi.Router) {
		r.Use(auth.ClientAuth(c.signer, c.clients.Load))
		c.services.ClientRoutes(r)
		c.services.FilesRoutes(r)
		imp.Route(r)
		c.accounts.ClientRoutes(r)
		r.Route("/me", func(r chi.Router) {
			r.Use(auth.Delegation(c.users, c.registry.Open))
			chatAPI.Routes(r, false)
			previews.Routes(r) // FTR.HMR.CMN-0007 R26
			r.Get("/events", events.SSEHandler(hub, c.pool))
		})
	})
	// the webhook is always mounted: the bot may be set in the administration later
	wh := &channels.Webhook{Bot: c.tg, Keys: c.keys, Registry: c.registry, Users: c.users, Inbox: chatAPI, Groups: c.groups,
		Attachments: chatAPI.Attachments(), MaxFile: cfg.UploadMaxBytes, WebURL: cfg.PublicWebURL}
	wh.Route(r)
	c.catalog.HookRoute(r, cfg.SecretsKey)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		httpx.Error(w, r, apperr.NotFound("not_found", "not found"))
	})

	builtin.RegisterProvider(c.plugins.MCPTools)
	builtin.Register(c.space.Tool())
	builtin.Register(c.space.SkillTools()...)
	if c.space.Enabled {
		builtin.Register(c.pkgs.Tool()) // FTR.NAB.CMN-0008 R10
	}
	builtin.Register(chatAPI.AttachTool(func(ctx context.Context, uid uuid.UUID, p string, max int64) ([]byte, error) {
		data, err := c.snapshots.Read(ctx, uid, p, max)
		switch {
		case errors.Is(err, catalog.ErrFileNotFound), errors.Is(err, catalog.ErrFileInvalid):
			return nil, &mcp.ToolError{Msg: "no such file in your space: " + p}
		case errors.Is(err, catalog.ErrFileTooLarge):
			return nil, &mcp.ToolError{Msg: fmt.Sprintf("the file is larger than %d MB", max>>20)}
		}
		return data, err
	}))
	builtin.Register(c.snapshots.WaitTool()) // FTR.NAB.CHAT-0001 R33: a file the user has just uploaded
	builtin.Register(c.tasks.Tools()...)
	builtin.Allowed = c.users.Allowed
	builtin.ChannelOf = c.chat.LastUserChannel
	c.catalog.ChannelOf = c.chat.LastUserChannel // FTR.NAB.CHAT-0002 R6
	// R9: in mail topics tools that change data wait for the user
	builtin.Hold = func(ctx context.Context, g mcp.Grant, tool string, args json.RawMessage) (string, bool) {
		return confirms.Hold(ctx, g.Conversation, g.UserID, nil, confirm.Builtin, tool, args)
	}
	internal := chi.NewRouter()
	internal.Use(httpx.Observe)
	internal.Handle("/internal/v1/mcp", builtin)
	(&gigachat.Bridge{Client: c.models.GigaChat, Lookup: c.models.BridgeConn, Verify: c.models.VerifyBridge}).Routes(internal)
	c.catalog.ProxyRoutes(internal, c.userEmail, func(ctx context.Context, conv, uid, item uuid.UUID, server, tool string, args json.RawMessage) (string, bool) {
		return confirms.Hold(ctx, conv, uid, &item, server, tool, args)
	})
	c.space.InternalRoutes(internal)
	c.profiles.InternalRoutes(internal, c.signer)
	c.services.InternalRoutes(internal, c.signer)
	c.pkgs.InternalRoutes(internal)
	c.plugins.InternalRoutes(internal)

	api := &http.Server{Addr: cfg.HTTPAddr, Handler: otelhttp.NewHandler(r, "http"), ReadHeaderTimeout: 15 * time.Second}
	internalHTTP := &http.Server{Addr: cfg.InternalAddr, Handler: otelhttp.NewHandler(internal, "internal"), ReadHeaderTimeout: 15 * time.Second}
	g, gctx := errgroup.WithContext(ctx)
	serve(gctx, g, api, internalHTTP, serviceServer(cfg.ServiceAddr, c.ready))
	return g.Wait()
}

// RunWorker consumes the topics, runs the scheduler, the sandbox reaper and
// the periodic maintenance.
func RunWorker(ctx context.Context, cfg *config.Config) error {
	c, err := newCore(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.close()
	if err := kafka.EnsureTopics(ctx, cfg.KafkaBrokers, kafka.AllTopics...); err != nil {
		slog.Warn("could not ensure kafka topics", "err", err)
	}
	relayStore := &space.RelayStore{Pool: c.pool, Events: c.events}
	var sandboxes *space.Sandboxes
	if cfg.SandboxExecutor == "k8s" {
		sandboxes = &space.Sandboxes{Pool: c.pool, K8s: k8s.NewInCluster(), Space: c.space, Events: c.events, Cfg: space.SandboxConfig{
			Namespace: cfg.SandboxNamespace, Image: cfg.SandboxImage, CPU: cfg.SandboxCPU, Memory: cfg.SandboxMemory, Quota: cfg.SpaceQuota,
			IdleTimeout: cfg.SandboxIdleTimeout, RelayURL: cfg.RelaySandboxWSURL, APIURL: cfg.InternalURL, Exclude: cfg.SandboxExclude, TokenTTL: 7 * 24 * time.Hour,
			InitImage: cfg.SandboxInitImage, PullSecrets: cfg.SandboxPullSecrets, EgressURL: cfg.EgressURL}, Profiles: c.profiles, Proxies: c.proxies}
	}
	if sandboxes != nil {
		c.pkgs.StartFailure = sandboxes.RecordStartError // FTR.NAB.CMN-0008 R20: the reason of a start outlives the pod
	}
	hub := events.NewHub()
	go hub.Listen(ctx, c.pool)
	go c.registry.Listen(ctx, hub)
	c.seedChannels(ctx)
	adapters := map[string]channels.Adapter{domain.ChannelTelegram: c.tg, domain.ChannelVKTeams: c.vk}
	confirms := &confirm.Service{Pool: c.pool, Box: c.box, Events: c.events, TTL: cfg.ConfirmationTTL}
	c.mail.Pending = confirms.PendingSince
	eng := &engine.Engine{
		Cfg: engine.Config{InternalURL: cfg.InternalURL, RelayInternalURL: cfg.RelayInternalURL, TurnTimeout: cfg.TurnTimeout,
			TurnSilenceTimeout: cfg.TurnSilenceTimeout,
			TaskRunTimeout:     cfg.TaskRunTimeout, RunChangesTimeout: cfg.RunChangesTimeout, SessionMaxAge: 12 * time.Hour, PiVersion: cfg.PiVersion,
			Subagents:     subagentLimits(cfg),
			StallDetector: cfg.StallDetectorEnabled, StallRepeatLimit: cfg.StallRepeatLimit, StallErrorLimit: cfg.StallErrorLimit,
			StallWrapupTimeout: cfg.StallWrapupTimeout},
		Pool: c.pool, Op: c.operator, Users: c.users, Chat: c.chat, Models: c.models, Catalog: c.catalog, Tasks: c.tasks,
		Space: c.space, Sandboxes: sandboxes, Files: c.snapshots, Services: c.services, Ledger: c.ledger, Signer: c.signer, S3: c.s3, Events: c.events,
		Bus: c.producer, Adapters: adapters, Registry: c.registry, Keys: c.keys, Groups: c.groups, Mail: c.mail,
		Connected: func(ctx context.Context, id string) bool {
			_, ok, _ := relayStore.Lookup(ctx, id)
			return ok
		},
	}
	c.accounts.Sandboxes = sandboxStopper{sandboxes}
	c.accounts.CloseSessions = eng.CloseSessions
	// FTR.NAB.CMN-0004: conversations and tasks run in the pod of their owner.
	pods := &agentpods.Manager{Cfg: podsConfig(cfg), Pool: c.pool, Signer: c.signer, Bus: c.producer, Events: c.events, Shared: c.operator,
		Expire: eng.QueueExpired, Notify: eng.QueueNotify, Waiting: eng.QueueTyping}
	if !pods.Cfg.Local {
		pods.Kube = k8s.NewInCluster()
	}
	eng.Pods = pods
	vkPoller := &channels.VKPoller{Bot: c.vk, Pool: c.pool, Registry: c.registry, Users: c.users, Inbox: c.chatAPI, Groups: c.groups,
		Attachments: c.chatAPI.Attachments(), MaxFile: cfg.UploadMaxBytes,
		ByEmail: func(ctx context.Context, addr string) (uuid.UUID, bool) {
			u, err := c.users.ByEmail(ctx, addr)
			if err != nil || u == nil {
				return uuid.Nil, false
			}
			return u.ID, true
		}}
	g, gctx := errgroup.WithContext(ctx)
	serve(gctx, g, serviceServer(cfg.ServiceAddr, c.ready))
	g.Go(func() error { c.mail.Run(gctx); return nil })         // one IMAP receiver per instance (advisory lock)
	g.Go(func() error { vkPoller.Run(gctx); return nil })       // one VK Teams poller per instance
	g.Go(func() error { c.accounts.RunJobs(gctx); return nil }) // the steps of archiving
	g.Go(func() error { return runPurge(gctx, cfg, c.accounts) })
	g.Go(func() error { return runModelsRefresh(gctx, cfg, c.models) })
	g.Go(func() error {
		return kafka.ConsumeParallel(gctx, cfg.KafkaBrokers, "nabu-worker", kafka.TopicInbound, cfg.InboundWorkers, eng.HandleInbound)
	})
	g.Go(func() error {
		return kafka.Consume(gctx, cfg.KafkaBrokers, "nabu-worker", kafka.TopicOutbound, eng.HandleOutbound)
	})
	g.Go(func() error {
		return kafka.ConsumeParallel(gctx, cfg.KafkaBrokers, "nabu-worker", kafka.TopicTaskRun, 2, eng.HandleTaskRun)
	})
	g.Go(func() error {
		return kafka.ConsumeParallel(gctx, cfg.KafkaBrokers, "nabu-worker", kafka.TopicRuns, 2, eng.HandleRun)
	})
	g.Go(func() error { // FTR.NAB.CHAT-0004 R13: the answers that no turn writes any more
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-gctx.Done():
				return nil
			case <-t.C:
				eng.CloseStaleAnswers(gctx)
			}
		}
	})
	g.Go(func() error { // a service run whose worker stopped renewing its lease
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-gctx.Done():
				return nil
			case <-t.C:
				eng.SweepRuns(gctx)
			}
		}
	})
	g.Go(func() error { // FTR.NAB.CMN-0001 tech §3.2, decision 27: the journal of the user stream
		t := time.NewTicker(10 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-gctx.Done():
				return nil
			case <-t.C:
				if err := events.Cleanup(gctx, c.pool); err != nil {
					slog.WarnContext(gctx, "clean the journal of events", "err", err)
				}
			}
		}
	})
	g.Go(func() error { c.tasks.Run(gctx); return nil })
	g.Go(func() error { c.plugins.RunJobs(gctx, 5*time.Second); return nil })
	g.Go(func() error { pods.Run(gctx); return nil }) // one manager of agent pods per instance (advisory lock)
	if sandboxes != nil {
		g.Go(func() error { sandboxes.Run(gctx); return nil })
		// FTR.NAB.CMN-0008 tech §5.6, §5.7: checks of custom images and the
		// preloading of the images of assigned profiles.
		profiles := &sandboxprofile.Worker{Profiles: c.profiles, K8s: sandboxes.K8s, Signer: c.signer,
			Cfg: sandboxprofile.WorkerConfig{Namespace: cfg.SandboxNamespace, InitImage: cfg.SandboxInitImage, PullSecrets: cfg.SandboxPullSecrets,
				ProbeTimeout: cfg.SandboxProbeTimeout, APIURL: cfg.InternalURL},
			OnReady: func(ctx context.Context, m sandboxprofile.Manifest) {
				if err := c.pkgs.MarkAdded(ctx, m); err != nil {
					slog.Warn("mark added packages", "profile", m.Name, "err", err)
				}
			}}
		g.Go(func() error {
			postgres.RunLocked(gctx, c.pool, "sandbox-profiles", time.Minute, profiles.Run)
			return nil
		})
	}
	g.Go(func() error {
		maintenance := func() {
			if ids, err := c.chat.ArchiveIdle(gctx, cfg.TopicArchiveAfter); err != nil {
				slog.Warn("archive topics", "err", err)
			} else {
				for _, uid := range ids {
					uid := uid
					c.events.Publish(gctx, events.Event{Type: events.ConversationUpdated, UserID: &uid, Data: map[string]any{}})
				}
			}
			if err := c.ledger.Partitions(gctx, cfg.AuditRetention); err != nil {
				slog.Warn("audit partitions", "err", err)
			}
			confirms.Expire(gctx)
			c.accounts.CountUsers(gctx)
		}
		maintenance()
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		n := 0
		for {
			select {
			case <-gctx.Done():
				return nil
			case <-t.C:
				maintenance()
				if n++; n%6 == 0 {
					c.catalog.SyncAll(gctx) // git skill sources, besides the push webhook
				}
			}
		}
	})
	return g.Wait()
}

// sandboxStopper stops sandboxes when they are enabled.
type sandboxStopper struct{ s *space.Sandboxes }

func (s sandboxStopper) Stop(ctx context.Context, uid uuid.UUID) error {
	if s.s == nil {
		return nil
	}
	return s.s.Stop(ctx, uid)
}

// runPurge deletes archived accounts after their retention by PURGE_SCHEDULE
// (tech §10).
func runPurge(ctx context.Context, cfg *config.Config, acc *accounts.Service) error {
	loc, err := time.LoadLocation(cfg.DefaultTimezone)
	if err != nil {
		loc = time.UTC
	}
	sched, err := cron.ParseStandard(cfg.PurgeSchedule)
	if err != nil {
		return fmt.Errorf("PURGE_SCHEDULE: %w", err)
	}
	for {
		next := sched.Next(time.Now().In(loc))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Until(next)):
		}
		n, err := acc.Purge(ctx) // idempotent: two workers delete the same rows once
		if err != nil {
			slog.Error("purge", "err", err)
			continue
		}
		slog.Info("purge finished", "accounts", n)
	}
}

// runModelsRefresh asks the providers for their models by MODELS_REFRESH_CRON
// (FTR.NAB.CHAT-0001 R10): new models are marked, gone ones too.
func runModelsRefresh(ctx context.Context, cfg *config.Config, ms *models.Service) error {
	sched, err := cron.ParseStandard(cfg.ModelsRefreshCron)
	if err != nil {
		return fmt.Errorf("MODELS_REFRESH_CRON: %w", err)
	}
	for {
		next := sched.Next(time.Now())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Until(next)):
		}
		ms.RefreshAll(ctx)
	}
}

// RunRelay serves the relay (:8085): the WebSocket of workspaces and the
// calls of the agent operator.
func RunRelay(ctx context.Context, cfg *config.Config) error {
	pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	pod := os.Getenv("POD_IP")
	if pod == "" {
		pod, _ = os.Hostname()
	}
	port := cfg.RelayAddr
	if i := strings.LastIndex(port, ":"); i >= 0 {
		port = port[i:]
	}
	srv := relay.NewServer(relay.Config{Pod: pod + port}, jwt.NewSigner(cfg.PublicAPIURL, cfg.SecretsKey),
		&space.RelayStore{Pool: pool, Events: events.NewPGPublisher(pool)})
	r := chi.NewRouter()
	r.Use(httpx.Observe)
	srv.Routes(r)
	g, gctx := errgroup.WithContext(ctx)
	serve(gctx, g, &http.Server{Addr: cfg.RelayAddr, Handler: r, ReadHeaderTimeout: 15 * time.Second},
		serviceServer(cfg.ServiceAddr, func(ctx context.Context) error { return pool.Ping(ctx) }))
	return g.Wait()
}

// RunEgress serves the egress gateway of sandboxes (FTR.HMR.CMN-0007 tech
// §3.5). It reads only the addresses of proxies; no HTTP server timeouts on
// the listener: a tunnel lives as long as it has traffic.
func RunEgress(ctx context.Context, cfg *config.Config) error {
	pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	px := &proxies.Service{Pool: pool}
	gw := &egress.Gateway{Signer: jwt.NewSigner(cfg.PublicAPIURL, cfg.SecretsKey), Allow: px.Allow}
	g, gctx := errgroup.WithContext(ctx)
	serve(gctx, g, &http.Server{Addr: cfg.EgressListen, Handler: gw, ReadHeaderTimeout: 15 * time.Second},
		serviceServer(cfg.ServiceAddr, func(ctx context.Context) error { return pool.Ping(ctx) }))
	return g.Wait()
}

// RunOperator serves the agent operator: the internal API and health.
func RunOperator(ctx context.Context, op *operator.Operator, listenAddr, serviceAddr string, piCommand []string) error {
	ready := func(context.Context) error {
		if len(piCommand) == 0 {
			return errors.New("PI_BINARY is empty")
		}
		if _, err := exec.LookPath(piCommand[0]); err != nil {
			return fmt.Errorf("pi: %w", err)
		}
		return nil
	}
	srv := &http.Server{Addr: listenAddr, Handler: otelhttp.NewHandler(op.Handler(), "agent"), ReadHeaderTimeout: 15 * time.Second}
	g, gctx := errgroup.WithContext(ctx)
	serve(gctx, g, srv, serviceServer(serviceAddr, ready))
	if addr := op.SubagentAddr(); addr != "" { // FTR.NAB.CMN-0009: loopback only, for the Pi of the pod
		serve(gctx, g, &http.Server{Addr: addr, Handler: op.SubagentHandler(), ReadHeaderTimeout: 15 * time.Second})
	}
	g.Go(func() error { op.Run(gctx); return nil })
	return g.Wait()
}

// RunMigrate applies database migrations.
func RunMigrate(ctx context.Context, cfg *config.Config) error {
	return postgres.Migrate(ctx, cfg.DatabaseURL)
}

// RunCleaner removes expired data in one pass (a CronJob).
func RunCleaner(ctx context.Context, cfg *config.Config) error {
	pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	// FTR.NAB.SPC-0001 R2, R9: the TTL of .pi-output and of the other files.
	if s3, err := storage.NewS3(ctx, cfg.S3Endpoint, cfg.S3AccessKey, cfg.S3SecretKey, cfg.S3Bucket, cfg.S3UseSSL); err == nil {
		if r, err := (&space.Service{Pool: pool, S3: s3}).CleanupAll(ctx); err != nil {
			slog.Warn("space retention", "err", err)
		} else {
			slog.Info("cleaned", "what", "space files", "files", r.Total.Files, "bytes", r.Total.Bytes)
		}
	} else {
		slog.Warn("space retention: storage", "err", err)
	}
	for name, q := range map[string]string{
		"sessions":    `DELETE FROM user_sessions WHERE expires_at < now()`,
		"link codes":  `DELETE FROM link_codes WHERE expires_at < now() - interval '1 day'`,
		"tg attempts": `DELETE FROM telegram_bind_attempts WHERE at < now() - interval '1 day'`,
		"mail rate":   `DELETE FROM email_rate WHERE window_start < now() - interval '2 days'`,
		"jobs":        `DELETE FROM account_jobs WHERE finished_at < now() - interval '30 days'`,
		"oauth":       `DELETE FROM oauth_states WHERE expires_at < now()`,
		"run events":  `DELETE FROM run_events WHERE created_at < now() - interval '30 days'`,
		// FTR.NAB.CMN-0008 R12
		"package signals": `DELETE FROM package_signals WHERE day < current_date - 180`,
		// FTR.NAB.CMN-0008 R20, FTR.NAB.CMN-0001 decision 34: the reason of a failed start
		"sandbox starts": `DELETE FROM sandbox_start_errors WHERE created_at < now() - interval '1 day'`,
		"connections":    `DELETE FROM workspace_connections WHERE last_ping_at < now() - interval '10 minutes'`,
		"harness":        `DELETE FROM harness_sessions WHERE closed_at < now() - interval '30 days'`,
	} {
		tag, err := pool.Exec(ctx, q)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		slog.Info("cleaned", "what", name, "rows", tag.RowsAffected())
	}
	// the mail log is kept as long as the audit (arch §8)
	if _, err := pool.Exec(ctx, `DELETE FROM email_log WHERE at < now() - make_interval(secs => $1)`, cfg.AuditRetention.Seconds()); err != nil {
		return fmt.Errorf("mail log: %w", err)
	}
	return (&ledger.Ledger{Pool: pool}).Partitions(ctx, cfg.AuditRetention)
}

func podsConfig(cfg *config.Config) agentpods.Config {
	return agentpods.Config{Local: cfg.AgentExecutor != "k8s", Namespace: cfg.AgentNamespace, Image: cfg.AgentImage,
		CPURequest: cfg.AgentPodCPURequest, CPU: cfg.AgentPodCPU, MemoryRequest: cfg.AgentPodMemRequest, Memory: cfg.AgentPodMemory,
		Work: cfg.AgentPodWork, MaxSessions: cfg.AgentPodMaxSessions, SessionIdle: cfg.AgentIdleTimeout,
		IdleTimeout: cfg.AgentPodIdleTimeout, MinIdle: cfg.AgentPodMinIdle, PodsMax: cfg.AgentPodsMax, StartParallel: cfg.AgentStartParallel,
		StartTimeout: cfg.AgentStartTimeout, ScheduleTimeout: cfg.AgentScheduleTimeout, QueueTimeout: cfg.AgentQueueTimeout,
		TurnTimeout: max(cfg.TurnTimeout, cfg.TaskRunTimeout), WarmWindow: cfg.AgentWarmWindow, WarmShare: cfg.AgentWarmShare, WarmMax: cfg.AgentWarmMax}
}

// userEmail is the email of a user who may use the agent.
func (c *core) userEmail(ctx context.Context, uid uuid.UUID) (string, bool) {
	u, err := c.users.Get(ctx, uid)
	if err != nil || u == nil || u.Status == "blocked" || u.Status == "archived" {
		return "", false
	}
	return u.Email, true
}

// ChatSkills are the skills a user may call (FTR.NAB.CHAT-0001 R4); for the
// technical user of a group, those of the group agent (R6): the skills its
// owner chose within the owner's access (FTR.NAB.CMN-0007 R12).
func ChatSkills(ctx context.Context, cat *catalog.Service, gs *groups.Service, sp *space.Service, uid uuid.UUID) ([]chat.Skill, error) {
	var list []catalog.Skill
	var err error
	if ga, gerr := gs.ByDataUser(ctx, uid); gerr == nil && ga != nil {
		owner := uuid.Nil
		if ga.OwnerID != nil {
			owner = *ga.OwnerID
		}
		list, err = cat.GroupSkills(ctx, owner, ga.Skills)
	} else {
		list, err = cat.SkillsFor(ctx, uid)
		if err == nil && sp != nil && sp.Enabled {
			if own, oerr := sp.OwnSkills(ctx, uid); oerr == nil {
				seen := map[string]bool{}
				for _, s := range list {
					seen[s.Name] = true
				}
				for _, s := range own {
					if s.Valid && !seen[s.Name] {
						list = append(list, catalog.Skill{Name: s.Name, Description: s.Description, Source: "own", ItemTitle: ""})
					}
				}
			}
		}
	}
	out := make([]chat.Skill, 0, len(list))
	for _, s := range list {
		out = append(out, chat.Skill(s))
	}
	return out, err
}

// subagentLimits are the limits of the subagents of agents (FTR.NAB.CMN-0009
// R6); nil when SUBAGENTS_ENABLED=false (R10).
func subagentLimits(cfg *config.Config) *agent.SubagentLimits {
	if !cfg.SubagentsEnabled {
		return nil
	}
	return &agent.SubagentLimits{MaxParallel: cfg.SubagentMaxParallel, MaxPerTurn: cfg.SubagentMaxPerTurn,
		Timeout: agent.Duration(cfg.SubagentTimeout), ResultChars: cfg.SubagentResultChars, SlotWait: agent.Duration(cfg.SubagentSlotWait)}
}

// proxyChecker checks proxies through the egress gateway; nil when the
// gateway is off on the stand (FTR.HMR.CMN-0007 R16).
func (c *core) proxyChecker() proxies.Checker {
	if c.cfg.EgressURL == "" {
		return nil
	}
	return egress.Check(c.cfg.EgressURL, c.signer)
}

// every runs fn every d until ctx ends.
func every(ctx context.Context, d time.Duration, fn func()) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn()
		}
	}
}

// pingEmbeddings checks that a model connection answers embeddings (used by
// the connection check for models of embeddings).
func pingEmbeddings(ctx context.Context, baseURL, key, model string) error {
	body, _ := json.Marshal(map[string]any{"model": model, "input": []string{"ping"}})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+"/embeddings", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("embeddings: HTTP %d", resp.StatusCode)
	}
	var out struct {
		Data []json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&out); err != nil {
		return err
	}
	if len(out.Data) == 0 {
		return fmt.Errorf("embeddings: empty answer")
	}
	return nil
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
