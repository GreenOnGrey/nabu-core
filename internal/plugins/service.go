package plugins

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/GreenOnGrey/nabu-core/internal/access"
	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/chat"
	"github.com/GreenOnGrey/nabu-core/internal/ledger"
	"github.com/GreenOnGrey/nabu-core/internal/platform/asr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
	"github.com/GreenOnGrey/nabu-core/internal/services"
)

// Service is the registry and gateway of plugins.
type Service struct {
	Pool       *pgxpool.Pool
	Signer     *jwt.Signer
	Access     *access.Service
	Events     events.Publisher
	Installs   []Install
	Enabled    bool
	Timeout    time.Duration
	MaxBody    int64
	HTTPClient *http.Client
	Ledger     *ledger.Ledger
	Services   *services.Service
	// Models is the model gateway used by plugins (FTR.NAB.MEM-0004 tech §3.5).
	Models ModelResolver
	// UserEmail resolves the email of an active user for model attribution
	// (FTR.NAB.CMN-0012 R4); nil uses the database.
	UserEmail func(ctx context.Context, uid uuid.UUID) (string, bool)
	// PostMessage posts a message on behalf of a plugin to the user's main conversation
	// (FTR.NAB.MEM-0004 digest delivery).
	PostMessage func(ctx context.Context, uid uuid.UUID, title, text string, card json.RawMessage) error
	// TranscribeMeeting calls the recogniser for a plugun meeting recording (FTR.NAB.MEM-0003 R3).
	TranscribeMeeting func(ctx context.Context, audio io.Reader, filename, language, key string) (*asr.Transcript, error)
	// CallSource invokes a source MCP tool of a catalog item with the user's access (FTR.NAB.MEM-0004 R4).
	CallSource func(ctx context.Context, uid, itemID uuid.UUID, tool string, args json.RawMessage) (string, error)
	// Chat is the conversation layer shared by the site, delegated clients and
	// the internal plugin bridge (FTR.NAB.DSH-0002).
	Chat *chat.API
	// UserReadOnlyMCP returns the owner's read-only MCP servers for a service-agent run.
	UserReadOnlyMCP func(ctx context.Context, uid uuid.UUID, runID string, ttl time.Duration) ([]services.CallerMCP, error)
	cache           toolCache
	// OnJobHook is called after a job run for tests/observability.
	OnJobHook func(ctx context.Context, pluginID, kind string, ok bool)
}

// Plugin is a plugin as the administration shows it.
type Plugin struct {
	ID            string          `json:"id"`
	Name          string          `json:"name"`
	Version       string          `json:"version"`
	APIVersion    string          `json:"apiVersion"`
	UIKit         string          `json:"uiKit"`
	Status        string          `json:"status"`
	Error         *string         `json:"error"`
	Enabled       bool            `json:"enabled"`
	AdminPath     *string         `json:"adminPath"`
	AdminLabelKey string          `json:"adminLabelKey,omitempty"`
	UIEntry       string          `json:"uiEntry"`
	Revision      string          `json:"revision,omitempty"`
	Manifest      Manifest        `json:"-"`
	RawManifest   json.RawMessage `json:"-"`
	Endpoint      string          `json:"-"`
	SecretHash    string          `json:"-"`
}

// PublicPlugin is a plugin visible to a user.
type PublicPlugin struct {
	ID       string     `json:"id"`
	Name     string     `json:"name"`
	Version  string     `json:"version"`
	Revision string     `json:"revision,omitempty"`
	UI       UIManifest `json:"ui"`
}

// MenuItem is an item of the top bar (FTR.NAB.PLG-0001 R3).
type MenuItem struct {
	Key      string `json:"key"`
	Href     string `json:"href"`
	LabelKey string `json:"labelKey,omitempty"`
	Label    string `json:"label,omitempty"`
	Kind     string `json:"kind"`
	PluginID string `json:"pluginId,omitempty"`
}

func (s *Service) client() *http.Client {
	if s.HTTPClient != nil {
		return s.HTTPClient
	}
	return &http.Client{Timeout: timeoutOf(s.Timeout)}
}

func (s *Service) maxBody() int64 {
	if s.MaxBody > 0 {
		return s.MaxBody
	}
	return 1 << 20
}

// Sync reconciles the configured installs with the registry and refreshes manifests.
func (s *Service) Sync(ctx context.Context) error {
	if !s.Enabled {
		return nil
	}
	for _, in := range s.Installs {
		m, err := FetchManifest(ctx, s.client(), in.URL, in.ID, s.maxBody())
		status := "disabled"
		var errText *string
		var raw []byte
		if err != nil {
			status = "error"
			msg := err.Error()
			errText = &msg
			if m.ID == "" {
				m = Manifest{ID: in.ID, Name: in.Name}
			}
		} else {
			raw, _ = json.Marshal(m)
		}
		if raw == nil {
			existing := ""
			_ = s.Pool.QueryRow(ctx, `SELECT manifest::text FROM plugins WHERE id = $1`, in.ID).Scan(&existing)
			if existing != "" {
				raw = []byte(existing)
				_ = json.Unmarshal(raw, &m)
			} else {
				raw = []byte("{}")
			}
		}
		if err != nil {
			_, e := s.Pool.Exec(ctx, `INSERT INTO plugins (id, name, version, api_version, ui_kit, endpoint, manifest, secret_hash, enabled, status, error)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,false,$9,$10)
				ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name, endpoint=EXCLUDED.endpoint, secret_hash=EXCLUDED.secret_hash,
					status=CASE WHEN plugins.enabled THEN 'error' ELSE 'error' END, error=EXCLUDED.error, updated_at=now()`,
				in.ID, coalesce(in.Name, m.Name), m.Version, coalesce(m.APIVersion, "1"), m.UI.UIKit, in.URL, string(raw), hashSecret(in.Secret), status, errText)
			if e != nil {
				return e
			}
			slog.WarnContext(ctx, "plugin manifest unavailable", "plugin", in.ID, "err", err)
			continue
		}
		if err := m.Validate(in.ID); err != nil {
			continue
		}
		if err := s.upsert(ctx, in, m, string(raw)); err != nil {
			return err
		}
	}
	return nil
}

func coalesce(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (s *Service) upsert(ctx context.Context, in Install, m Manifest, raw string) error {
	var enabled bool
	err := s.Pool.QueryRow(ctx, `SELECT enabled FROM plugins WHERE id = $1`, in.ID).Scan(&enabled)
	if err != nil && !postgres.IsNoRows(err) {
		return err
	}
	status := "disabled"
	if enabled {
		status = "running"
	}
	_, err = s.Pool.Exec(ctx, `INSERT INTO plugins (id, name, version, api_version, ui_kit, endpoint, manifest, secret_hash, enabled, status, error)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,NULL)
		ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name, version=EXCLUDED.version, api_version=EXCLUDED.api_version,
			ui_kit=EXCLUDED.ui_kit, endpoint=EXCLUDED.endpoint, manifest=EXCLUDED.manifest, secret_hash=EXCLUDED.secret_hash,
			status=CASE WHEN plugins.enabled THEN 'running' ELSE 'disabled' END, error=NULL, updated_at=now()`,
		in.ID, coalesce(m.Name, in.Name), m.Version, m.APIVersion, m.UI.UIKit, in.URL, raw, hashSecret(in.Secret), enabled, status)
	return err
}

const pluginCols = `id, name, version, api_version, ui_kit, endpoint, manifest, secret_hash, enabled, status, error`

func scanPlugin(row pgx.Row) (*Plugin, error) {
	var p Plugin
	var raw []byte
	if err := row.Scan(&p.ID, &p.Name, &p.Version, &p.APIVersion, &p.UIKit, &p.Endpoint, &raw, &p.SecretHash, &p.Enabled, &p.Status, &p.Error); err != nil {
		return nil, err
	}
	p.RawManifest = raw
	p.Revision = manifestRevision(raw)
	_ = json.Unmarshal(raw, &p.Manifest)
	if p.APIVersion == "" {
		p.APIVersion = "1"
	}
	if p.Status == "" {
		p.Status = "disabled"
		if p.Enabled {
			p.Status = "running"
		}
	}
	p.UIEntry = p.Manifest.UI.Entry
	if len(p.Manifest.UI.AdminSections) > 0 {
		path := "/admin/plugins/" + p.ID
		p.AdminPath = &path
		p.AdminLabelKey = p.Manifest.UI.AdminSections[0].LabelKey
	}
	return &p, nil
}

func manifestRevision(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:6])
}

// Refresh re-reads the manifest of an already running plugin and updates its
// registry entry without restarting the core. It does not deploy a new image.
func (s *Service) Refresh(ctx context.Context, id string) (*Plugin, error) {
	var install *Install
	for i := range s.Installs {
		if s.Installs[i].ID == id {
			install = &s.Installs[i]
			break
		}
	}
	if install == nil {
		return nil, apperr.NotFound("plugin_not_found", "plugin not found").With("plugin", id)
	}
	previousVersion := ""
	if prev, err := s.Get(ctx, id); err == nil && prev != nil {
		previousVersion = prev.Version
	}
	m, err := FetchManifest(ctx, s.client(), install.URL, id, s.maxBody())
	if err != nil {
		return nil, apperr.Unavailable("plugin_manifest_unavailable", "could not read plugin manifest: "+err.Error()).With("plugin", id)
	}
	if err := m.Validate(id); err != nil {
		return nil, apperr.Unprocessable("invalid_plugin_manifest", err.Error()).With("plugin", id)
	}
	raw, _ := json.Marshal(m)
	if err := s.upsert(ctx, *install, m, string(raw)); err != nil {
		return nil, err
	}
	s.cache.mu.Lock()
	delete(s.cache.expires, id)
	delete(s.cache.tools, id)
	s.cache.mu.Unlock()
	p, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if s.Events != nil {
		s.Events.Publish(ctx, events.Event{Type: "plugins.changed", Data: map[string]any{
			"plugin": id, "version": p.Version, "revision": p.Revision, "previousVersion": previousVersion,
		}})
	}
	return p, nil
}

// List lists installed plugins.
func (s *Service) List(ctx context.Context) ([]Plugin, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+pluginCols+` FROM plugins ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Plugin{}
	for rows.Next() {
		p, err := scanPlugin(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *p)
	}
	return out, rows.Err()
}

// Get loads one plugin.
func (s *Service) Get(ctx context.Context, id string) (*Plugin, error) {
	p, err := scanPlugin(s.Pool.QueryRow(ctx, `SELECT `+pluginCols+` FROM plugins WHERE id = $1`, id))
	if postgres.IsNoRows(err) {
		return nil, apperr.NotFound("plugin_not_found", "plugin not found").With("plugin", id)
	}
	return p, err
}

// SetEnabled enables or disables a plugin without touching its data (R1, R8).
func (s *Service) SetEnabled(ctx context.Context, id string, enabled bool) (*Plugin, error) {
	p, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if enabled && p.Status == "incompatible" {
		return nil, apperr.Conflict("plugin_incompatible", "the plugin is incompatible with this version of Nabu")
	}
	if enabled && p.Status == "error" && len(p.Manifest.UI.Sections) == 0 {
		return nil, apperr.Conflict("plugin_unavailable", "the plugin manifest is not loaded")
	}
	if enabled {
		if err := s.checkToolConflicts(ctx, p); err != nil {
			return nil, err
		}
	}
	status := "disabled"
	if enabled {
		status = "running"
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE plugins SET enabled=$2, status=$3, updated_at=now() WHERE id=$1`, id, enabled, status); err != nil {
		return nil, err
	}
	if enabled {
		_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='active', pause_kind=NULL, next_run_at=COALESCE(next_run_at, now())
			WHERE plugin_id=$1 AND state='paused' AND pause_kind='plugin'`, id)
	} else {
		_, _ = s.Pool.Exec(ctx, `UPDATE plugin_jobs SET state='paused', pause_kind='plugin' WHERE plugin_id=$1 AND state='active'`, id)
	}
	if s.Events != nil {
		s.Events.Publish(ctx, events.Event{Type: "plugins.changed", Data: map[string]any{"plugin": id, "enabled": enabled}})
	}
	return s.Get(ctx, id)
}

// checkToolConflicts refuses enabling a plugin whose MCP tool names collide
// with the tools of another enabled plugin (FTR.NAB.PLG-0001 R5).
func (s *Service) checkToolConflicts(ctx context.Context, p *Plugin) error {
	if p.Manifest.MCP.URL == "" {
		return nil
	}
	own, err := s.pluginTools(ctx, p, uuid.Nil, "internal")
	if err != nil {
		slog.WarnContext(ctx, "plugin tools check", "plugin", p.ID, "err", err)
		return nil
	}
	if len(own) == 0 {
		return nil
	}
	names := map[string]bool{}
	for _, t := range own {
		names[t.Name] = true
	}
	others, err := s.List(ctx)
	if err != nil {
		return err
	}
	for i := range others {
		o := &others[i]
		if o.ID == p.ID || !o.Enabled || o.Manifest.MCP.URL == "" {
			continue
		}
		tools, err := s.pluginTools(ctx, o, uuid.Nil, "internal")
		if err != nil {
			continue
		}
		for _, t := range tools {
			if names[t.Name] {
				return apperr.Conflict("plugin_tool_conflict", "two plugins declare the same tool name").With("tool", t.Name).With("plugin", o.ID)
			}
		}
	}
	return nil
}

// Available returns the enabled plugins granted to the user.
func (s *Service) Available(ctx context.Context, uid uuid.UUID) ([]PublicPlugin, error) {
	var granted map[string]bool
	var err error
	if s.Access != nil {
		if granted, err = s.Access.Plugins(ctx, uid); err != nil {
			return nil, err
		}
	}
	plugins, err := s.List(ctx)
	if err != nil {
		return nil, err
	}
	out := []PublicPlugin{}
	for _, p := range plugins {
		if !p.Enabled || p.Status == "incompatible" {
			continue
		}
		if s.Access != nil && !granted[p.ID] {
			continue
		}
		if len(p.Manifest.UI.Sections) == 0 && len(p.Manifest.UI.ChatNav) == 0 && len(p.Manifest.UI.ChatContext) == 0 && !p.Manifest.UI.ChatPage && !p.Manifest.UI.ProjectTopics {
			continue
		}
		out = append(out, PublicPlugin{ID: p.ID, Name: p.Name, Version: p.Version, Revision: p.Revision, UI: p.Manifest.UI})
	}
	return out, nil
}

// AllSpaceSections returns every installed plugin's declared Space sections;
// disabled plugins keep their roots excluded from TTL cleanup.
func (s *Service) AllSpaceSections(ctx context.Context) []SpaceSection {
	plugins, err := s.List(ctx)
	if err != nil {
		return nil
	}
	var out []SpaceSection
	for _, p := range plugins {
		out = append(out, p.Manifest.UI.SpaceSections...)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Order != out[j].Order {
			return out[i].Order < out[j].Order
		}
		return out[i].Key < out[j].Key
	})
	return out
}

// SpaceSectionsForUser returns Space sections of enabled plugins granted to the user.
func (s *Service) SpaceSectionsForUser(ctx context.Context, uid uuid.UUID) []SpaceSection {
	available, err := s.Available(ctx, uid)
	if err != nil {
		return nil
	}
	var out []SpaceSection
	for _, p := range available {
		out = append(out, p.UI.SpaceSections...)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Order != out[j].Order {
			return out[i].Order < out[j].Order
		}
		return out[i].Key < out[j].Key
	})
	return out
}

// SpaceEntryLabels resolves display labels of top-level entries of a plugin
// Space section through the endpoint declared in the manifest. It returns an
// empty map when the plugin is unavailable or the endpoint fails.
func (s *Service) SpaceEntryLabels(ctx context.Context, uid uuid.UUID, section string, entries []string) map[string]string {
	out := map[string]string{}
	if len(entries) == 0 {
		return out
	}
	available, err := s.Available(ctx, uid)
	if err != nil {
		return out
	}
	for _, pub := range available {
		var endpoint string
		for _, sec := range pub.UI.SpaceSections {
			if sec.Key == section && sec.EntryLabels != "" {
				endpoint = sec.EntryLabels
				break
			}
		}
		if endpoint == "" {
			continue
		}
		p, err := s.Get(ctx, pub.ID)
		if err != nil || !p.Enabled || p.Status == "incompatible" {
			continue
		}
		var labels map[string]string
		if _, err := s.callJSONAs(ctx, p, uid, http.MethodPost, endpoint, map[string]any{"ids": entries}, &labels, 5*time.Second); err != nil {
			continue
		}
		for k, v := range labels {
			if v != "" {
				out[k] = v
			}
		}
	}
	return out
}

// AgentPrompts returns the system prompts of the enabled plugins granted to
// the user (FTR.NAB.PLG-0001): they are added to the instructions of the
// personal agent while the plugin is active.
func (s *Service) AgentPrompts(ctx context.Context, uid uuid.UUID) []string {
	var granted map[string]bool
	if s.Access != nil {
		ps, err := s.Access.Plugins(ctx, uid)
		if err != nil {
			return nil
		}
		granted = ps
	}
	list, err := s.List(ctx)
	if err != nil {
		return nil
	}
	out := []string{}
	for _, p := range list {
		if !p.Enabled || p.Status == "incompatible" {
			continue
		}
		if granted != nil && !granted[p.ID] {
			continue
		}
		if prompt := strings.TrimSpace(p.Manifest.AgentPrompt); prompt != "" {
			out = append(out, prompt)
		}
	}
	return out
}

// AdminSections returns the admin sections of enabled plugins in plugin order.
func (s *Service) AdminSections(ctx context.Context) ([]Plugin, error) {
	list, err := s.List(ctx)
	if err != nil {
		return nil, err
	}
	out := []Plugin{}
	for _, p := range list {
		if p.Enabled && len(p.Manifest.UI.AdminSections) > 0 {
			out = append(out, p)
		}
	}
	return out, nil
}

// Menu returns the ordered top bar for the user (R3): built-in sections and
// plugin sections, filtered by access; hidden items keep their saved place.
func (s *Service) Menu(ctx context.Context, uid uuid.UUID) ([]MenuItem, error) {
	available, err := s.Available(ctx, uid)
	if err != nil {
		return nil, err
	}
	byID := map[string]PublicPlugin{}
	for _, p := range available {
		byID[p.ID] = p
	}
	items := map[string]MenuItem{
		"chat":  {Key: "chat", Href: "/", LabelKey: "nav.chat", Kind: "core"},
		"space": {Key: "space", Href: "/space", LabelKey: "nav.space", Kind: "core"},
		"tasks": {Key: "tasks", Href: "/tasks", LabelKey: "nav.tasks", Kind: "core"},
	}
	// The memory plugin previously occupied the second position; new plugin
	// sections are appended in manifest order unless the administrator orders them.
	pluginKeys := []string{}
	for _, p := range available {
		for _, sec := range p.UI.Sections {
			key := "plugin:" + p.ID + ":" + sec.Key
			href := sec.Path
			if href == "" {
				href = "/plugins/" + p.ID
			}
			items[key] = MenuItem{Key: key, Href: href, LabelKey: sec.LabelKey, Label: p.Name, Kind: "plugin", PluginID: p.ID}
			pluginKeys = append(pluginKeys, key)
		}
	}
	sort.Strings(pluginKeys) // stable order within one plugin is preserved by manifest below
	// Rebuild plugin keys preserving manifest section order.
	pluginKeys = pluginKeys[:0]
	for _, p := range available {
		for _, sec := range p.UI.Sections {
			pluginKeys = append(pluginKeys, "plugin:"+p.ID+":"+sec.Key)
		}
	}
	var saved []string
	_ = s.Pool.QueryRow(ctx, `SELECT order_keys FROM plugin_menu_order WHERE id = 1`).Scan(&saved)
	ordered := []string{}
	seen := map[string]bool{}
	for _, k := range saved {
		if _, ok := items[k]; ok && !seen[k] {
			ordered = append(ordered, k)
			seen[k] = true
		}
	}
	coreOrder := []string{"chat"}
	if _, ok := items["plugin:memory:memory"]; ok {
		coreOrder = append(coreOrder, "plugin:memory:memory")
	}
	coreOrder = append(coreOrder, "space", "tasks")
	for _, k := range coreOrder {
		if _, ok := items[k]; ok && !seen[k] {
			ordered = append(ordered, k)
			seen[k] = true
		}
	}
	for _, k := range pluginKeys {
		if !seen[k] {
			ordered = append(ordered, k)
			seen[k] = true
		}
	}
	out := make([]MenuItem, 0, len(ordered))
	for _, k := range ordered {
		if it, ok := items[k]; ok {
			out = append(out, it)
		}
	}
	return out, nil
}

// MenuSettings returns the order for administration: all built-in and enabled plugin sections.
func (s *Service) MenuSettings(ctx context.Context) ([]MenuItem, error) {
	plugins, err := s.List(ctx)
	if err != nil {
		return nil, err
	}
	items := []MenuItem{
		{Key: "chat", Href: "/", LabelKey: "nav.chat", Kind: "core"},
		{Key: "space", Href: "/space", LabelKey: "nav.space", Kind: "core"},
		{Key: "tasks", Href: "/tasks", LabelKey: "nav.tasks", Kind: "core"},
	}
	for _, p := range plugins {
		if !p.Enabled {
			continue
		}
		for _, sec := range p.Manifest.UI.Sections {
			href := sec.Path
			if href == "" {
				href = "/plugins/" + p.ID
			}
			items = append(items, MenuItem{Key: "plugin:" + p.ID + ":" + sec.Key, Href: href, LabelKey: sec.LabelKey, Label: p.Name, Kind: "plugin", PluginID: p.ID})
		}
	}
	var saved []string
	_ = s.Pool.QueryRow(ctx, `SELECT order_keys FROM plugin_menu_order WHERE id = 1`).Scan(&saved)
	byKey := map[string]MenuItem{}
	for _, it := range items {
		byKey[it.Key] = it
	}
	out := []MenuItem{}
	seen := map[string]bool{}
	for _, k := range saved {
		if it, ok := byKey[k]; ok && !seen[k] {
			out = append(out, it)
			seen[k] = true
		}
	}
	defaultKeys := []string{"chat"}
	if _, ok := byKey["plugin:memory:memory"]; ok {
		defaultKeys = append(defaultKeys, "plugin:memory:memory")
	}
	defaultKeys = append(defaultKeys, "space", "tasks")
	for _, k := range defaultKeys {
		if it, ok := byKey[k]; ok && !seen[k] {
			out = append(out, it)
			seen[k] = true
		}
	}
	for _, it := range items {
		if !seen[it.Key] {
			out = append(out, it)
			seen[it.Key] = true
		}
	}
	return out, nil
}

// SetMenuOrder saves the order of the top bar keys.
func (s *Service) SetMenuOrder(ctx context.Context, order []string) error {
	known := map[string]bool{}
	items, err := s.MenuSettings(ctx)
	if err != nil {
		return err
	}
	for _, it := range items {
		known[it.Key] = true
	}
	seen := map[string]bool{}
	for _, k := range order {
		if !known[k] || seen[k] {
			return apperr.Unprocessable("invalid_menu_order", "unknown or duplicate menu key").With("key", k)
		}
		seen[k] = true
	}
	if len(seen) != len(known) {
		return apperr.Unprocessable("invalid_menu_order", "the order must list every menu item")
	}
	raw, _ := json.Marshal(order)
	_, err = s.Pool.Exec(ctx, `INSERT INTO plugin_menu_order (id, order_keys, updated_at) VALUES (1, $1, now())
		ON CONFLICT (id) DO UPDATE SET order_keys = EXCLUDED.order_keys, updated_at = now()`, raw)
	return err
}

// Routes mounts the administration routes of plugins under /admin/api/v1.
func (s *Service) AdminRoutes(r chi.Router) {
	h := httpx.Handler
	r.Get("/plugins", h(func(w http.ResponseWriter, r *http.Request) error {
		list, err := s.List(r.Context())
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, map[string]any{"items": list})
		return nil
	}))
	r.Post("/plugins/{id}/refresh", h(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		actor, _ := httpx.MustPrincipal(r)
		p, err := s.Refresh(r.Context(), id)
		if err != nil {
			if actor != nil {
				s.auditEvent(r.Context(), id, &actor.UserID, true, "plugin.refresh", nil, nil, errorStatus(err), err.Error())
			}
			return err
		}
		if actor != nil {
			s.auditEvent(r.Context(), id, &actor.UserID, true, "plugin.refresh", nil, map[string]any{"version": p.Version, "revision": p.Revision}, 200, "")
		}
		httpx.JSON(w, 200, p)
		return nil
	}))
	r.Patch("/plugins/{id}", h(func(w http.ResponseWriter, r *http.Request) error {
		id := chi.URLParam(r, "id")
		var in struct {
			Enabled bool `json:"enabled"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		actor, _ := httpx.MustPrincipal(r)
		p, err := s.SetEnabled(r.Context(), id, in.Enabled)
		if err != nil {
			if actor != nil {
				s.auditEvent(r.Context(), id, &actor.UserID, true, "plugin.set_enabled", nil, map[string]any{"enabled": in.Enabled}, 400, err.Error())
			}
			return err
		}
		if actor != nil {
			tool := "plugin.disable"
			if in.Enabled {
				tool = "plugin.enable"
			}
			s.auditEvent(r.Context(), id, &actor.UserID, true, tool, nil, map[string]any{"enabled": in.Enabled}, 200, "")
		}
		httpx.JSON(w, 200, p)
		return nil
	}))
	r.Get("/settings/menu", h(func(w http.ResponseWriter, r *http.Request) error {
		items, err := s.MenuSettings(r.Context())
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, map[string]any{"items": items})
		return nil
	}))
	r.Put("/settings/menu", h(func(w http.ResponseWriter, r *http.Request) error {
		var in struct {
			Order []string `json:"order"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if err := s.SetMenuOrder(r.Context(), in.Order); err != nil {
			return err
		}
		httpx.JSON(w, 200, map[string]any{"order": in.Order})
		return nil
	}))
}

// Tool/Access helpers are in tools.go and gateway.go.
var _ = errors.New
