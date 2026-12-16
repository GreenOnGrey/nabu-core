// Package catalog is the catalog of skills and MCP servers (FTR.NAB.CMN-0001
// R11–R14, arch §8, tech §3.5, §4): administrators publish items, users
// connect them to their agent. An MCP item has an access mode: personal (the
// user's OAuth or personal token, the agent acts with the user's rights) or
// platform (a service credential of the administrator, read-only by default).
//
// Personal and platform credentials never reach the agent: sessions talk to
// catalog servers through the MCP proxy of Nabu (proxy.go), which adds the
// credentials and, for read-only items, hides and refuses tools that change
// data (CAT-04).
package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
	"github.com/GreenOnGrey/nabu-core/internal/platform/storage"
)

// Source is where an item comes from.
type Source struct {
	Kind string `json:"kind"` // url (mcp) | upload | git (skill)
	URL  string `json:"url,omitempty"`
	Repo string `json:"repo,omitempty"` // https URL or owner/name on GitHub
	Path string `json:"path,omitempty"`
	Ref  string `json:"ref,omitempty"`
}

// PersonalAuth is how a user grants personal access.
type PersonalAuth struct {
	Kind         string   `json:"kind"` // oauth | token | delegation
	AuthorizeURL string   `json:"authorizeUrl,omitempty"`
	TokenURL     string   `json:"tokenUrl,omitempty"`
	ClientID     string   `json:"clientId,omitempty"`
	ClientSecret string   `json:"clientSecret,omitempty"` // input only; stored encrypted
	Scopes       []string `json:"scopes,omitempty"`
	// Header and Prefix place a personal token: Authorization: Bearer <token> by default.
	Header string `json:"header,omitempty"`
	Prefix string `json:"prefix,omitempty"`
	// Audience of the Nabu JWT for delegation to a product (FTR.HMR.CMN-0006 tech §3.6).
	Audience  string `json:"audience,omitempty"`
	HasSecret bool   `json:"hasSecret,omitempty"`
}

// Item is a catalog item as administrators see it (secrets as last4 only).
type Item struct {
	ID            uuid.UUID         `json:"id"`
	Type          string            `json:"type"` // mcp | skill
	Name          string            `json:"name"`
	Title         string            `json:"title"`
	Description   string            `json:"description"`
	Source        Source            `json:"source"`
	Mode          *string           `json:"mode"`
	PersonalAuth  *PersonalAuth     `json:"personalAuth"`
	PlatformAuth  map[string]string `json:"platformAuth"` // header → last4
	ReadOnly      bool              `json:"readOnly"`
	Exposure      string            `json:"exposure"`
	Published     bool              `json:"published"`
	InDevelopment bool              `json:"inDevelopment"`
	Status        *string           `json:"status"`
	StatusReason  *string           `json:"statusReason"`
	Tools         []agent.MCPTool   `json:"tools"`
	// AllowedTools are the tools the agent sees (FTR.NAB.CMN-0006 R13); nil —
	// the old rule of ReadOnly. With a list ReadOnly is computed: every
	// allowed tool only reads.
	AllowedTools []string  `json:"allowedTools"`
	FileArgs     []FileArg `json:"fileArgs"`
	FileMaxBytes int64     `json:"fileMaxBytes"`
	// FTR.NAB.CHAT-0003: arguments that are paths of result files, their
	// limit and the tools that write only to the space (R10, R25).
	ResultArgs     []FileArg `json:"resultArgs"`
	ResultMaxBytes int64     `json:"resultMaxBytes"`
	SpaceOnlyTools []string  `json:"spaceOnlyTools"`
	// NewTools appeared at a check after the list was saved and are not
	// allowed yet (FTR.NAB.CMN-0006 design §3).
	NewTools []string `json:"newTools"`
	// CheckedAt is the time of the last successful check.
	CheckedAt *time.Time `json:"checkedAt"`
	// LastOkAt is the name of checkedAt in the usage report (FTR.NAB.CHAT-0005 R15).
	LastOkAt *time.Time `json:"lastOkAt"`
	// FTR.NAB.CHAT-0005 R13, R15: the current state of publication and the
	// times of the last check (any outcome) and of the last successful one.
	PublishedAt        *time.Time `json:"publishedAt"`
	UnpublishedAt      *time.Time `json:"unpublishedAt"`
	PublishedEstimated bool       `json:"publishedEstimated"`
	LastCheckAt        *time.Time `json:"lastCheckAt"`
	Skills             []string   `json:"skills"`
	SyncedAt           *time.Time `json:"syncedAt"`
	CreatedAt          time.Time  `json:"createdAt"`
	snapshot           *string
}

// Access answers which items a user may use (FTR.NAB.CMN-0007).
type Access interface {
	Items(ctx context.Context, uid uuid.UUID) (map[uuid.UUID]bool, error)
	ItemGranted(ctx context.Context, uid, item uuid.UUID) bool
}

// granted returns the items of the user's access; nil — every item (no
// access control). uuid.Nil is the access of "All users" alone.
func (s *Service) granted(ctx context.Context, uid uuid.UUID) (map[uuid.UUID]bool, error) {
	if s.Access == nil {
		return nil, nil
	}
	return s.Access.Items(ctx, uid)
}

// Service is the catalog.
type Service struct {
	Pool   *pgxpool.Pool
	Box    *crypto.Box
	S3     storage.Storage
	Signer *jwt.Signer
	Events events.Publisher
	// InternalURL is the internal API that sessions reach the proxy at.
	InternalURL string
	// PublicAPIURL: the OAuth callback of personal connections.
	PublicAPIURL, WebURL string
	// CheckMCP lists the tools of a server through the operator.
	CheckMCP func(ctx context.Context, req agent.MCPCheckRequest) (*agent.MCPCheckResponse, error)
	// GitToken reads private skill repositories (optional).
	GitToken string

	userEmail UserEmail
	// ChannelOf is the channel of the latest user message of a conversation:
	// the channel of the turn named to products (FTR.NAB.CHAT-0002 R6).
	ChannelOf func(ctx context.Context, conv uuid.UUID) string
	// Files copies a file of the user's space for a file argument
	// (FTR.NAB.CMN-0006 R14); nil — file arguments are refused.
	Files FileSnapshot
	// Results moves result files of tools to the space (FTR.NAB.CHAT-0003 R10).
	Results ResultStore
	// MemoryRun checks a call of a run of the collector of communications
	// (FTR.NAB.CMN-0003 tech §6.4): it returns the tools the run may see, or
	// the reason the call is refused.
	MemoryRun func(ctx context.Context, uid, run, item uuid.UUID, method, tool string, args json.RawMessage) (tools []string, refusal string)
	// Access is the access of users by groups (FTR.NAB.CMN-0007 R10, R11);
	// nil — every published item is open to every user.
	Access Access
}

var nameRe = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

const itemCols = `id, type, name, COALESCE(title,''), COALESCE(description,''), source, mode, personal_auth, personal_auth_secret_enc IS NOT NULL,
	platform_auth_enc, read_only, exposure, published, in_development, status, status_reason, tools, skills, skills_snapshot, synced_at, created_at,
	allowed_tools, file_args, file_max_bytes, new_tools, checked_at, result_args, result_max_bytes, space_only_tools,
	published_at, unpublished_at, last_check_at,
	coalesce((SELECT p.estimated FROM catalog_item_publications p WHERE p.item_id = catalog_items.id AND p.unpublished_at IS NULL), false)`

func (s *Service) scan(row pgx.Row) (*Item, error) {
	var it Item
	var src, pa, tools, skills, allowed, fileArgs, newTools, resultArgs, spaceOnly []byte
	var hasSecret bool
	var platEnc []byte
	if err := row.Scan(&it.ID, &it.Type, &it.Name, &it.Title, &it.Description, &src, &it.Mode, &pa, &hasSecret, &platEnc, &it.ReadOnly,
		&it.Exposure, &it.Published, &it.InDevelopment, &it.Status, &it.StatusReason, &tools, &skills, &it.snapshot, &it.SyncedAt, &it.CreatedAt,
		&allowed, &fileArgs, &it.FileMaxBytes, &newTools, &it.CheckedAt, &resultArgs, &it.ResultMaxBytes, &spaceOnly,
		&it.PublishedAt, &it.UnpublishedAt, &it.LastCheckAt, &it.PublishedEstimated); err != nil {
		return nil, err
	}
	if len(allowed) > 0 {
		_ = json.Unmarshal(allowed, &it.AllowedTools)
	}
	if len(fileArgs) > 0 {
		_ = json.Unmarshal(fileArgs, &it.FileArgs)
	}
	if it.FileArgs == nil {
		it.FileArgs = []FileArg{}
	}
	_ = json.Unmarshal(resultArgs, &it.ResultArgs)
	if it.ResultArgs == nil {
		it.ResultArgs = []FileArg{}
	}
	_ = json.Unmarshal(spaceOnly, &it.SpaceOnlyTools)
	if it.SpaceOnlyTools == nil {
		it.SpaceOnlyTools = []string{}
	}
	_ = json.Unmarshal(newTools, &it.NewTools)
	if it.NewTools == nil {
		it.NewTools = []string{}
	}
	_ = json.Unmarshal(src, &it.Source)
	it.LastOkAt = it.CheckedAt
	if len(pa) > 0 {
		it.PersonalAuth = &PersonalAuth{}
		_ = json.Unmarshal(pa, it.PersonalAuth)
		it.PersonalAuth.HasSecret = hasSecret
		it.PersonalAuth.ClientSecret = ""
	}
	if len(tools) > 0 {
		_ = json.Unmarshal(tools, &it.Tools)
	}
	if len(skills) > 0 {
		_ = json.Unmarshal(skills, &it.Skills)
	}
	if it.Tools == nil {
		it.Tools = []agent.MCPTool{}
	}
	if it.Skills == nil {
		it.Skills = []string{}
	}
	it.PlatformAuth = map[string]string{}
	if len(platEnc) > 0 {
		if h, err := s.platformHeaders(platEnc); err == nil {
			for k, v := range h {
				it.PlatformAuth[k] = "…" + last4(v)
			}
		}
	}
	return &it, nil
}

func last4(s string) string {
	if len(s) <= 4 {
		return s
	}
	return s[len(s)-4:]
}

func (s *Service) platformHeaders(enc []byte) (map[string]string, error) {
	if len(enc) == 0 {
		return map[string]string{}, nil
	}
	pt, err := s.Box.Open(enc)
	if err != nil {
		return nil, err
	}
	h := map[string]string{}
	return h, json.Unmarshal([]byte(pt), &h)
}

// List lists all items (administration).
func (s *Service) List(ctx context.Context) ([]Item, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+itemCols+` FROM catalog_items ORDER BY type, name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Item{}
	for rows.Next() {
		it, err := s.scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *it)
	}
	return out, rows.Err()
}

// Get loads an item.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (*Item, error) {
	it, err := s.scan(s.Pool.QueryRow(ctx, `SELECT `+itemCols+` FROM catalog_items WHERE id = $1`, id))
	if postgres.IsNoRows(err) {
		return nil, apperr.NotFound("not_found", "catalog item not found")
	}
	return it, err
}

// ItemIDByName resolves the name of an MCP server of a turn to the item of
// the catalog; nil — the name is not in the catalog (FTR.NAB.CHAT-0005 R3).
func (s *Service) ItemIDByName(ctx context.Context, name string) (*uuid.UUID, error) {
	var id uuid.UUID
	err := s.Pool.QueryRow(ctx, `SELECT id FROM catalog_items WHERE name = $1`, name).Scan(&id)
	if postgres.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &id, nil
}

// ByName loads an item by name or nil.
func (s *Service) ByName(ctx context.Context, name string) (*Item, error) {
	it, err := s.scan(s.Pool.QueryRow(ctx, `SELECT `+itemCols+` FROM catalog_items WHERE name = $1`, name))
	if postgres.IsNoRows(err) {
		return nil, nil
	}
	return it, err
}

// Input is POST /catalog and PATCH /catalog/{id} (absent fields keep values).
type Input struct {
	Type         string             `json:"type"`
	Name         string             `json:"name"`
	Title        *string            `json:"title"`
	Description  *string            `json:"description"`
	Source       *Source            `json:"source"`
	Mode         *string            `json:"mode"`
	PersonalAuth *PersonalAuth      `json:"personalAuth"`
	PlatformAuth *map[string]string `json:"platformAuth"` // header → value; "" keeps the stored value
	ReadOnly     *bool              `json:"readOnly"`
	AllowedTools *[]string          `json:"allowedTools"`
	FileArgs     *[]FileArg         `json:"fileArgs"`
	FileMaxBytes *int64             `json:"fileMaxBytes"`
	// FTR.NAB.CHAT-0003 tech §4.2
	ResultArgs     *[]FileArg `json:"resultArgs"`
	ResultMaxBytes *int64     `json:"resultMaxBytes"`
	SpaceOnlyTools *[]string  `json:"spaceOnlyTools"`
	Exposure       *string    `json:"exposure"`
	Published      *bool      `json:"published"`
	InDevelopment  *bool      `json:"inDevelopment"`
}

func validURL(u string) bool {
	p, err := url.Parse(u)
	return err == nil && (p.Scheme == "https" || p.Scheme == "http") && p.Host != ""
}

func (s *Service) validate(it *Item) error {
	switch it.Type {
	case "mcp":
		if it.Source.Kind != "url" || !validURL(it.Source.URL) {
			return apperr.Unprocessable("invalid_source", "an MCP server needs an http(s) URL").With("field", "source")
		}
		if it.Mode == nil || (*it.Mode != "personal" && *it.Mode != "platform") {
			return apperr.Unprocessable("invalid_mode", "the mode is personal or platform").With("field", "mode")
		}
		if *it.Mode == "personal" {
			pa := it.PersonalAuth
			if pa == nil {
				return apperr.Unprocessable("invalid_auth", "personal access needs personalAuth").With("field", "personalAuth")
			}
			switch pa.Kind {
			case "token", "delegation":
			case "oauth":
				if !validURL(pa.AuthorizeURL) || !validURL(pa.TokenURL) || pa.ClientID == "" {
					return apperr.Unprocessable("invalid_auth", "OAuth needs authorizeUrl, tokenUrl and clientId").With("field", "personalAuth")
				}
			default:
				return apperr.Unprocessable("invalid_auth", "personalAuth.kind is oauth, token or delegation").With("field", "personalAuth")
			}
		}
		if it.Exposure != "direct" && it.Exposure != "deferred" {
			return apperr.Unprocessable("invalid_exposure", "exposure is direct or deferred").With("field", "exposure")
		}
	case "skill":
		switch it.Source.Kind {
		case "upload":
		case "git":
			if it.Source.Repo == "" {
				return apperr.Unprocessable("invalid_source", "a git source needs repo").With("field", "source")
			}
		default:
			return apperr.Unprocessable("invalid_source", "a skill source is upload or git").With("field", "source")
		}
		it.Mode = nil
	default:
		return apperr.Unprocessable("invalid_type", "type is mcp or skill").With("field", "type")
	}
	if !nameRe.MatchString(it.Name) || len(it.Name) > 64 || it.Name == "nabu" {
		return apperr.Unprocessable("invalid_name", "the name is lower-case words with dashes").With("field", "name")
	}
	return nil
}

// Save creates (id nil) or updates an item.
func (s *Service) Save(ctx context.Context, id *uuid.UUID, in Input) (*Item, error) {
	var it *Item
	var platEnc []byte
	var paSecret []byte
	wasPublished := false
	oldMode := ""
	if id != nil {
		if cur, err := s.Get(ctx, *id); err == nil && cur != nil {
			wasPublished = cur.Published && !cur.InDevelopment
			if cur.Mode != nil {
				oldMode = *cur.Mode
			}
		}
	}
	if id == nil {
		it = &Item{Type: in.Type, Name: strings.TrimSpace(in.Name), ReadOnly: true, Exposure: "deferred", FileMaxBytes: DefaultFileMaxBytes,
			ResultMaxBytes: DefaultResultMaxBytes}
	} else {
		var err error
		if it, err = s.Get(ctx, *id); err != nil {
			return nil, err
		}
		_ = s.Pool.QueryRow(ctx, `SELECT platform_auth_enc, personal_auth_secret_enc FROM catalog_items WHERE id = $1`, *id).Scan(&platEnc, &paSecret)
		if in.Name != "" && in.Name != it.Name {
			return nil, apperr.Unprocessable("invalid_name", "the name cannot change").With("field", "name")
		}
	}
	if in.Title != nil {
		it.Title = strings.TrimSpace(*in.Title)
	}
	if in.Description != nil {
		it.Description = strings.TrimSpace(*in.Description)
	}
	if in.Source != nil {
		it.Source = *in.Source
	}
	if in.Mode != nil {
		m := *in.Mode
		it.Mode = &m
	}
	if in.PersonalAuth != nil {
		pa := *in.PersonalAuth
		if pa.ClientSecret != "" {
			enc, err := s.Box.Seal(pa.ClientSecret)
			if err != nil {
				return nil, err
			}
			paSecret = enc
		}
		pa.ClientSecret, pa.HasSecret = "", false
		it.PersonalAuth = &pa
	}
	if in.ReadOnly == nil && in.AllowedTools == nil && id == nil && it.PersonalAuth != nil && it.PersonalAuth.Kind == "delegation" {
		// A product reached by delegation applies the rights of the user itself
		// (R23): by default the agent may use its tools that change data.
		it.ReadOnly = false
	}
	if err := applyTools(it, in); err != nil {
		return nil, err
	}
	if in.Exposure != nil {
		it.Exposure = *in.Exposure
	}
	if in.Published != nil {
		it.Published = *in.Published
	}
	if in.InDevelopment != nil {
		it.InDevelopment = *in.InDevelopment
	}
	if in.PlatformAuth != nil {
		old, _ := s.platformHeaders(platEnc)
		next := map[string]string{}
		for k, v := range *in.PlatformAuth {
			k = strings.TrimSpace(k)
			if k == "" {
				continue
			}
			if v == "" {
				v = old[k]
			}
			next[k] = v
		}
		b, _ := json.Marshal(next)
		enc, err := s.Box.Seal(string(b))
		if err != nil {
			return nil, err
		}
		platEnc = enc
		if len(next) == 0 {
			platEnc = nil
		}
	}
	if it.Exposure == "" {
		it.Exposure = "deferred"
	}
	if err := s.validate(it); err != nil {
		return nil, err
	}
	src, _ := json.Marshal(it.Source)
	var pa []byte
	if it.PersonalAuth != nil && it.Mode != nil && *it.Mode == "personal" {
		pa, _ = json.Marshal(it.PersonalAuth)
	}
	var allowed []byte
	if it.AllowedTools != nil {
		allowed, _ = json.Marshal(it.AllowedTools)
	}
	fileArgs, _ := json.Marshal(it.FileArgs)
	resultArgs, _ := json.Marshal(nonNil(it.ResultArgs))
	spaceOnly, _ := json.Marshal(nonNilS(it.SpaceOnlyTools))
	if in.AllowedTools != nil {
		it.NewTools = []string{} // the administrator has seen the list
	}
	nt, _ := json.Marshal(it.NewTools)
	if it.NewTools == nil {
		nt = []byte("[]")
	}
	var err error
	if id == nil {
		var nid uuid.UUID
		err = s.Pool.QueryRow(ctx, `INSERT INTO catalog_items (type, name, title, description, source, mode, personal_auth, personal_auth_secret_enc,
			platform_auth_enc, read_only, exposure, published, in_development, allowed_tools, file_args, file_max_bytes,
			result_args, result_max_bytes, space_only_tools)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19) RETURNING id`,
			it.Type, it.Name, it.Title, it.Description, src, it.Mode, pa, paSecret, platEnc, it.ReadOnly, it.Exposure, it.Published, it.InDevelopment,
			allowed, fileArgs, it.FileMaxBytes, resultArgs, it.ResultMaxBytes, spaceOnly).Scan(&nid)
		if postgres.IsUniqueViolation(err) {
			return nil, apperr.Conflict("name_taken", "an item with this name exists").With("field", "name")
		}
		id = &nid
	} else {
		_, err = s.Pool.Exec(ctx, `UPDATE catalog_items SET title = $2, description = $3, source = $4, mode = $5, personal_auth = $6,
			personal_auth_secret_enc = $7, platform_auth_enc = $8, read_only = $9, exposure = $10, published = $11, in_development = $12,
			allowed_tools = $13, file_args = $14, file_max_bytes = $15, new_tools = $16,
			result_args = $17, result_max_bytes = $18, space_only_tools = $19, updated_at = now()
			WHERE id = $1`, *id, it.Title, it.Description, src, it.Mode, pa, paSecret, platEnc, it.ReadOnly, it.Exposure, it.Published, it.InDevelopment,
			allowed, fileArgs, it.FileMaxBytes, nt, resultArgs, it.ResultMaxBytes, spaceOnly)
	}
	if err != nil {
		return nil, err
	}
	// FTR.NAB.CHAT-0005 R16: the change of the mode in the catalog card counts
	// as a resolving action of «разобрано кандидатов» (admin_log catalog.update).
	if id != nil {
		newMode := ""
		if it.Mode != nil {
			newMode = *it.Mode
		}
		if newMode != oldMode {
			actorID, actorEmail := (*uuid.UUID)(nil), "system"
			if p := httpx.PrincipalFrom(ctx); p != nil {
				if p.UserID != uuid.Nil {
					uid := p.UserID
					actorID = &uid
				}
				if p.Email != "" {
					actorEmail = p.Email
				}
			}
			before, _ := json.Marshal(map[string]any{"mode": oldMode})
			after, _ := json.Marshal(map[string]any{"mode": newMode})
			_, _ = s.Pool.Exec(ctx, `INSERT INTO admin_log (actor_id, actor_email, action, target, before, after)
				VALUES ($1, $2, 'catalog.update', $3, $4, $5)`, actorID, actorEmail, "catalog_item:"+id.String(), before, after)
		}
	}
	// FTR.NAB.CHAT-0005 R13: the intervals of publication follow the flag of the item
	nowPublished := it.Published && !it.InDevelopment
	if !wasPublished && nowPublished {
		_, err = s.Pool.Exec(ctx, `UPDATE catalog_items SET published_at = now(), unpublished_at = NULL WHERE id = $1`, *id)
		if err == nil {
			_, err = s.Pool.Exec(ctx, `INSERT INTO catalog_item_publications (item_id, published_at) VALUES ($1, now())`, *id)
		}
	} else if wasPublished && !nowPublished {
		_, err = s.Pool.Exec(ctx, `UPDATE catalog_items SET unpublished_at = now() WHERE id = $1`, *id)
		if err == nil {
			_, err = s.Pool.Exec(ctx, `UPDATE catalog_item_publications SET unpublished_at = now()
				WHERE item_id = $1 AND unpublished_at IS NULL`, *id)
		}
	}
	if err != nil {
		return nil, err
	}
	s.changed(ctx)
	return s.Get(ctx, *id)
}

// Delete removes an item and the connections of users. FTR.NAB.CHAT-0005
// R23: the open interval is closed and a tombstone keeps the name and the
// date for the report; the aggregates outlive the item.
func (s *Service) Delete(ctx context.Context, id uuid.UUID) error {
	var name, title string
	_ = s.Pool.QueryRow(ctx, `SELECT name, coalesce(title,'') FROM catalog_items WHERE id = $1`, id).Scan(&name, &title)
	if _, err := s.Pool.Exec(ctx, `INSERT INTO catalog_item_tombstones (item_id, name, title, type, deleted_at)
		SELECT id, name, coalesce(title,''), type, now() FROM catalog_items WHERE id = $1
		ON CONFLICT (item_id) DO NOTHING`, id); err != nil {
		return err
	}
	if _, err := s.Pool.Exec(ctx, `UPDATE catalog_item_publications SET unpublished_at = now()
		WHERE item_id = $1 AND unpublished_at IS NULL`, id); err != nil {
		return err
	}
	tag, err := s.Pool.Exec(ctx, `DELETE FROM catalog_items WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return apperr.NotFound("not_found", "catalog item not found")
	}
	actorID, actorEmail := (*uuid.UUID)(nil), "system"
	if p := httpx.PrincipalFrom(ctx); p != nil {
		if p.UserID != uuid.Nil {
			uid := p.UserID
			actorID = &uid
		}
		if p.Email != "" {
			actorEmail = p.Email
		}
	}
	_, _ = s.Pool.Exec(ctx, `INSERT INTO admin_log (actor_id, actor_email, action, target, after)
		VALUES ($1, $2, 'catalog.delete', $3, '{}'::jsonb)`, actorID, actorEmail, "catalog_item:"+id.String())
	if s.Events != nil { // FTR.NAB.CHAT-0005 R31
		s.Events.Publish(ctx, events.Event{Type: "catalog.changed", Data: map[string]any{
			"action": "catalog.delete", "itemId": id.String(), "itemName": firstNonEmptyStr(title, name), "reason": ""}})
	}
	s.changed(ctx)
	return nil
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func (s *Service) changed(ctx context.Context) {
	if s.Events != nil {
		s.Events.Publish(ctx, events.Event{Type: events.ConnectionsChanged, Data: map[string]any{}})
	}
}

// Check lists the tools of an MCP item through the operator with platform
// credentials (or none) and stores them. A delegation item is checked on
// behalf of the administrator (email): the product refuses calls without a
// Nabu JWT. A personal item with OAuth or a token is checked with the access
// of the administrator (admin), who must have connected it: servers like
// Gmail answer tools/list only with a token (FTR.NAB.CMN-0006 tech §3.4).
//
// The first check gives the item its list of allowed tools by the old rule
// of ReadOnly; later checks never allow new tools by themselves (CAT-03).
func (s *Service) Check(ctx context.Context, id uuid.UUID, email string, admin uuid.UUID) (*Item, error) {
	it, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if it.Type != "mcp" {
		return nil, apperr.Unprocessable("not_mcp", "only MCP servers are checked")
	}
	if s.CheckMCP == nil {
		return nil, apperr.Unavailable("agent_unavailable", "the agent operator is not reachable")
	}
	var platEnc []byte
	_ = s.Pool.QueryRow(ctx, `SELECT platform_auth_enc FROM catalog_items WHERE id = $1`, id).Scan(&platEnc)
	headers, err := s.platformHeaders(platEnc)
	if err != nil {
		return nil, err
	}
	needsConnection := false
	if (it.Mode == nil || *it.Mode != "platform") && it.PersonalAuth != nil {
		switch it.PersonalAuth.Kind {
		case "delegation":
			if email != "" {
				headers = s.delegationHeaders(ctx, it, email)
			}
		case "oauth", "token":
			tok, err := s.userToken(ctx, admin, it)
			if admin == uuid.Nil || err != nil {
				// as before: the server may list its tools without a token
				needsConnection = true
				break
			}
			headers = it.PersonalAuth.tokenHeaders(tok)
		}
	}
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	res, err := s.CheckMCP(ctx, agent.MCPCheckRequest{Server: agent.MCPServer{Name: it.Name, URL: it.Source.URL, HeaderNames: names, Exposure: "direct"}, Headers: headers})
	if err != nil {
		return nil, apperr.Unavailable("agent_unavailable", err.Error())
	}
	status, reason := "ok", ""
	if !res.OK {
		status, reason = "error", res.Error
	}
	if needsConnection && !res.OK {
		return nil, apperr.Conflict("catalog_check_needs_connection",
			"connect the item in Connections to check it: the server answers only with a personal access")
	}
	tools, _ := json.Marshal(res.Tools)
	if status != "ok" {
		_, err = s.Pool.Exec(ctx, `UPDATE catalog_items SET status = $2, status_reason = NULLIF($3,''), last_check_at = now(),
			updated_at = now() WHERE id = $1`, id, status, reason)
		if err != nil {
			return nil, err
		}
		return s.Get(ctx, id)
	}
	before := it.Tools
	it.Tools = res.Tools
	if it.AllowedTools == nil {
		it.AllowedTools = presetTools(it.Tools, it.ReadOnly)
	} else {
		it.NewTools = newTools(before, it.Tools, it.AllowedTools, it.NewTools)
	}
	it.ReadOnly = allReadOnly(it.Tools, it.AllowedTools)
	keepFileArgs(it)
	allowed, _ := json.Marshal(it.AllowedTools)
	fileArgs, _ := json.Marshal(it.FileArgs)
	resultArgs, _ := json.Marshal(nonNil(it.ResultArgs))
	spaceOnly, _ := json.Marshal(nonNilS(it.SpaceOnlyTools))
	nt, _ := json.Marshal(it.NewTools)
	_, err = s.Pool.Exec(ctx, `UPDATE catalog_items SET status = 'ok', status_reason = NULL, tools = $2, allowed_tools = $3, read_only = $4, file_args = $5,
		new_tools = $6, result_args = $7, space_only_tools = $8, checked_at = now(), last_check_at = now(),
		updated_at = now() WHERE id = $1`,
		id, tools, allowed, it.ReadOnly, fileArgs, nt, resultArgs, spaceOnly)
	if err != nil {
		return nil, err
	}
	s.changed(ctx)
	return s.Get(ctx, id)
}

// ─── user view (tech §3.5) ──────────────────────────────────────────

// UserItem is a published item as a user sees it.
type UserItem struct {
	ID            uuid.UUID  `json:"id"`
	Type          string     `json:"type"`
	Name          string     `json:"name"`
	Title         string     `json:"title"`
	Description   string     `json:"description"`
	Mode          *string    `json:"mode"`
	AuthKind      string     `json:"authKind,omitempty"`
	ReadOnly      bool       `json:"readOnly"`
	Status        string     `json:"status"` // available | in_development | unavailable
	Connected     bool       `json:"connected"`
	ConnectedAt   *time.Time `json:"connectedAt"`
	InDevelopment bool       `json:"inDevelopment"`
}

// ForUser lists published items with the user's state (CAT-08: unpublished items disappear).
func (s *Service) ForUser(ctx context.Context, uid uuid.UUID) ([]UserItem, error) {
	rows, err := s.Pool.Query(ctx, `SELECT c.id, c.type, c.name, COALESCE(c.title,''), COALESCE(c.description,''), c.mode,
		COALESCE(c.personal_auth->>'kind',''), c.read_only, c.in_development, c.status, u.connected_at
		FROM catalog_items c LEFT JOIN user_connections u ON u.item_id = c.id AND u.user_id = $1
		WHERE c.published ORDER BY c.type, COALESCE(c.title, c.name)`, uid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UserItem{}
	for rows.Next() {
		var u UserItem
		var status *string
		if err := rows.Scan(&u.ID, &u.Type, &u.Name, &u.Title, &u.Description, &u.Mode, &u.AuthKind, &u.ReadOnly, &u.InDevelopment, &status, &u.ConnectedAt); err != nil {
			return nil, err
		}
		u.Connected = u.ConnectedAt != nil
		u.Status = "available"
		if u.InDevelopment {
			u.Status = "in_development"
		} else if status != nil && *status == "error" {
			u.Status = "unavailable"
		}
		if u.Title == "" {
			u.Title = u.Name
		}
		out = append(out, u)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// FTR.NAB.CMN-0007 R10: only the items of the user's access
	g, err := s.granted(ctx, uid)
	if err != nil || g == nil {
		return out, err
	}
	shown := out[:0]
	for _, u := range out {
		if g[u.ID] {
			shown = append(shown, u)
		}
	}
	return shown, nil
}

// ErrNoAccess is access_denied_item (FTR.NAB.CMN-0007 R10).
func ErrNoAccess(title string) error {
	return apperr.Forbidden("access_denied_item", "the item is not granted to you").With("item", title)
}

// ErrUnavailable is catalog_item_unavailable (CAT-08).
func ErrUnavailable() error {
	return apperr.Conflict("catalog_item_unavailable", "the catalog item is unpublished or not configured")
}

// ConnectResult is the answer of POST /catalog/{id}/connect.
type ConnectResult struct {
	Connected    bool   `json:"connected"`
	AuthorizeURL string `json:"authorizeUrl,omitempty"`
}

// Connect connects an item for a user: OAuth returns the authorize URL; a
// personal token is stored encrypted; platform items and skills are enabled.
func (s *Service) Connect(ctx context.Context, uid, id uuid.UUID, token string) (*ConnectResult, error) {
	it, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if !it.Published || it.InDevelopment {
		return nil, ErrUnavailable()
	}
	if s.Access != nil && !s.Access.ItemGranted(ctx, uid, id) { // FTR.NAB.CMN-0007 R10
		return nil, ErrNoAccess(it.Title)
	}
	if it.Type == "mcp" && it.Mode != nil && *it.Mode == "personal" {
		switch it.PersonalAuth.Kind {
		case "oauth":
			return s.startOAuth(ctx, uid, it)
		case "token":
			token = strings.TrimSpace(token)
			if len(token) < 4 {
				return nil, apperr.Unprocessable("token_required", "a personal token is required").With("field", "token")
			}
			enc, err := s.Box.Seal(token)
			if err != nil {
				return nil, err
			}
			if err := s.saveConnection(ctx, uid, id, enc, nil, nil); err != nil {
				return nil, err
			}
			return &ConnectResult{Connected: true}, nil
		}
	}
	if err := s.saveConnection(ctx, uid, id, nil, nil, nil); err != nil {
		return nil, err
	}
	return &ConnectResult{Connected: true}, nil
}

func (s *Service) saveConnection(ctx context.Context, uid, id uuid.UUID, cred, refresh []byte, exp *time.Time) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO user_connections (user_id, item_id, credentials_enc, refresh_enc, expires_at) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (user_id, item_id) DO UPDATE SET credentials_enc = EXCLUDED.credentials_enc, refresh_enc = EXCLUDED.refresh_enc,
		expires_at = EXCLUDED.expires_at, connected_at = now()`, uid, id, cred, refresh, exp)
	if err == nil && s.Events != nil {
		s.Events.Publish(ctx, events.Event{Type: events.ConnectionsChanged, UserID: &uid, Data: map[string]any{"itemId": id}})
	}
	return err
}

// Disconnect revokes a personal access or disables an item (CAT-03).
func (s *Service) Disconnect(ctx context.Context, uid, id uuid.UUID) error {
	if _, err := s.Pool.Exec(ctx, `DELETE FROM user_connections WHERE user_id = $1 AND item_id = $2`, uid, id); err != nil {
		return err
	}
	if s.Events != nil {
		s.Events.Publish(ctx, events.Event{Type: events.ConnectionsChanged, UserID: &uid, Data: map[string]any{"itemId": id}})
	}
	return nil
}

// ─── sessions ───────────────────────────────────────────────────────

// SessionMCP lists the MCP servers of a user's session: the connected
// published items reached through the proxy, and the skills to load.
type SessionMCP struct {
	Servers []agent.MCPServer
	Headers map[string]map[string]string // proxy token per server
	Skills  []string
	// SkillSnapshots maps a skill to its snapshot hash.
	SkillSnapshots map[string]string
	// Fingerprint changes when an MCP item of the session, its tools or the
	// tools the administrator allowed change: the session is opened again
	// (FTR.NAB.CHAT-0002 tech §3.3).
	Fingerprint string
	// Documents: a server of the session gives render_document, so the
	// instructions carry the rule of documents (FTR.NAB.CHAT-0003 R17).
	Documents bool
}

// documentsTool is the tool that marks the service of documents.
const documentsTool = "render_document"

// givesTool is the SQL of «the item gives the agent the tool %s»: the
// allowed tools, or — an item without the list (allowed_tools NULL, the old
// rule) — the tools of its check unless it is read-only.
const givesTool = `CASE WHEN c.allowed_tools IS NOT NULL THEN c.allowed_tools ? %[1]s
	ELSE NOT c.read_only AND jsonb_typeof(c.tools) = 'array' AND EXISTS (SELECT 1 FROM jsonb_array_elements(c.tools) t WHERE t->>'name' = %[1]s) END`

// ForGroup lists the MCP servers and skills of a group agent session
// (FTR.NAB.CMN-0002 R16, GR-07): only published platform items, no personal
// access of the members; skills — those chosen by the owner. The proxy
// tokens carry no user: platform credentials only.
func (s *Service) ForGroup(ctx context.Context, groupID uuid.UUID, skills []string, conv string, ttl time.Duration, owner uuid.UUID) (*SessionMCP, error) {
	// FTR.NAB.CMN-0007 R12: a group agent has the access of its owner;
	// without an owner (uuid.Nil): that of "All users"
	g, err := s.granted(ctx, owner)
	if err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `SELECT c.id, c.type, c.name, COALESCE(c.title,''), COALESCE(c.description,''), c.exposure, c.skills, c.skills_snapshot,
			COALESCE(`+fmt.Sprintf(givesTool, "$1")+`, false)
		FROM catalog_items c WHERE c.published AND NOT c.in_development AND (c.type = 'skill' OR c.mode = 'platform') ORDER BY c.name`, documentsTool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	want := map[string]bool{}
	for _, n := range skills {
		want[n] = true
	}
	out := &SessionMCP{Headers: map[string]map[string]string{}, SkillSnapshots: map[string]string{}}
	for rows.Next() {
		var id uuid.UUID
		var typ, name, title, desc, exposure string
		var raw []byte
		var snap *string
		var docs bool
		if err := rows.Scan(&id, &typ, &name, &title, &desc, &exposure, &raw, &snap, &docs); err != nil {
			return nil, err
		}
		if g != nil && !g[id] {
			continue
		}
		if typ == "mcp" {
			out.Documents = out.Documents || docs
			d := title
			if desc != "" {
				d = strings.TrimSpace(title + ": " + desc)
			}
			out.Servers = append(out.Servers, agent.MCPServer{Name: name, URL: s.InternalURL + "/internal/v1/mcp-proxy/" + id.String(),
				HeaderNames: []string{"Authorization"}, Exposure: exposure, Description: d})
			out.Headers[name] = map[string]string{"Authorization": "Bearer " + s.ProxyToken(uuid.Nil, id, "group:"+groupID.String(), conv, ttl)}
			continue
		}
		var names []string
		_ = json.Unmarshal(raw, &names)
		for _, n := range names {
			if want[n] {
				out.Skills = append(out.Skills, n)
				if snap != nil {
					out.SkillSnapshots[n] = *snap
				}
			}
		}
	}
	return out, rows.Err()
}

// ProxyToken is the token a session presents to the MCP proxy for one item.
func (s *Service) ProxyToken(uid uuid.UUID, item uuid.UUID, ch, conv string, ttl time.Duration) string {
	return s.Signer.Issue(jwt.Claims{Audience: jwt.AudMCP, Subject: "proxy:" + item.String(), User: uid.String(), Channel: ch, Conversation: conv}, ttl)
}

// UserConnection is a connected item of the user as GET /me/connections shows it.
type UserConnection struct {
	ID          uuid.UUID  `json:"id"`
	ItemID      uuid.UUID  `json:"itemId"`
	Type        string     `json:"type"`
	Name        string     `json:"name"`
	Title       string     `json:"title"`
	Mode        *string    `json:"mode"`
	ConnectedAt *time.Time `json:"connectedAt"`
}

// Connections lists the connected published items of the user's access
// (FTR.NAB.CHAT-0005 R27, R32: an unpublished item is not shown).
func (s *Service) Connections(ctx context.Context, uid uuid.UUID) ([]UserConnection, error) {
	rows, err := s.Pool.Query(ctx, `SELECT c.id, c.type, c.name, COALESCE(NULLIF(c.title,''), c.name), c.mode, u.connected_at
		FROM catalog_items c JOIN user_connections u ON u.item_id = c.id AND u.user_id = $1
		WHERE c.published AND NOT c.in_development ORDER BY c.type, COALESCE(NULLIF(c.title,''), c.name)`, uid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []UserConnection{}
	for rows.Next() {
		var c UserConnection
		if err := rows.Scan(&c.ID, &c.Type, &c.Name, &c.Title, &c.Mode, &c.ConnectedAt); err != nil {
			return nil, err
		}
		c.ItemID = c.ID
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	g, err := s.granted(ctx, uid)
	if err != nil {
		return nil, err
	}
	if g != nil {
		shown := out[:0]
		for _, c := range out {
			if g[c.ID] {
				shown = append(shown, c)
			}
		}
		out = shown
	}
	return out, nil
}

// ForSession resolves the user's connected items (CAT-01: connections take
// effect in the next session).
func (s *Service) ForSession(ctx context.Context, uid uuid.UUID, ch, conv string, ttl time.Duration) (*SessionMCP, error) {
	rows, err := s.Pool.Query(ctx, `SELECT c.id, c.type, c.name, COALESCE(c.title,''), COALESCE(c.description,''), c.exposure, c.skills, c.skills_snapshot,
			md5(COALESCE(c.tools::text, '') || '|' || COALESCE(c.allowed_tools::text, '') || '|' || c.exposure),
			COALESCE(`+fmt.Sprintf(givesTool, "$2")+`, false)
		FROM catalog_items c JOIN user_connections u ON u.item_id = c.id AND u.user_id = $1
		WHERE c.published AND NOT c.in_development ORDER BY c.name`, uid, documentsTool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &SessionMCP{Headers: map[string]map[string]string{}, SkillSnapshots: map[string]string{}}
	g, err := s.granted(ctx, uid)
	if err != nil {
		return nil, err
	}
	fp := sha256.New()
	defer func() { out.Fingerprint = hex.EncodeToString(fp.Sum(nil)) }()
	for rows.Next() {
		var id uuid.UUID
		var typ, name, title, desc, exposure, toolsHash string
		var skills []byte
		var snap *string
		var docs bool
		if err := rows.Scan(&id, &typ, &name, &title, &desc, &exposure, &skills, &snap, &toolsHash, &docs); err != nil {
			return nil, err
		}
		if g != nil && !g[id] { // FTR.NAB.CMN-0007 R10, R11: connected, but no longer granted
			continue
		}
		if typ == "mcp" {
			out.Documents = out.Documents || docs
			fp.Write([]byte(name + ":" + toolsHash + ";"))
			d := title
			if desc != "" {
				d = strings.TrimSpace(title + ": " + desc)
			}
			out.Servers = append(out.Servers, agent.MCPServer{Name: name, URL: s.InternalURL + "/internal/v1/mcp-proxy/" + id.String(),
				HeaderNames: []string{"Authorization"}, Exposure: exposure, Description: d})
			out.Headers[name] = map[string]string{"Authorization": "Bearer " + s.ProxyToken(uid, id, ch, conv, ttl)}
			continue
		}
		var names []string
		_ = json.Unmarshal(skills, &names)
		for _, n := range names {
			out.Skills = append(out.Skills, n)
			if snap != nil {
				out.SkillSnapshots[n] = *snap
			}
		}
	}
	return out, rows.Err()
}

// ForServiceAgent resolves platform MCP items and skills by name for a
// service agent (R15: only platform items). Names of the configuration that
// do not resolve to a published platform item are returned in unavailable:
// the run must fail with catalog_item_unavailable naming the item instead of
// running silently without it (FTR.NAB.CHAT-0005 R32, A13).
func (s *Service) ForServiceAgent(ctx context.Context, mcpNames, skillNames []string, runID string, ttl time.Duration) (*SessionMCP, []string, error) {
	out := &SessionMCP{Headers: map[string]map[string]string{}, SkillSnapshots: map[string]string{}}
	unavailable := []string{}
	for _, n := range mcpNames {
		it, err := s.ByName(ctx, n)
		if err != nil {
			return nil, unavailable, err
		}
		if it == nil || it.Type != "mcp" || it.Mode == nil || *it.Mode != "platform" || !it.Published || it.InDevelopment {
			unavailable = append(unavailable, n)
			continue
		}
		tok := s.Signer.Issue(jwt.Claims{Audience: jwt.AudMCP, Subject: "proxy:" + it.ID.String(), Run: runID, Channel: "run"}, ttl)
		out.Servers = append(out.Servers, agent.MCPServer{Name: it.Name, URL: s.InternalURL + "/internal/v1/mcp-proxy/" + it.ID.String(),
			HeaderNames: []string{"Authorization"}, Exposure: it.Exposure, Description: it.Title})
		out.Headers[it.Name] = map[string]string{"Authorization": "Bearer " + tok}
	}
	if len(skillNames) == 0 {
		return out, unavailable, nil
	}
	rows, err := s.Pool.Query(ctx, `SELECT skills, skills_snapshot FROM catalog_items
		WHERE type = 'skill' AND skills_snapshot IS NOT NULL AND published AND NOT in_development`)
	if err != nil {
		return nil, unavailable, err
	}
	defer rows.Close()
	want := map[string]bool{}
	for _, n := range skillNames {
		want[n] = true
	}
	found := map[string]bool{}
	for rows.Next() {
		var skills []byte
		var snap string
		if err := rows.Scan(&skills, &snap); err != nil {
			return nil, unavailable, err
		}
		var names []string
		_ = json.Unmarshal(skills, &names)
		for _, n := range names {
			if want[n] {
				out.Skills = append(out.Skills, n)
				out.SkillSnapshots[n] = snap
				found[n] = true
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, unavailable, err
	}
	for _, n := range skillNames {
		if !found[n] {
			unavailable = append(unavailable, n)
		}
	}
	return out, unavailable, nil
}

// Bundle reads a skills snapshot from S3.
func (s *Service) Bundle(ctx context.Context, hash string) ([]byte, error) {
	return storage.ReadAll(ctx, s.S3, "skills/"+strings.TrimPrefix(hash, "sha256:")+".tar.gz")
}

// errNoCredential: a personal item the user connected has no usable credential.
var errNoCredential = errors.New("no credential")

// StarterCatalog seeds the starter catalog of R13 once, unpublished and
// unconfigured: the administrator fills in the addresses and credentials and
// publishes (CAT-05). Hammurapi is not seeded: it appears only when an
// administrator adds it (R26b, R32a).
func (s *Service) StarterCatalog(ctx context.Context) error {
	var done bool
	_ = s.Pool.QueryRow(ctx, `SELECT true FROM settings WHERE key = 'starter_catalog'`).Scan(&done)
	if done {
		return nil
	}
	type seed struct {
		name, title, mode, auth string
		readOnly, dev           bool
	}
	seeds := []seed{
		{"confluence", "Confluence", "personal", "oauth", false, false},
		{"jira", "Jira", "personal", "oauth", false, false},
		{"figma", "Figma", "personal", "oauth", false, false},
		{"vk-workspace", "VK WorkSpace", "personal", "token", false, true},
		{"grafana", "Grafana", "platform", "", true, false},
		{"victoriametrics", "VictoriaMetrics", "platform", "", true, false},
		{"victorialogs", "VictoriaLogs", "platform", "", true, false},
		{"backstage", "Backstage", "platform", "", true, false},
		{"kubernetes", "Kubernetes", "platform", "", true, false},
		{"postgresql", "PostgreSQL", "platform", "", true, false},
		{"clickhouse", "ClickHouse", "platform", "", true, false},
		{"greenplum", "Greenplum", "platform", "", true, false},
		{"web-search", "Web search", "platform", "", false, false},
	}
	for _, sd := range seeds {
		src, _ := json.Marshal(Source{Kind: "url", URL: "https://mcp.example.invalid/" + sd.name})
		var pa []byte
		if sd.mode == "personal" {
			pa, _ = json.Marshal(PersonalAuth{Kind: sd.auth})
		}
		if _, err := s.Pool.Exec(ctx, `INSERT INTO catalog_items (type, name, title, source, mode, personal_auth, read_only, published, in_development, status, status_reason)
			VALUES ('mcp',$1,$2,$3,$4,$5,$6,false,$7,'unconfigured','set the address and credentials, then publish') ON CONFLICT (name) DO NOTHING`,
			sd.name, sd.title, src, sd.mode, pa, sd.readOnly, sd.dev); err != nil {
			return fmt.Errorf("starter catalog %s: %w", sd.name, err)
		}
	}
	_, err := s.Pool.Exec(ctx, `INSERT INTO settings (key, value) VALUES ('starter_catalog', 'true') ON CONFLICT DO NOTHING`)
	return err
}
