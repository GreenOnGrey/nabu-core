package catalog

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

// Personal OAuth (arch §8): Nabu is the OAuth client of Atlassian, Figma and
// others; tokens are stored encrypted and refreshed.

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// callbackURL is the redirect URI to register at the provider for a personal
// connection of the manual OAuth kind: one address per item, because the
// administrator names it in the console of the provider.
func (s *Service) callbackURL(id uuid.UUID) string {
	return s.PublicAPIURL + "/api/v1/oauth/callback/" + id.String()
}

// MCPCallbackURL is the redirect URI of every item of the MCP OAuth kind: one
// static address per deployment rather than per item (FTR.NAB.ADM-0001 tech
// §4.1). A provider that checks its allowlist — VK WorkSpace allows only a
// loopback address, the callback of the Claude app and what its deployment
// lists — cannot know the id of an item, so the item is named by the state.
func (s *Service) MCPCallbackURL() string {
	return s.PublicAPIURL + "/api/v1/oauth/mcp/callback"
}

// redirectURI is the only place the redirect URI comes from: the authorize
// request, the registration of the client and the exchange of the code must
// name the same string.
func (s *Service) redirectURI(kind string, id uuid.UUID) string {
	if kind == KindMCPOAuth {
		return s.MCPCallbackURL()
	}
	return s.callbackURL(id)
}

func (s *Service) startOAuth(ctx context.Context, uid uuid.UUID, it *Item) (*ConnectResult, error) {
	pa := it.PersonalAuth
	state, verifier := randHex(16), randHex(32)
	if _, err := s.Pool.Exec(ctx, `INSERT INTO oauth_states (state, user_id, item_id, verifier, expires_at) VALUES ($1,$2,$3,$4,$5)`,
		state, uid, it.ID, verifier, time.Now().Add(10*time.Minute)); err != nil {
		return nil, err
	}
	h := sha256.Sum256([]byte(verifier))
	q := url.Values{"response_type": {"code"}, "client_id": {pa.ClientID}, "redirect_uri": {s.redirectURI(pa.Kind, it.ID)},
		"state": {state}, "code_challenge": {base64.RawURLEncoding.EncodeToString(h[:])}, "code_challenge_method": {"S256"}}
	if len(pa.Scopes) > 0 {
		q.Set("scope", strings.Join(pa.Scopes, " "))
	}
	if pa.Resource != "" {
		q.Set("resource", pa.Resource) // RFC 8707 (FTR.NAB.ADM-0001 tech §4.1, step 5)
	}
	sep := "?"
	if strings.Contains(pa.AuthorizeURL, "?") {
		sep = "&"
	}
	return &ConnectResult{AuthorizeURL: pa.AuthorizeURL + sep + q.Encode()}, nil
}

type oauthToken struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int64  `json:"expires_in"`
	Error        string `json:"error"`
	ErrorDesc    string `json:"error_description"`
}

// execer runs a statement on the pool or inside a transaction: a refreshed access
// is stored in the transaction that holds the lock of the connection
// (FTR.NAB.CMN-0001 R11).
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// refreshSkew is how long before the expiry the access is renewed: a call that
// starts a few minutes before the end of the token does not meet the provider at
// all (FTR.NAB.CMN-0001 R11).
const refreshSkew = 5 * time.Minute

// minRefreshGap: an access stored a moment ago is used until it expires or the gap
// passes, even inside the skew — a provider that issues tokens shorter than the
// skew would otherwise be asked before every call (FTR.NAB.CMN-0001 R11).
const minRefreshGap = 30 * time.Second

// tokenFailure is an answer of a token endpoint that gave no access. A transient
// one — no answer, a timeout, 5xx, 429, or a 2xx without an access — is repeated
// later by the same call; every other 4xx names the grant itself and only a new
// consent of the user fixes it (FTR.NAB.CMN-0001 R11).
type tokenFailure struct {
	status    int
	code      string
	desc      string
	transient bool
}

func (e *tokenFailure) Error() string {
	return fmt.Sprintf("token endpoint %d: %s %s", e.status, e.code, e.desc)
}

// transientStatus reports a failure of the token endpoint that is not about the
// grant: everything but a 4xx (save 408 and 429) is the provider's side — no
// answer, a redirect, a 5xx, or an answer without an access.
func transientStatus(status int) bool {
	if status == 0 || status/100 == 2 { // no answer, or an answer without an access
		return true
	}
	if status/100 == 4 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
		return false
	}
	return true
}

// hostOf is the host of an address for the journal: the query of the address
// never reaches a log.
func hostOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "unknown"
	}
	return u.Host
}

// transportFailure is a token endpoint that did not answer: the error of the
// client names the whole address of the provider, so the journal gets its host
// and the kind of the failure only.
func transportFailure(err error) *tokenFailure {
	var ue *url.Error
	if errors.As(err, &ue) {
		return &tokenFailure{desc: failureDesc(ue.Op + " " + hostOf(ue.URL) + ": " + ue.Err.Error()), transient: true}
	}
	return &tokenFailure{desc: failureDesc(err.Error()), transient: true}
}

// failureDesc keeps the description of the provider short: it reaches a log line.
func failureDesc(s string) string {
	if r := []rune(s); len(r) > 200 {
		return string(r[:200]) + "…"
	}
	return s
}

// querier reads the secret of the client from the pool or from the transaction
// that holds the lock of the connection: a refresh does not take a second
// connection of the pool while its lock waits for the provider.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (s *Service) tokenRequest(ctx context.Context, q querier, id uuid.UUID, pa *PersonalAuth, form url.Values) (*oauthToken, error) {
	var secretEnc []byte
	_ = q.QueryRow(ctx, `SELECT personal_auth_secret_enc FROM catalog_items WHERE id = $1`, id).Scan(&secretEnc)
	form.Set("client_id", pa.ClientID)
	if pa.Resource != "" {
		form.Set("resource", pa.Resource)
	}
	if len(secretEnc) > 0 {
		sec, err := s.Box.Open(secretEnc)
		if err != nil {
			return nil, err
		}
		form.Set("client_secret", sec)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, pa.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	c := http.Client{Timeout: 20 * time.Second}
	if s.HTTP != nil {
		c.Transport = s.HTTP.Transport
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, transportFailure(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var t oauthToken
	if err := json.Unmarshal(b, &t); err != nil || resp.StatusCode/100 != 2 || t.AccessToken == "" {
		return nil, &tokenFailure{status: resp.StatusCode, code: t.Error, desc: failureDesc(t.ErrorDesc), transient: transientStatus(resp.StatusCode)}
	}
	return &t, nil
}

// storeToken stores the tokens of the endpoint; keepRefresh is the refresh token the
// connection held — a provider that rotates it gives a new one.
func (s *Service) storeToken(ctx context.Context, ex execer, uid, id uuid.UUID, t *oauthToken, keepRefresh []byte) error {
	acc, err := s.Box.Seal(t.AccessToken)
	if err != nil {
		return err
	}
	ref := keepRefresh
	if t.RefreshToken != "" {
		if ref, err = s.Box.Seal(t.RefreshToken); err != nil {
			return err
		}
	}
	var exp *time.Time
	if t.ExpiresIn > 0 {
		e := time.Now().Add(time.Duration(t.ExpiresIn) * time.Second)
		exp = &e
	}
	// the callback stores the access the user issued, a refresh the one the provider
	// renewed: only the former grows the version and reopens the sessions
	// (FTR.NAB.CMN-0001 R11, FTR.NAB.CHAT-0002 tech §3.3)
	return s.putConnection(ctx, ex, uid, id, acc, ref, exp, len(keepRefresh) == 0)
}

// Callback completes a personal OAuth connection of the manual kind and
// returns where the browser goes (the Connections page with the result).
func (s *Service) Callback(ctx context.Context, id uuid.UUID, state, code, oauthErr string) string {
	return s.completeOAuth(ctx, &id, "oauth", state, code, oauthErr)
}

// CallbackMCP completes the connection of an item of the MCP OAuth kind. The
// address is shared by every such item, so the state alone names the item
// (FTR.NAB.ADM-0001 tech §4.1, step 4).
func (s *Service) CallbackMCP(ctx context.Context, state, code, oauthErr string) string {
	return s.completeOAuth(ctx, nil, KindMCPOAuth, state, code, oauthErr)
}

// completeOAuth exchanges the code and stores the tokens. A state issued by
// one flow does not complete the other one: the kind of the item it names
// must be the kind of the route.
func (s *Service) completeOAuth(ctx context.Context, itemID *uuid.UUID, kind, state, code, oauthErr string) string {
	back := strings.TrimRight(s.WebURL, "/") + "/connections"
	q := `DELETE FROM oauth_states WHERE state = $1 AND expires_at > now()`
	args := []any{state}
	if itemID != nil {
		q += ` AND item_id = $2`
		args = append(args, *itemID)
	}
	var uid, id uuid.UUID
	var verifier string
	err := s.Pool.QueryRow(ctx, q+` RETURNING user_id, item_id, verifier`, args...).Scan(&uid, &id, &verifier)
	if err != nil {
		return back + "?oauth=invalid_state"
	}
	if oauthErr != "" {
		return back + "?oauth=denied"
	}
	it, err := s.Get(ctx, id)
	if err != nil {
		return back + "?oauth=failed"
	}
	if it.PersonalAuth == nil || it.PersonalAuth.Kind != kind {
		// a state of one flow does not complete the other one
		return back + "?oauth=invalid_state"
	}
	t, err := s.tokenRequest(ctx, s.Pool, id, it.PersonalAuth, url.Values{"grant_type": {"authorization_code"}, "code": {code},
		"redirect_uri": {s.redirectURI(kind, id)}, "code_verifier": {verifier}})
	if err != nil {
		return back + "?oauth=failed"
	}
	if err := s.storeToken(ctx, s.Pool, uid, id, t, nil); err != nil {
		return back + "?oauth=failed"
	}
	s.publishConnection(ctx, uid, id)
	return back + "?oauth=connected&item=" + url.QueryEscape(it.Name)
}

// connection is the stored access of the user: the sealed credentials, the sealed
// refresh token, the expiry, the moment the access was stored and whether the
// provider refused it.
type connection struct {
	cred, ref []byte
	exp       *time.Time
	stored    time.Time
	refused   bool
}

// scanConnection reads the row of an access; a connection without a credential is
// no credential of a personal access.
func scanConnection(row pgx.Row) (connection, error) {
	var c connection
	err := row.Scan(&c.cred, &c.ref, &c.exp, &c.stored, &c.refused)
	switch {
	case postgres.IsNoRows(err), err == nil && len(c.cred) == 0:
		return connection{}, errNoCredential
	case err != nil:
		return connection{}, err
	}
	return c, nil
}

const connectionCols = `credentials_enc, refresh_enc, expires_at, connected_at, auth_error_at IS NOT NULL`

// connection reads the access of the user without a lock.
func (s *Service) connection(ctx context.Context, uid, id uuid.UUID) (connection, error) {
	return scanConnection(s.Pool.QueryRow(ctx, `SELECT `+connectionCols+` FROM user_connections WHERE user_id = $1 AND item_id = $2`, uid, id))
}

// needsRefresh reports an OAuth access that is about to end and has a refresh
// token: it is renewed inside the skew, but not twice inside the gap.
func needsRefresh(kind string, c connection) bool {
	if !oauthKind(kind) || c.exp == nil || len(c.ref) == 0 {
		return false
	}
	left := time.Until(*c.exp)
	if left <= 0 {
		return true
	}
	if !c.stored.IsZero() && time.Since(c.stored) < minRefreshGap {
		return false
	}
	return left <= refreshSkew
}

// userToken returns a valid personal credential, refreshing OAuth tokens. The
// refresh runs under the row lock of the connection: one call or one replica
// renews the access, the others read the token it stored, so a refresh token that
// the provider rotates is spent once. The refusal of the grant is written under
// the same lock — a concurrent renewal cannot commit a valid token underneath it
// (FTR.NAB.CMN-0001 R11).
func (s *Service) userToken(ctx context.Context, uid uuid.UUID, it *Item) (string, error) {
	c, err := s.connection(ctx, uid, it.ID)
	if err != nil {
		return "", err
	}
	if !needsRefresh(it.PersonalAuth.Kind, c) {
		return s.Box.Open(c.cred)
	}
	var tok string
	var failure *tokenFailure
	var grantRefused, refusalNow, renewed, wasRefused, logged bool
	err = postgres.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		// the row may have been renewed by the call that held the lock before this one
		c, err := scanConnection(tx.QueryRow(ctx, `SELECT `+connectionCols+` FROM user_connections
			WHERE user_id = $1 AND item_id = $2 FOR UPDATE`, uid, it.ID))
		if err != nil {
			return err
		}
		if !needsRefresh(it.PersonalAuth.Kind, c) {
			tok, err = s.Box.Open(c.cred)
			return err
		}
		wasRefused = c.refused
		rt, err := s.Box.Open(c.ref)
		if err != nil {
			slog.WarnContext(ctx, "catalog: the refresh token is unreadable", "item", it.ID, "err", err)
			logged = true
			return err
		}
		t, err := s.tokenRequest(ctx, tx, it.ID, it.PersonalAuth, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {rt}})
		if err != nil {
			var f *tokenFailure
			if !errors.As(err, &f) {
				return err
			}
			failure = f
			slog.WarnContext(ctx, "catalog: the personal access was not refreshed", "item", it.ID,
				"provider", hostOf(it.PersonalAuth.TokenURL), "status", f.status, "code", f.code,
				"detail", f.desc, "reconnect", !f.transient)
			if f.transient {
				return nil // the state of the connection does not change
			}
			grantRefused = true
			tag, err := tx.Exec(ctx, `UPDATE user_connections SET auth_error_at = now()
				WHERE user_id = $1 AND item_id = $2 AND auth_error_at IS NULL`, uid, it.ID)
			refusalNow = err == nil && tag.RowsAffected() > 0
			return err
		}
		if err := s.storeToken(ctx, tx, uid, it.ID, t, c.ref); err != nil {
			// the provider may have spent the refresh token: without the new one the
			// connection is lost at its next use
			slog.ErrorContext(ctx, "catalog: the renewed access was not stored", "item", it.ID, "err", err)
			logged = true
			return err
		}
		tok, renewed = t.AccessToken, true
		return nil
	})
	switch {
	case err != nil:
		if !logged {
			slog.WarnContext(ctx, "catalog: the access was not renewed", "item", it.ID, "err", err)
		}
		return "", err
	case grantRefused:
		if refusalNow {
			s.publishConnection(ctx, uid, it.ID)
		}
		return "", apperr.Unauthorized("reconnect_required", "the access expired; connect the item again")
	case failure != nil:
		// a provider that did not answer is not a grant the user must issue again:
		// the connection keeps its state and the call is repeated (FTR.NAB.CMN-0001 R11)
		return "", apperr.Unavailable("access_unavailable", "the access could not be renewed: the provider of the access did not answer")
	default:
		if renewed && wasRefused {
			s.publishConnection(ctx, uid, it.ID) // the refusal is gone: a transition of the state
		}
		return tok, nil
	}
}

// accessUnavailable reports an access whose provider did not answer: the call is
// repeated and the state of the connection does not change (FTR.NAB.CMN-0001 R11).
func accessUnavailable(err error) bool {
	e, ok := apperr.As(err)
	return ok && e.Code == "access_unavailable"
}

// accessRefused reports an access the user must issue again (FTR.NAB.CMN-0001 R11).
func accessRefused(err error) bool {
	e, ok := apperr.As(err)
	return (ok && e.Code == "reconnect_required") || errors.Is(err, errNoCredential)
}
