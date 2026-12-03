package catalog

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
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

func (s *Service) tokenRequest(ctx context.Context, id uuid.UUID, pa *PersonalAuth, form url.Values) (*oauthToken, error) {
	var secretEnc []byte
	_ = s.Pool.QueryRow(ctx, `SELECT personal_auth_secret_enc FROM catalog_items WHERE id = $1`, id).Scan(&secretEnc)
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
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var t oauthToken
	if err := json.Unmarshal(b, &t); err != nil || resp.StatusCode/100 != 2 || t.AccessToken == "" {
		return nil, fmt.Errorf("token endpoint %d: %s %s", resp.StatusCode, t.Error, t.ErrorDesc)
	}
	return &t, nil
}

func (s *Service) storeToken(ctx context.Context, uid, id uuid.UUID, t *oauthToken, keepRefresh []byte) error {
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
	if len(keepRefresh) == 0 {
		// the callback stores the access the user issued (FTR.NAB.CMN-0001 R11)
		return s.saveNewAccess(ctx, uid, id, acc, ref, exp)
	}
	return s.saveConnection(ctx, uid, id, acc, ref, exp)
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
	t, err := s.tokenRequest(ctx, id, it.PersonalAuth, url.Values{"grant_type": {"authorization_code"}, "code": {code},
		"redirect_uri": {s.redirectURI(kind, id)}, "code_verifier": {verifier}})
	if err != nil {
		return back + "?oauth=failed"
	}
	if err := s.storeToken(ctx, uid, id, t, nil); err != nil {
		return back + "?oauth=failed"
	}
	return back + "?oauth=connected&item=" + url.QueryEscape(it.Name)
}

// userToken returns a valid personal credential, refreshing OAuth tokens.
func (s *Service) userToken(ctx context.Context, uid uuid.UUID, it *Item) (string, error) {
	var cred, ref []byte
	var exp *time.Time
	err := s.Pool.QueryRow(ctx, `SELECT credentials_enc, refresh_enc, expires_at FROM user_connections WHERE user_id = $1 AND item_id = $2`, uid, it.ID).
		Scan(&cred, &ref, &exp)
	if err != nil || len(cred) == 0 {
		return "", errNoCredential
	}
	if exp == nil || time.Until(*exp) > 2*time.Minute || len(ref) == 0 || !oauthKind(it.PersonalAuth.Kind) {
		return s.Box.Open(cred)
	}
	rt, err := s.Box.Open(ref)
	if err != nil {
		return "", err
	}
	t, err := s.tokenRequest(ctx, it.ID, it.PersonalAuth, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {rt}})
	if err != nil {
		return "", apperr.Unauthorized("reconnect_required", "the access expired; connect the item again")
	}
	if err := s.storeToken(ctx, uid, it.ID, t, ref); err != nil {
		return "", err
	}
	return t.AccessToken, nil
}
