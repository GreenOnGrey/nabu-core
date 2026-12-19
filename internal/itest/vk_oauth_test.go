//go:build integration

package itest

// FTR.NAB.CMN-0006 R? OAuth catalog tests.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/migrations"
)

type fakeOAuthMCP struct {
	srv         *httptest.Server
	mu          sync.Mutex
	forms       []url.Values
	regs        int
	tokenStatus int           // a status the token endpoint answers instead of tokens
	tokenCode   string        // the OAuth error code of that answer
	tokenDelay  time.Duration // how long the endpoint takes to answer
	rt          string        // the refresh token the endpoint holds: it rotates, and a spent one is refused
	rot         int
	redirect    string // the redirect URI of the last registration; a token request names it
}

// setDelay makes the token endpoint slow: a call that holds the lock of the
// connection is seen by the calls that wait for it.
func (f *fakeOAuthMCP) setDelay(d time.Duration) {
	f.mu.Lock()
	f.tokenDelay = d
	f.mu.Unlock()
}

// setToken makes the token endpoint fail: status 0 restores its answer.
func (f *fakeOAuthMCP) setToken(status int, code string) {
	f.mu.Lock()
	f.tokenStatus, f.tokenCode = status, code
	f.mu.Unlock()
}

// refreshes counts the refresh_token grants the endpoint was asked for.
func (f *fakeOAuthMCP) refreshes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, form := range f.forms {
		if form.Get("grant_type") == "refresh_token" {
			n++
		}
	}
	return n
}

func newFakeOAuthMCP(t *testing.T) *fakeOAuthMCP {
	f := &fakeOAuthMCP{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /mcp", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", `Bearer resource_metadata="`+f.srv.URL+`/.well-known/oauth-protected-resource/mcp"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	})
	mux.HandleFunc("GET /.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"resource": f.srv.URL + "/mcp", "authorization_servers": []string{f.srv.URL}})
	})
	mux.HandleFunc("GET /.well-known/oauth-authorization-server", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"issuer": f.srv.URL, "authorization_endpoint": f.srv.URL + "/oauth/authorize",
			"token_endpoint": f.srv.URL + "/oauth/token", "registration_endpoint": f.srv.URL + "/oauth/register",
			"code_challenge_methods_supported": []string{"S256"}, "token_endpoint_auth_methods_supported": []string{"none"}})
	})
	mux.HandleFunc("POST /oauth/register", func(w http.ResponseWriter, r *http.Request) {
		var reg struct {
			RedirectURIs []string `json:"redirect_uris"`
		}
		_ = json.NewDecoder(r.Body).Decode(&reg)
		f.mu.Lock()
		f.regs++
		n := f.regs
		if len(reg.RedirectURIs) > 0 {
			f.redirect = reg.RedirectURIs[0]
		}
		f.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"client_id": fmt.Sprintf("client-%d", n)})
	})
	mux.HandleFunc("POST /oauth/token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		f.mu.Lock()
		f.forms = append(f.forms, r.PostForm)
		want, status, code, delay := f.redirect, f.tokenStatus, f.tokenCode, f.tokenDelay
		f.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if status != 0 {
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": code, "error_description": "the token endpoint refused the grant"})
			return
		}
		// like VK WorkSpace: a redirect URI the client did not register is refused
		if r.PostForm.Get("grant_type") == "authorization_code" && want != "" && r.PostForm.Get("redirect_uri") != want {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid_request", "error_description": "redirect_uri is not one of the registered ones"})
			return
		}
		// a provider that rotates its refresh token: a spent one is refused
		f.mu.Lock()
		refresh := r.PostForm.Get("grant_type") == "refresh_token"
		rt := f.rt
		if refresh && rt != "" && r.PostForm.Get("refresh_token") != rt {
			f.mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid_grant", "error_description": "the refresh token was already spent"})
			return
		}
		switch {
		case refresh:
			f.rot++
			rt = fmt.Sprintf("rt-%d", f.rot)
		case rt == "": // the grant of the code: the refresh token the connection starts with
			rt = "rt"
		}
		f.rt = rt
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "at-" + r.PostForm.Get("grant_type"), "refresh_token": rt, "expires_in": 60})
	})
	f.srv = httptest.NewTLSServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

// OAUTH-01 (stored), OAUTH-06, OAUTH-07, OAUTH-08, OAUTH-09, OAUTH-10, OAUTH-11
func TestMCPOAuthCatalog(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	f := newFakeOAuthMCP(t)
	cat := &catalog.Service{Pool: pool, Box: box, Signer: jwt.NewSigner("https://nabu.test", key), HTTP: f.srv.Client(),
		PublicAPIURL: "https://nabu.test", WebURL: "https://nabu.test"}
	mode, yes := "personal", true
	item, err := cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "oauth-" + uuid.NewString()[:6], Source: &catalog.Source{Kind: "url", URL: f.srv.URL + "/mcp"},
		Mode: &mode, Published: &yes, PersonalAuth: &catalog.PersonalAuth{Kind: catalog.KindMCPOAuth, ClientID: "ignored"}})
	if err != nil {
		t.Fatal(err)
	}
	pa := item.PersonalAuth
	if pa == nil || pa.ClientID != "client-1" || pa.Issuer != f.srv.URL || pa.Resource != f.srv.URL+"/mcp" || pa.RegisteredAt == nil || pa.Error != nil || !item.Published {
		t.Fatalf("OAUTH-01: %+v", pa)
	}
	// a save without a new address keeps the registration
	title := "VK WorkSpace"
	if again, err := cat.Save(ctx, &item.ID, catalog.Input{Title: &title, PersonalAuth: &catalog.PersonalAuth{Kind: catalog.KindMCPOAuth}}); err != nil || again.PersonalAuth.ClientID != "client-1" {
		t.Fatalf("a second save: %+v %v", again, err)
	}

	// OAUTH-06: the connection names the resource and the code challenge
	uid := newUser(t, "oauth-"+uuid.NewString()[:6]+"@x.org")
	res, err := cat.Connect(ctx, uid, item.ID, "", false)
	if err != nil {
		t.Fatal(err)
	}
	// OAUTH-09, OAUTH-10: the return goes to the shared address, and the
	// server, like VK WorkSpace, accepts only a redirect_uri it registered.
	au, _ := url.Parse(res.AuthorizeURL)
	q := au.Query()
	if q.Get("client_id") != "client-1" || q.Get("code_challenge_method") != "S256" || q.Get("resource") != f.srv.URL+"/mcp" ||
		q.Get("redirect_uri") != "https://nabu.test/api/v1/oauth/mcp/callback" {
		t.Fatalf("OAUTH-06: %s", res.AuthorizeURL)
	}
	// OAUTH-11: a state of an MCP item does not complete the flow of a manual
	// OAuth item.
	manual, err := cat.Connect(ctx, uid, item.ID, "", false)
	if err != nil {
		t.Fatal(err)
	}
	manualURL, _ := url.Parse(manual.AuthorizeURL)
	if back := cat.Callback(ctx, item.ID, manualURL.Query().Get("state"), "code-1", ""); !strings.Contains(back, "oauth=invalid_state") {
		t.Fatalf("a state of the MCP flow completed the manual one: %s", back)
	}
	f.mu.Lock()
	calls := len(f.forms)
	f.mu.Unlock()
	if calls != 0 {
		t.Fatalf("OAUTH-11: the token endpoint was called for a state of another flow: %d", calls)
	}
	back := cat.CallbackMCP(ctx, q.Get("state"), "code-1", "")
	if !strings.Contains(back, "oauth=connected") {
		t.Fatalf("OAUTH-06: callback %s", back)
	}
	f.mu.Lock()
	form := f.forms[0]
	f.mu.Unlock()
	if form.Get("resource") != f.srv.URL+"/mcp" || form.Get("code_verifier") == "" || form.Get("client_id") != "client-1" ||
		form.Get("redirect_uri") != "https://nabu.test/api/v1/oauth/mcp/callback" {
		t.Fatalf("OAUTH-06: token request %v", form)
	}

	// OAUTH-07: an expired token is refreshed by the call
	if _, err := pool.Exec(ctx, `UPDATE user_connections SET expires_at = now() - interval '1 minute' WHERE user_id = $1 AND item_id = $2`, uid, item.ID); err != nil {
		t.Fatal(err)
	}
	cat.CheckMCP = func(context.Context, agent.MCPCheckRequest) (*agent.MCPCheckResponse, error) {
		return &agent.MCPCheckResponse{OK: true}, nil
	}
	if _, err := cat.Check(ctx, item.ID, "", uid); err != nil { // the check of a personal item uses the access of the administrator
		t.Fatal(err)
	}
	f.mu.Lock()
	refreshed := len(f.forms) == 2 && f.forms[1].Get("grant_type") == "refresh_token" && f.forms[1].Get("resource") == f.srv.URL+"/mcp"
	f.mu.Unlock()
	if !refreshed {
		t.Fatalf("OAUTH-07: forms %v", f.forms)
	}

	// OAUTH-08: the registration again drops the connections
	rr, err := cat.Reregister(ctx, item.ID)
	if err != nil {
		t.Fatal(err)
	}
	var left int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM user_connections WHERE item_id = $1`, item.ID).Scan(&left)
	if rr.ClientID != "client-2" || rr.DisconnectedUsers != 1 || left != 0 {
		t.Fatalf("OAUTH-08: %+v, connections left %d", rr, left)
	}
	if _, err := cat.Reregister(ctx, uuid.New()); err == nil {
		t.Fatal("re-registration of a missing item")
	}
}

// CAT-NODEV-01, CAT-NODEV-02 (FTR.NAB.ADM-0001 R13): the catalog has no mark «in development».
func TestCatalogNoInDevelopment(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	cat := &catalog.Service{Pool: pool, Box: box, Signer: jwt.NewSigner("https://nabu.test", key)}
	if err := cat.StarterCatalog(ctx); err != nil {
		t.Fatal(err)
	}
	var kind, url string
	var published bool
	if err := pool.QueryRow(ctx, `SELECT personal_auth->>'kind', source->>'url', published FROM catalog_items WHERE name = 'vk-workspace'`).Scan(&kind, &url, &published); err != nil {
		t.Fatal(err)
	}
	if kind != catalog.KindMCPOAuth || url != "https://ai.workspace.vk.ru/mcp" || published {
		t.Fatalf("CAT-NODEV-02: %s %s published=%v", kind, url, published)
	}
	// an item marked before the migration: the migration clears the mark and the item connects
	mode := "platform"
	it, err := cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "dev-" + uuid.NewString()[:6], Source: &catalog.Source{Kind: "url", URL: "https://x/mcp"},
		Mode: &mode, Published: ptr(true)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE catalog_items SET in_development = true WHERE id = $1`, it.ID); err != nil {
		t.Fatal(err)
	}
	up, err := migrations.FS.ReadFile("0021_catalog_no_in_development.sql")
	if err != nil {
		t.Fatal(err)
	}
	stmt := string(up)
	stmt = stmt[strings.Index(stmt, "-- +goose Up")+len("-- +goose Up") : strings.Index(stmt, "-- +goose Down")]
	if _, err := pool.Exec(ctx, stmt); err != nil {
		t.Fatal(err)
	}
	uid := newUser(t, "nodev-"+uuid.NewString()[:6]+"@x.org")
	if _, err := cat.Connect(ctx, uid, it.ID, "", false); err != nil {
		t.Fatalf("CAT-NODEV-01: %v", err)
	}
	items, _ := cat.ForUser(ctx, uid)
	for _, i := range items {
		if i.ID == it.ID && i.Status != "available" {
			t.Fatalf("CAT-NODEV-01: status %s", i.Status)
		}
	}
}
