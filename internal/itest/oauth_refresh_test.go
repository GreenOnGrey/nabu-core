//go:build integration

package itest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
)

// CAT-17, CAT-18 (FTR.NAB.CMN-0001 R11): a provider that did not answer is not a
// refused access — the connection keeps its state and the call answers
// «unavailable»; the refresh that succeeds clears a refusal; two calls of one
// expiring access ask the provider once.
func TestOAuthRefreshResilience(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	f := newFakeOAuthMCP(t)
	cat := &catalog.Service{Pool: pool, Box: box, Signer: jwt.NewSigner("https://nabu.test", key), HTTP: f.srv.Client(),
		PublicAPIURL: "https://nabu.test", WebURL: "https://nabu.test", InternalURL: "http://api:8081"}
	mode, yes := "personal", true
	item, err := cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "refresh-" + uuid.NewString()[:6],
		Source: &catalog.Source{Kind: "url", URL: f.srv.URL + "/mcp"}, Mode: &mode, Published: &yes,
		PersonalAuth: &catalog.PersonalAuth{Kind: catalog.KindMCPOAuth, ClientID: "ignored"}})
	if err != nil {
		t.Fatal(err)
	}
	uid := newUser(t, "refresh-"+uuid.NewString()[:6]+"@x.org")
	res, err := cat.Connect(ctx, uid, item.ID, "", false)
	if err != nil {
		t.Fatal(err)
	}
	au, _ := url.Parse(res.AuthorizeURL)
	if back := cat.CallbackMCP(ctx, au.Query().Get("state"), "code-1", ""); !strings.Contains(back, "oauth=connected") {
		t.Fatalf("the callback: %s", back)
	}
	cat.CheckMCP = func(context.Context, agent.MCPCheckRequest) (*agent.MCPCheckResponse, error) {
		return &agent.MCPCheckResponse{OK: true}, nil
	}
	// expire ages the stored access as well: an access of a minute that was stored a
	// moment ago waits for the gap before its renewal
	expire := func() {
		if _, err := pool.Exec(ctx, `UPDATE user_connections SET expires_at = now() - interval '1 minute', connected_at = now() - interval '1 hour'
			WHERE user_id = $1 AND item_id = $2`, uid, item.ID); err != nil {
			t.Fatal(err)
		}
	}
	refused := func() bool {
		var set bool
		if err := pool.QueryRow(ctx, `SELECT auth_error_at IS NOT NULL FROM user_connections WHERE user_id = $1 AND item_id = $2`,
			uid, item.ID).Scan(&set); err != nil {
			t.Fatal(err)
		}
		return set
	}

	// CAT-17: the provider did not answer — not a refusal of the user's access
	f.setToken(http.StatusInternalServerError, "")
	expire()
	if _, err := cat.Check(ctx, item.ID, "", uid); err == nil {
		t.Fatal("a provider that did not answer gave a pass to the check")
	} else if e, ok := apperr.As(err); !ok || e.Code != "access_unavailable" {
		t.Fatalf("a provider that did not answer gave %v", err)
	}
	// the proxy of the same call answers 503, so a collector retries the tick
	// instead of pausing the source as a refused access
	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			next.ServeHTTP(w, req.WithContext(httpx.WithPrincipal(req.Context(), &domain.Principal{UserID: uid})))
		})
	})
	cat.ProxyRoutes(r, func(context.Context, uuid.UUID) (string, bool) { return "refresh@x.org", true }, nil)
	srv := httptest.NewServer(r)
	defer srv.Close()
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/internal/v1/mcp-proxy/"+item.ID.String(), bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+cat.ProxyToken(uid, item.ID, "web", "", time.Hour))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("the proxy of a provider that did not answer: %d", resp.StatusCode)
	}
	if refused() {
		t.Fatal("a provider that did not answer marked the access as refused")
	}

	// CAT-18: the refresh that succeeds clears the refusal of the connection and
	// keeps the version of the credential — the session of an open conversation
	// stays
	version := func() int {
		var v int
		if err := pool.QueryRow(ctx, `SELECT credential_version FROM user_connections WHERE user_id = $1 AND item_id = $2`,
			uid, item.ID).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	f.setToken(0, "")
	if _, err := pool.Exec(ctx, `UPDATE user_connections SET auth_error_at = now() WHERE user_id = $1 AND item_id = $2`, uid, item.ID); err != nil {
		t.Fatal(err)
	}
	before := version()
	expire()
	if _, err := cat.Check(ctx, item.ID, "", uid); err != nil {
		t.Fatal(err)
	}
	if refused() {
		t.Fatal("a successful refresh did not clear the refusal")
	}
	if after := version(); after != before {
		t.Fatalf("a renewed access moved the credential version: %d → %d", before, after)
	}

	// a grant the provider revoked is a refusal: the user must connect again
	f.setToken(http.StatusBadRequest, "invalid_grant")
	expire()
	// the check itself may go on without the token: the state of the connection is
	// what the refusal changes
	_, _ = cat.Check(ctx, item.ID, "", uid)
	if !refused() {
		t.Fatal("a revoked grant did not mark the access as refused")
	}

	// CAT-19: two calls of one expiring access ask the provider once. The endpoint is
	// slow, so both calls are inside the renewal; it rotates the refresh token and
	// refuses a spent one — a caller that does not wait for the lock would be
	// refused as a grant the provider revoked.
	f.setToken(0, "")
	f.setDelay(200 * time.Millisecond)
	if _, err := pool.Exec(ctx, `UPDATE user_connections SET auth_error_at = NULL, expires_at = now() - interval '1 minute', connected_at = now() - interval '1 hour'
		WHERE user_id = $1 AND item_id = $2`, uid, item.ID); err != nil {
		t.Fatal(err)
	}
	refreshes := f.refreshes()
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := cat.Check(ctx, item.ID, "", uid)
			results <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("a concurrent check: %v", err)
		}
	}
	if n := f.refreshes() - refreshes; n != 1 {
		t.Fatalf("the access was renewed %d times", n)
	}
	if refused() {
		t.Fatal("a call that waited for the lock marked the renewed access as refused")
	}
}
