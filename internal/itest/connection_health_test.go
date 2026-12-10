//go:build integration

package itest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/catalog"
	"github.com/GreenOnGrey/nabu-core/internal/domain"
	"github.com/GreenOnGrey/nabu-core/internal/platform/crypto"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
)

// fakeHealthMCP is an MCP server whose answer the test switches: a working
// server, a refused access (401) or an unavailable server (500).
type fakeHealthMCP struct {
	mu       sync.Mutex
	status   int
	rpcError bool
}

func (f *fakeHealthMCP) set(status int) {
	f.mu.Lock()
	f.status = status
	f.mu.Unlock()
}

func (f *fakeHealthMCP) setRPCError(on bool) {
	f.mu.Lock()
	f.rpcError = on
	f.mu.Unlock()
}

func (f *fakeHealthMCP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	st, rpcError := f.status, f.rpcError
	f.mu.Unlock()
	if st != 0 {
		http.Error(w, http.StatusText(st), st)
		return
	}
	var req struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	w.Header().Set("Content-Type", "application/json")
	if rpcError {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID,
			"error": map[string]any{"code": -32603, "message": "the tools are not available yet"}})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"tools": []any{}}})
}

// CAT-12, CAT-13, CAT-14 (FTR.NAB.CMN-0001 R11, tech §9; FTR.NAB.CHAT-0002 tech §3.3):
// a refused personal access shows in Connections, an access issued again opens
// the session on the next turn, and a server that gave no tools asks for the
// session to open again.
func TestConnectionHealth(t *testing.T) {
	ctx := context.Background()
	box, _ := crypto.NewBox(key)
	srv := &fakeHealthMCP{}
	up := httptest.NewServer(srv)
	defer up.Close()
	cat := &catalog.Service{Pool: pool, Box: box, Signer: jwt.NewSigner("https://nabu.test", key), InternalURL: "http://api:8081"}
	mode, yes := "personal", true
	it, err := cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "health-" + uuid.NewString()[:6],
		Source: &catalog.Source{Kind: "url", URL: up.URL}, Mode: &mode, Published: &yes,
		PersonalAuth: &catalog.PersonalAuth{Kind: "token"}})
	if err != nil {
		t.Fatal(err)
	}
	uid := newUser(t, "health-"+uuid.NewString()[:6]+"@x.org")
	if _, err := cat.Connect(ctx, uid, it.ID, "token-1234", false); err != nil {
		t.Fatal(err)
	}

	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			next.ServeHTTP(w, req.WithContext(httpx.WithPrincipal(req.Context(), &domain.Principal{UserID: uid})))
		})
	})
	cat.ProxyRoutes(r, func(context.Context, uuid.UUID) (string, bool) { return "health@x.org", true }, nil)
	cat.Routes(r)
	api := httptest.NewServer(r)
	defer api.Close()
	tok := cat.ProxyToken(uid, it.ID, "web", "", time.Hour)
	rpc := func(method string) int {
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method})
		req, _ := http.NewRequest(http.MethodPost, api.URL+"/internal/v1/mcp-proxy/"+it.ID.String(), bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	session := func() *catalog.SessionMCP {
		sm, err := cat.ForSession(ctx, uid, "web", "", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return sm
	}
	userItem := func(id uuid.UUID) catalog.UserItem {
		resp, err := http.Get(api.URL + "/catalog")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			Items []catalog.UserItem `json:"items"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /catalog: %d %v", resp.StatusCode, err)
		}
		for _, u := range body.Items {
			if u.ID == id {
				return u
			}
		}
		t.Fatal("the item is not in the catalog")
		return catalog.UserItem{}
	}

	working := session().Fingerprint
	if fresh := userItem(it.ID); fresh.NeedsReconnect || fresh.AccessState != "no_expiry" {
		t.Fatalf("a fresh connection has access state %q, reconnect %v", fresh.AccessState, fresh.NeedsReconnect)
	}

	// CAT-12: the server refuses the access; the listing marks it, but the
	// session is not reopened — only an access issued again opens it
	srv.set(http.StatusUnauthorized)
	if code := rpc("tools/list"); code != http.StatusUnauthorized {
		t.Fatalf("a refused list: %d", code)
	}
	if refused := userItem(it.ID); !refused.NeedsReconnect || refused.AccessState != "reconnect" {
		t.Fatalf("a refused access has state %q, reconnect %v", refused.AccessState, refused.NeedsReconnect)
	}
	if session().Fingerprint != working {
		t.Fatal("a refused access changed the fingerprint of the session")
	}
	if !session().Retry {
		t.Fatal("a refused list did not ask for the session to open again")
	}

	// CAT-15: the expiry is shown while it has not passed; an expired access
	// keeps its state even though the legacy date is hidden.
	if _, err := pool.Exec(ctx, `UPDATE user_connections SET auth_error_at = NULL, expires_at = now() + interval '1 hour' WHERE user_id = $1 AND item_id = $2`, uid, it.ID); err != nil {
		t.Fatal(err)
	}
	if live := userItem(it.ID); live.ExpiresAt == nil || live.AccessState != "valid" {
		t.Fatalf("a live access has expiry %v and state %q", live.ExpiresAt, live.AccessState)
	}
	if _, err := pool.Exec(ctx, `UPDATE user_connections SET expires_at = now() - interval '1 hour' WHERE user_id = $1 AND item_id = $2`, uid, it.ID); err != nil {
		t.Fatal(err)
	}
	if expired := userItem(it.ID); expired.ExpiresAt != nil || expired.AccessState != "expired" {
		t.Fatalf("an expired access has expiry %v and state %q", expired.ExpiresAt, expired.AccessState)
	}

	// CAT-12, CAT-13: the user connects the item again — the refusal is cleared
	// and the version opens the session with the new access
	if _, err := cat.Connect(ctx, uid, it.ID, "token-5678", false); err != nil {
		t.Fatal(err)
	}
	if renewed := userItem(it.ID); renewed.NeedsReconnect || renewed.AccessState != "no_expiry" {
		t.Fatalf("a new access has state %q, reconnect %v", renewed.AccessState, renewed.NeedsReconnect)
	}
	if again := session().Fingerprint; again == working {
		t.Fatal("the fingerprint did not change after the access was issued again")
	}

	// CAT-15: shared and disconnected items have no personal access state.
	platformMode := "platform"
	shared, err := cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "shared-" + uuid.NewString()[:6],
		Source: &catalog.Source{Kind: "url", URL: up.URL}, Mode: &platformMode, Published: &yes})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.Connect(ctx, uid, shared.ID, "", false); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE user_connections SET expires_at = now() + interval '1 hour', auth_error_at = now() WHERE user_id = $1 AND item_id = $2`, uid, shared.ID); err != nil {
		t.Fatal(err)
	}
	if got := userItem(shared.ID); got.AccessState != "none" || got.ExpiresAt != nil || got.NeedsReconnect {
		t.Fatalf("shared access has state %q, expiry %v, reconnect %v", got.AccessState, got.ExpiresAt, got.NeedsReconnect)
	}
	disconnected, err := cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "disconnected-" + uuid.NewString()[:6],
		Source: &catalog.Source{Kind: "url", URL: up.URL}, Mode: &mode, Published: &yes,
		PersonalAuth: &catalog.PersonalAuth{Kind: "token"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := userItem(disconnected.ID); got.AccessState != "none" {
		t.Fatalf("disconnected access has state %q", got.AccessState)
	}

	// CAT-14: a server that gave no tools asks for the session to open again;
	// a listed server does not
	srv.set(0)
	if code := rpc("tools/list"); code != http.StatusOK {
		t.Fatalf("a listed server: %d", code)
	}
	if session().Retry {
		t.Fatal("a listed server asks for a retry")
	}
	srv.set(http.StatusInternalServerError)
	if code := rpc("tools/list"); code != http.StatusInternalServerError {
		t.Fatalf("an unavailable list: %d", code)
	}
	if !session().Retry {
		t.Fatal("a failed list did not mark the item")
	}
	srv.set(0)
	if code := rpc("tools/list"); code != http.StatusOK {
		t.Fatalf("a listed server: %d", code)
	}
	if session().Retry {
		t.Fatal("a listed server still asks for a retry")
	}

	// CAT-14: an error inside the answer of the list marks the server as well
	srv.setRPCError(true)
	if code := rpc("tools/list"); code != http.StatusOK {
		t.Fatalf("a list with a JSON-RPC error: %d", code)
	}
	if !session().Retry {
		t.Fatal("a JSON-RPC error of the list did not mark the item")
	}
	srv.setRPCError(false)
	if code := rpc("tools/list"); code != http.StatusOK {
		t.Fatalf("a listed server: %d", code)
	}
	if session().Retry {
		t.Fatal("a listed server still asks for a retry after a JSON-RPC error")
	}
}

// CAT-14 (FTR.NAB.CMN-0001 tech §9): a session whose server failed to list its
// tools opens again on the next turn, once, then after a pause.
func TestSessionMCPRetry(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	uid := newUser(t, "retry-"+uuid.NewString()[:6]+"@x.org")
	main, _ := r.api.Store.Main(ctx, uid)
	mode, yes := "personal", true
	it, err := r.cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "retry-" + uuid.NewString()[:6],
		Source: &catalog.Source{Kind: "url", URL: "http://mcp.invalid"}, Mode: &mode, Published: &yes,
		PersonalAuth: &catalog.PersonalAuth{Kind: "token"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.cat.Connect(ctx, uid, it.ID, "token-1234", false); err != nil {
		t.Fatal(err)
	}
	say := func(text string) {
		if _, err := r.api.Post(ctx, uid, nil, text, domain.ChannelWeb, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
		r.drain()
	}

	say("раз")
	if len(r.op.opened) != 1 {
		t.Fatalf("opened %d sessions", len(r.op.opened))
	}
	// the server gave no tools at its next open
	if _, err := pool.Exec(ctx, `UPDATE catalog_items SET list_error_at = now() WHERE id = $1`, it.ID); err != nil {
		t.Fatal(err)
	}
	say("два")
	if len(r.op.opened) != 2 {
		t.Fatalf("the session did not open again after a failed list: %d", len(r.op.opened))
	}
	var retryAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT mcp_retry_at FROM harness_sessions WHERE conversation_id = $1 AND closed_at IS NULL`, main.ID).Scan(&retryAt); err != nil {
		t.Fatal(err)
	}
	if retryAt == nil {
		t.Fatal("the open of the retry did not record its time")
	}
	say("три")
	if len(r.op.opened) != 2 {
		t.Fatalf("the session opened again inside the pause: %d", len(r.op.opened))
	}
	// the pause is over: the session opens again
	if _, err := pool.Exec(ctx, `UPDATE harness_sessions SET mcp_retry_at = now() - interval '6 minutes' WHERE conversation_id = $1 AND closed_at IS NULL`, main.ID); err != nil {
		t.Fatal(err)
	}
	say("четыре")
	if len(r.op.opened) != 3 {
		t.Fatalf("the session did not open again after the pause: %d", len(r.op.opened))
	}
	// the server lists its tools again: no retry waits
	if _, err := pool.Exec(ctx, `UPDATE catalog_items SET list_error_at = NULL WHERE id = $1`, it.ID); err != nil {
		t.Fatal(err)
	}
	say("пять")
	if len(r.op.opened) != 3 {
		t.Fatalf("a healthy server reopened the session: %d", len(r.op.opened))
	}
}

// CAT-13 (FTR.NAB.CMN-0001 R11, FTR.NAB.CHAT-0002 tech §3.3): an access that
// was refused opens the session again, and a connection made by the user opens
// it with the new access on the next turn — the context comes from the snapshot.
func TestSessionMCPReconnect(t *testing.T) {
	ctx := context.Background()
	r := newChatRig(t)
	uid := newUser(t, "reconnect-"+uuid.NewString()[:6]+"@x.org")
	mode, yes := "personal", true
	it, err := r.cat.Save(ctx, nil, catalog.Input{Type: "mcp", Name: "reconnect-" + uuid.NewString()[:6],
		Source: &catalog.Source{Kind: "url", URL: "http://mcp.invalid"}, Mode: &mode, Published: &yes,
		PersonalAuth: &catalog.PersonalAuth{Kind: "token"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.cat.Connect(ctx, uid, it.ID, "token-1234", false); err != nil {
		t.Fatal(err)
	}
	say := func(text string) {
		if _, err := r.api.Post(ctx, uid, nil, text, domain.ChannelWeb, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
		r.drain()
	}

	say("раз")
	if len(r.op.opened) != 1 {
		t.Fatalf("opened %d sessions", len(r.op.opened))
	}
	// a refused access shows in Connections but does not reopen the session:
	// there is nothing new to list
	if _, err := pool.Exec(ctx, `UPDATE user_connections SET auth_error_at = now() WHERE user_id = $1 AND item_id = $2`, uid, it.ID); err != nil {
		t.Fatal(err)
	}
	say("два")
	if len(r.op.opened) != 1 {
		t.Fatalf("a refused access reopened the session: %d", len(r.op.opened))
	}
	// the user connects the item again: the version grows and the next turn opens the session
	if _, err := r.cat.Connect(ctx, uid, it.ID, "token-5678", false); err != nil {
		t.Fatal(err)
	}
	say("три")
	if len(r.op.opened) != 2 {
		t.Fatalf("the session did not open with the new access: %d", len(r.op.opened))
	}
	for i, req := range r.op.opened[1:] {
		if len(req.Snapshot) == 0 {
			t.Fatalf("the session %d lost its context: no snapshot", i+2)
		}
	}
}
