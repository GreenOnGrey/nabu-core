package catalog

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
	"github.com/GreenOnGrey/nabu-core/internal/platform/metrics"
)

// DelegationHeader is the header with the email Nabu acts for.
const DelegationHeader = "Nabu-On-Behalf-Of"

// UserEmail loads the email of a user (delegation to products); false — the
// user may not use the agent (blocked, archived).
type UserEmail func(ctx context.Context, uid uuid.UUID) (email string, allowed bool)

// Hold keeps a call of a tool that changes data in a conversation whose
// writes require confirmation (FTR.NAB.CMN-0002 R9, tech §6); held — the
// answer to the agent.
type Hold func(ctx context.Context, conv, uid uuid.UUID, item uuid.UUID, server, tool string, args json.RawMessage) (answer string, held bool)

// ProxyRoutes mounts /internal/v1/mcp-proxy/{item}: the MCP servers of the
// catalog as sessions see them. The proxy checks the session token, adds the
// user's or the platform credentials and filters tools of read-only items.
func (s *Service) ProxyRoutes(r chi.Router, userEmail UserEmail, hold Hold) {
	s.SetUserEmail(userEmail)
	r.HandleFunc("/internal/v1/mcp-proxy/{item}", func(w http.ResponseWriter, r *http.Request) {
		s.proxy(w, r, hold)
	})
}

// SetUserEmail tells the catalog how to find the email of a user and whether
// the user may use the agent: the worker calls sources without the proxy
// routes (FTR.NAB.CMN-0003 arch §3.1).
func (s *Service) SetUserEmail(fn UserEmail) { s.userEmail = fn }

// delegationHeaders sign a Nabu JWT for the product of a delegation item and
// name the user (R23: the product checks the signature by Nabu's JWKS). In a
// turn of the agent the JWT names its topic and the channel of the message
// that began it (FTR.NAB.CHAT-0002 R6, R7).
func (s *Service) delegationHeaders(ctx context.Context, it *Item, email string) map[string]string {
	aud := it.PersonalAuth.Audience
	if aud == "" {
		aud = it.Name
	}
	c := jwt.Claims{Audience: aud, Subject: "nabu", Email: email}
	turn := "no"
	if t, ok := ctx.Value(turnKey{}).(turnContext); ok && t.conversation != "" {
		c.Conversation, c.Channel, turn = t.conversation, t.channel, "yes"
	}
	metrics.ProductMCPCalls.WithLabelValues(it.Name, turn).Inc()
	return map[string]string{
		"Authorization":  "Bearer " + s.Signer.Issue(c, 10*time.Minute),
		DelegationHeader: email,
	}
}

type turnKey struct{}

type turnContext struct{ conversation, channel string }

// withTurn carries the topic of a turn and the channel of its message to the
// delegated calls of the request (FTR.NAB.CHAT-0002 arch §5).
func withTurn(ctx context.Context, conversation, channel string) context.Context {
	return context.WithValue(ctx, turnKey{}, turnContext{conversation, channel})
}

// callGranted checks a call against the access of the user of the token or,
// for a group agent, of its owner as it is now (FTR.NAB.CMN-0007 R10, R12):
// a group agent whose owner lost the item loses it at once too. A service
// agent (channel "run") has the items of its configuration, groups aside
// (R12, RES-14).
func (s *Service) callGranted(ctx context.Context, uid uuid.UUID, ch string, item uuid.UUID) bool {
	switch {
	case uid != uuid.Nil:
		return s.Access.ItemGranted(ctx, uid, item)
	case ch == "run":
		return true
	}
	gid, err := uuid.Parse(strings.TrimPrefix(ch, "group:"))
	if !strings.HasPrefix(ch, "group:") || err != nil {
		return false
	}
	var owner *uuid.UUID
	if err := s.Pool.QueryRow(ctx, `SELECT owner_id FROM group_agents WHERE id = $1`, gid).Scan(&owner); err != nil {
		return false
	}
	if owner == nil {
		return s.Access.ItemGranted(ctx, uuid.Nil, item) // "All users"
	}
	return s.Access.ItemGranted(ctx, *owner, item)
}

func rpcError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": nil, "error": map[string]any{"code": -32001, "message": msg}})
}

type proxyErr struct {
	status int
	msg    string
}

// itemHeaders are the credentials of a call: platform ones, or the personal
// access of the user (delegation, OAuth or a token).
func (s *Service) itemHeaders(ctx context.Context, it *Item, uid uuid.UUID) (map[string]string, *proxyErr) {
	var platEnc []byte
	_ = s.Pool.QueryRow(ctx, `SELECT platform_auth_enc FROM catalog_items WHERE id = $1`, it.ID).Scan(&platEnc)
	email := func() (string, bool) {
		if s.userEmail == nil {
			return "", false
		}
		return s.userEmail(ctx, uid)
	}
	switch {
	case it.Mode != nil && *it.Mode == "platform":
		h, err := s.platformHeaders(platEnc)
		if err != nil {
			return nil, &proxyErr{http.StatusBadGateway, "platform credentials unreadable"}
		}
		if uid != uuid.Nil {
			if _, ok := email(); !ok {
				return nil, &proxyErr{http.StatusForbidden, "user_blocked"}
			}
			if !s.connected(ctx, uid, it.ID) {
				return nil, &proxyErr{http.StatusForbidden, "the item is not connected"}
			}
		}
		return h, nil
	case uid == uuid.Nil:
		return nil, &proxyErr{http.StatusForbidden, "personal servers need a user"}
	}
	mail, ok := email()
	if !ok {
		return nil, &proxyErr{http.StatusForbidden, "user_blocked"}
	}
	if !s.connected(ctx, uid, it.ID) {
		return nil, &proxyErr{http.StatusForbidden, "the access was revoked"} // CAT-03
	}
	pa := it.PersonalAuth
	if pa.Kind == "delegation" {
		return s.delegationHeaders(ctx, it, mail), nil
	}
	tok, err := s.userToken(ctx, uid, it)
	if err != nil {
		// FTR.NAB.CMN-0001 R11: the user sees «reconnect required» when the provider
		// refused the grant; a provider that did not answer is not a refusal and the
		// state of the connection stays
		switch {
		case accessUnavailable(err):
			return nil, &proxyErr{http.StatusServiceUnavailable, "the personal access could not be renewed: the provider of the access did not answer; try again"}
		case accessRefused(err):
			s.recordAuthError(ctx, uid, it.ID)
			return nil, &proxyErr{http.StatusUnauthorized, "the personal access is missing or expired; connect the item again in Connections"}
		default:
			return nil, &proxyErr{http.StatusBadGateway, "the personal access is unreadable"}
		}
	}
	return pa.tokenHeaders(tok), nil
}

// tokenHeaders place a personal token: Authorization: Bearer <token> by default.
func (pa *PersonalAuth) tokenHeaders(tok string) map[string]string {
	h, prefix := pa.Header, pa.Prefix
	if h == "" {
		h, prefix = "Authorization", "Bearer "
	}
	return map[string]string{h: prefix + tok}
}

// CallTool executes a confirmed call with the current credentials of the
// user (tech §6: :approve). File arguments are replaced at the moment of the
// call, not when the call waits for the confirmation (FIL-10).
func (s *Service) CallTool(ctx context.Context, uid, itemID uuid.UUID, tool string, args json.RawMessage) (string, bool, error) {
	it, err := s.Get(ctx, itemID)
	if err != nil {
		return "", true, err
	}
	if !it.Published {
		return "", true, ErrUnavailable()
	}
	if !it.allowed(tool) {
		observe(it, tool, "denied", 0)
		return refusal(it, tool), true, nil
	}
	headers, perr := s.itemHeaders(ctx, it, uid)
	if perr != nil {
		observe(it, tool, "auth", 0)
		return perr.msg, true, nil
	}
	args, fr := s.rewriteFileArgs(ctx, it, uid, tool, args)
	if fr != nil {
		observe(it, tool, fr.result, 0)
		return fr.text, true, nil
	}
	// FTR.NAB.CHAT-0003 R10: the path and the file are checked at the moment of the call
	args, plans, fr := s.rewriteResultArgs(ctx, it, uid, tool, args)
	if fr != nil {
		observe(it, tool, fr.result, 0)
		return fr.text, true, nil
	}
	start := time.Now()
	text, isErr, err := mcp.CallTool(ctx, it.Source.URL, headers, tool, args)
	if len(plans) > 0 {
		note, fr := s.finishResults(ctx, uid, plans, isErr || err != nil)
		if fr != nil {
			observe(it, tool, fr.result, time.Since(start))
			return fr.text, true, nil
		}
		if note != "" {
			text = strings.TrimSpace(text + "\n" + note)
		}
	}
	observe(it, tool, callResult(statusOf(err), isErr, err), time.Since(start))
	return text, isErr, err
}

// refusal is the answer to a call of a tool the agent may not use.
func refusal(it *Item, tool string) string {
	if it.AllowedTools == nil && it.ReadOnly {
		return readOnlyRefusal(tool)
	}
	return deniedRefusal(tool)
}

// callResult is the result label of a call (arch §4.3): a server that refused
// the credentials (401, 403) is "auth", other failures to reach it —
// "transport_error".
func callResult(status int, isErr bool, err error) string {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return "auth"
	case err != nil || status >= 300:
		return "transport_error"
	case isErr:
		return "tool_error"
	}
	return "ok"
}

// callerKind is the label of the caller of a refused unpublished item
// (FTR.NAB.CHAT-0005 R32, OBS-02).
func callerKind(c jwt.Claims) string {
	switch {
	case c.Channel == "run":
		return "service"
	case strings.HasPrefix(c.Channel, "group:"):
		return "group"
	case strings.HasPrefix(c.Channel, "client:"):
		return "client"
	}
	return "user"
}

// withCallMeta adds result._meta["nabu/call"] to the answer of a tools/call:
// the classified code and the duration for the audit of the engine
// (FTR.NAB.CHAT-0005 R3, tech §«Движок, прокси и доступ»).
func withCallMeta(raw []byte, code string, d time.Duration) []byte {
	meta := map[string]any{"code": code, "durationMs": d.Milliseconds()}
	var msg map[string]json.RawMessage
	if json.Unmarshal(raw, &msg) != nil || msg["result"] == nil {
		return raw
	}
	var result map[string]json.RawMessage
	if json.Unmarshal(msg["result"], &result) != nil {
		return raw
	}
	var old map[string]any
	_ = json.Unmarshal(result["_meta"], &old)
	if old == nil {
		old = map[string]any{}
	}
	b, _ := json.Marshal(meta)
	old["nabu/call"] = json.RawMessage(b)
	result["_meta"], _ = json.Marshal(old)
	msg["result"], _ = json.Marshal(result)
	out, err := json.Marshal(msg)
	if err != nil {
		return raw
	}
	return out
}

// withCallResult makes the answer of a call carry result._meta["nabu/call"]
// even when the upstream server answered with an HTTP error or a body without
// a JSON-RPC result: a 401/403 becomes a tool error with the code auth, not a
// transport failure (FTR.NAB.CHAT-0005 R3, ATR-02).
func withCallResult(raw, id []byte, code string, d time.Duration) []byte {
	var msg map[string]json.RawMessage
	if json.Unmarshal(raw, &msg) == nil && msg["result"] != nil {
		return withCallMeta(raw, code, d)
	}
	text := strings.TrimSpace(string(raw))
	var errMsg struct {
		Error struct {
			Message string `json:"message"`
			Code    any    `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &errMsg) == nil && errMsg.Error.Message != "" {
		text = errMsg.Error.Message
	}
	if text == "" {
		text = code
	}
	result := map[string]any{
		"isError": code != "ok",
		"content": []map[string]string{{"type": "text", "text": text}},
		"_meta":   map[string]any{"nabu/call": map[string]any{"code": code, "durationMs": d.Milliseconds()}},
	}
	if len(id) == 0 {
		id = []byte("null")
	}
	out, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "result": result})
	if err != nil {
		return raw
	}
	return out
}

// callMetaCode reports whether the answer carries _meta["nabu/call"].
func hasCallMeta(raw []byte) bool {
	return bytes.Contains(raw, []byte(`"nabu/call"`))
}

// statusOf finds the HTTP status in an error of mcp.CallTool ("…: HTTP 401").
func statusOf(err error) int {
	if err == nil {
		return 0
	}
	if i := strings.LastIndex(err.Error(), "HTTP "); i >= 0 {
		var n int
		if _, e := fmt.Sscanf(err.Error()[i:], "HTTP %d", &n); e == nil {
			return n
		}
	}
	return 0
}

// observe counts a call of a tool (FTR.NAB.CMN-0006 R15, OBS-01).
func observe(it *Item, tool, result string, d time.Duration) {
	name := it.metricTool(tool)
	metrics.MCPProxyCalls.WithLabelValues(it.Name, name, result).Inc()
	if d > 0 {
		metrics.MCPProxyCallSeconds.WithLabelValues(it.Name, name).Observe(d.Seconds())
	}
}

// setUpstreamHeaders passes the headers of the MCP protocol of the call to the server of the item and adds the
// access of the item.
func setUpstreamHeaders(up, r *http.Request, headers map[string]string) {
	for _, h := range []string{"Content-Type", "Accept", "Mcp-Session-Id", "Mcp-Protocol-Version", "Last-Event-Id"} {
		if v := r.Header.Get(h); v != "" {
			up.Header.Set(h, v)
		}
	}
	for k, v := range headers {
		up.Header.Set(k, v)
	}
}

// copyAnswerHeaders passes the headers of the answer of the server that the client of the MCP protocol reads.
func copyAnswerHeaders(w http.ResponseWriter, h http.Header) {
	for _, k := range []string{"Content-Type", "Mcp-Session-Id", "Cache-Control"} {
		if v := h.Get(k); v != "" {
			w.Header().Set(k, v)
		}
	}
}

// toolError answers a tools/call with a result the agent reads as an error
// of the tool.
func toolError(w http.ResponseWriter, id json.RawMessage, text string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{
		"isError": true, "content": []map[string]string{{"type": "text", "text": text}}}})
}

func (s *Service) proxy(w http.ResponseWriter, r *http.Request, hold Hold) {
	// the streamable HTTP transport of MCP is POST; a client that probes with GET asks for a stream we do not
	// serve, and the answer is 405 — not the 403 of the access check of a call it cannot make (FTR.NAB.CMN-0001
	// tech, decision 11)
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	itemID, err := uuid.Parse(chi.URLParam(r, "item"))
	if err != nil {
		http.NotFound(w, r)
		return
	}
	c, err := s.Signer.Verify(httpx.Bearer(r), jwt.AudMCP)
	if err != nil || c.Subject != "proxy:"+itemID.String() {
		rpcError(w, http.StatusUnauthorized, "invalid token")
		return
	}
	it, err := s.Get(r.Context(), itemID)
	if err != nil || !it.Published {
		metrics.CatalogUsagePublishBlocked.WithLabelValues(callerKind(c)).Inc() // FTR.NAB.CHAT-0005 R32, OBS-02
		msg := "catalog_item_unavailable: the item is unavailable"
		if it != nil && it.Name != "" {
			msg = "catalog_item_unavailable: the item " + it.Name + " was unpublished or is unavailable"
		}
		rpcError(w, http.StatusConflict, msg) // CAT-08, ACT-18
		return
	}
	uid, _ := uuid.Parse(c.User)
	// FTR.NAB.CMN-0007 R10, RES-08: the access is checked on every call, so a
	// taken access closes the tools of a running turn at once
	if s.Access != nil && !s.callGranted(r.Context(), uid, c.Channel, itemID) {
		rpcError(w, http.StatusForbidden, "access_denied_item: the item is no longer granted to you")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		rpcError(w, http.StatusBadRequest, "read error")
		return
	}
	var call struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		} `json:"params"`
	}
	_ = json.Unmarshal(body, &call)
	isCall := call.Method == "tools/call"
	ctx := r.Context()
	// FTR.NAB.CHAT-0002 R6: the topic comes from the token of the session,
	// the channel from the stored messages — never from the call
	if conv, err := uuid.Parse(c.Conversation); err == nil && s.ChannelOf != nil {
		ctx = withTurn(ctx, conv.String(), s.ChannelOf(ctx, conv))
	}
	headers, perr := s.itemHeaders(ctx, it, uid)
	if perr != nil {
		if isCall {
			observe(it, call.Params.Name, "auth", 0)
		}
		rpcError(w, perr.status, perr.msg)
		return
	}
	// the tools the administrator allowed come first: a refused call is never
	// held for a confirmation (CAT-02)
	if isCall && !it.allowed(call.Params.Name) {
		observe(it, call.Params.Name, "denied", 0)
		toolError(w, call.ID, refusal(it, call.Params.Name))
		return
	}
	// FTR.NAB.CMN-0003 tech §6.4: a run of the collector of communications
	// reaches only the item of its batch, only the read tools of the adapter
	// and only the threads of the batch.
	var only []string
	var run uuid.UUID
	if c.HasScope(mcp.ScopeMemoryRun) {
		run, _ = uuid.Parse(c.Run)
		if s.MemoryRun == nil {
			rpcError(w, http.StatusForbidden, "collector runs are not enabled")
			return
		}
		tools, reason := s.MemoryRun(r.Context(), uid, run, it.ID, call.Method, call.Params.Name, call.Params.Arguments)
		if reason != "" {
			if !isCall {
				rpcError(w, http.StatusForbidden, reason)
				return
			}
			toolError(w, call.ID, reason)
			return
		}
		only = tools
	}
	conv, _ := uuid.Parse(c.Conversation)
	// FTR.NAB.CHAT-0003 R25: a tool that only writes a new file of the space needs no confirmation
	writesOnlySpace := it.spaceOnly(call.Params.Name) && !overwriteRequested(call.Params.Arguments)
	if hold != nil && conv != uuid.Nil && uid != uuid.Nil && isCall && !s.readOnlyTool(it, call.Params.Name) && !writesOnlySpace {
		// R9: in a mail topic a call that changes data waits for the user (ML-17, ML-20)
		if answer, held := hold(r.Context(), conv, uid, it.ID, it.Name, call.Params.Name, call.Params.Arguments); held {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": call.ID, "result": map[string]any{
				"isError": false, "content": []map[string]string{{"type": "text", "text": answer}}}})
			return
		}
	}
	if isCall && len(it.fileArgsOf(call.Params.Name)) > 0 {
		args, fr := s.rewriteFileArgs(r.Context(), it, uid, call.Params.Name, call.Params.Arguments)
		if fr != nil {
			observe(it, call.Params.Name, fr.result, 0)
			toolError(w, call.ID, fr.text)
			return
		}
		body = withArguments(body, args)
	}
	var plans []resultPlan
	// a run of the collector has no space to put a result into (FTR.NAB.CMN-0003 arch §3.3): its calls go as they are
	if isCall && run == uuid.Nil && len(it.resultArgsOf(call.Params.Name)) > 0 {
		var fr *fileRefusal
		var args json.RawMessage
		args, plans, fr = s.rewriteResultArgs(r.Context(), it, uid, call.Params.Name, mustArgs(body))
		if fr != nil {
			observe(it, call.Params.Name, fr.result, 0)
			toolError(w, call.ID, fr.text)
			return
		}
		body = withArguments(body, args)
	}
	if isCall && run != uuid.Nil {
		// the token of the run lives as long as the run plus a minute (tech §6.4): the run ends a minute earlier
		s.memoryRunCall(w, r, it, headers, body, call.ID, call.Params.Name, call.Params.Arguments, uid, run,
			time.Unix(c.ExpiresAt, 0).Add(-time.Minute))
		return
	}
	up, err := http.NewRequestWithContext(r.Context(), r.Method, it.Source.URL, bytes.NewReader(body))
	if err != nil {
		rpcError(w, http.StatusBadGateway, err.Error())
		return
	}
	setUpstreamHeaders(up, r, headers)
	start := time.Now()
	resp, err := http.DefaultClient.Do(up)
	if err != nil {
		slog.WarnContext(r.Context(), "mcp proxy", "item", it.Name, "err", err)
		if sessionOpen(call.Method) {
			// FTR.NAB.CMN-0001 tech §9: the session opens again and asks for the tools
			s.recordListError(ctx, it.ID)
		}
		if isCall {
			observe(it, call.Params.Name, "transport_error", time.Since(start))
		}
		if len(plans) > 0 {
			s.discard(r.Context(), plans)
		}
		rpcError(w, http.StatusBadGateway, "the MCP server is unreachable")
		return
	}
	defer resp.Body.Close()
	s.recordAnswer(ctx, it, uid, call.Method, resp.StatusCode, isCall)
	if len(plans) > 0 {
		// the answer is read whole: the result is moved before the agent learns of it (tech §4.4)
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		copyAnswerHeaders(w, resp.Header)
		var seen resultSniffer
		seen.write(raw)
		failed := seen.isError() || resp.StatusCode >= 300
		note, fr := s.finishResults(r.Context(), uid, plans, failed)
		result := callResult(resp.StatusCode, seen.isError(), nil)
		if fr != nil {
			result = fr.result
		}
		elapsed := time.Since(start)
		observe(it, call.Params.Name, result, elapsed)
		out := withCallMeta(withResultNote(raw, note, fr), result, elapsed)
		status := resp.StatusCode
		if !hasCallMeta(out) || (failed && (status == http.StatusUnauthorized || status == http.StatusForbidden || status >= 300)) {
			if failed || !hasCallMeta(out) {
				out = withCallResult(raw, call.ID, result, elapsed)
				w.Header().Set("Content-Type", "application/json")
				if status == http.StatusUnauthorized || status == http.StatusForbidden || status >= 300 {
					status = http.StatusOK
				}
			}
		}
		w.WriteHeader(status)
		_, _ = w.Write(out)
		return
	}
	copyAnswerHeaders(w, resp.Header)
	filter := call.Method == "tools/list" && (it.AllowedTools != nil || it.ReadOnly || only != nil || len(it.FileArgs) > 0 || len(it.ResultArgs) > 0)
	filterTools := func(raw []byte) []byte { return filterToolsList(raw, it, only) }
	if !filter {
		if call.Method == "tools/list" {
			// a list that answers a JSON-RPC error leaves the session without
			// tools, as a failed open does (FTR.NAB.CMN-0001 tech §9)
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
			s.recordListAnswer(ctx, it.ID, raw)
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(raw)
			return
		}
		if isCall {
			// FTR.NAB.CHAT-0005 R3: the answer of a call carries the code and the duration of
			// the call in result._meta["nabu/call"] — the only source of the audit.
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
			var seen resultSniffer
			seen.write(raw)
			code := callResult(resp.StatusCode, seen.isError(), nil)
			elapsed := time.Since(start)
			observe(it, call.Params.Name, code, elapsed)
			out := withCallMeta(raw, code, elapsed)
			status := resp.StatusCode
			if !hasCallMeta(out) || resp.StatusCode >= 300 {
				out = withCallResult(raw, call.ID, code, elapsed)
				w.Header().Set("Content-Type", "application/json")
				if code == "auth" || code == "transport_error" {
					status = http.StatusOK
				}
			}
			w.WriteHeader(status)
			_, _ = w.Write(out)
			return
		}
		// not a call: streamed through
		w.WriteHeader(resp.StatusCode)
		fl, _ := w.(http.Flusher)
		buf := make([]byte, 32<<10)
		for {
			n, err := resp.Body.Read(buf)
			if n > 0 {
				_, _ = w.Write(buf[:n])
				if fl != nil {
					fl.Flush()
				}
			}
			if err != nil {
				break
			}
		}
		return
	}
	w.WriteHeader(resp.StatusCode)
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(nil, 8<<20)
		for sc.Scan() {
			line := sc.Text()
			if data, ok := strings.CutPrefix(line, "data:"); ok {
				line = "data: " + string(filterTools([]byte(strings.TrimSpace(data))))
			}
			_, _ = io.WriteString(w, line+"\n")
		}
		return
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if call.Method == "tools/list" {
		s.recordListAnswer(ctx, it.ID, raw)
	}
	_, _ = w.Write(filterTools(raw))
}

// mustArgs is params.arguments of a JSON-RPC message.
func mustArgs(body []byte) []byte {
	var msg struct {
		Params struct {
			Arguments json.RawMessage `json:"arguments"`
		} `json:"params"`
	}
	_ = json.Unmarshal(body, &msg)
	b, _ := json.Marshal(msg.Params.Arguments)
	return b
}

// withArguments replaces params.arguments of a JSON-RPC message.
func withArguments(body []byte, args json.RawMessage) []byte {
	var msg map[string]json.RawMessage
	if json.Unmarshal(body, &msg) != nil {
		return body
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(msg["params"], &params) != nil {
		return body
	}
	params["arguments"] = args
	msg["params"], _ = json.Marshal(params)
	out, _ := json.Marshal(msg)
	return out
}

// resultSniffer keeps the tail of an answer to find "isError": true in the
// result of a call, plain JSON or the last event of a stream.
type resultSniffer struct{ tail []byte }

func (r *resultSniffer) write(p []byte) {
	r.tail = append(r.tail, p...)
	if len(r.tail) > 64<<10 {
		r.tail = r.tail[len(r.tail)-64<<10:]
	}
}

func (r *resultSniffer) isError() bool {
	t := string(r.tail)
	if i := strings.LastIndex(t, "data:"); i >= 0 {
		t = t[i+len("data:"):]
	}
	var msg struct {
		Error  json.RawMessage `json:"error"`
		Result struct {
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if json.Unmarshal([]byte(strings.TrimSpace(t)), &msg) != nil {
		return strings.Contains(t, `"isError":true`) || strings.Contains(t, `"isError": true`)
	}
	return msg.Result.IsError || len(msg.Error) > 0
}

func (s *Service) connected(ctx context.Context, uid, item uuid.UUID) bool {
	var n int
	_ = s.Pool.QueryRow(ctx, `SELECT count(*) FROM user_connections WHERE user_id = $1 AND item_id = $2`, uid, item).Scan(&n)
	return n > 0
}

func readOnlyRefusal(tool string) string {
	return "The tool " + tool + " changes data; this server is read-only in Nabu."
}

// readOnlyTool reports whether the tool is marked read-only in the stored
// list of the item's tools (the administrator's check).
func (s *Service) readOnlyTool(it *Item, name string) bool {
	t, ok := it.tool(name)
	return ok && t.ReadOnly
}

// ErrSourceAccess reports that the personal access of the user to the server
// was revoked, expired or refused (FTR.NAB.CMN-0003 R17).
var ErrSourceAccess = errors.New("no access to the source")

// ErrSourceRateLimited: the server of the source answered HTTP 429 (FTR.NAB.ADM-0001 tech §4.3).
var ErrSourceRateLimited = errors.New("the source limits the rate of requests")

// RateLimited is the answer of a source that names a rate limit in the result of a tool instead of HTTP 429: the
// text of the server and the wait it asks for. servers of the company (VK WorkSpace) do so with «Rate limit
// exceeded for budget "short" (5m0s). Retry in 276 seconds.» (FTR.NAB.ADM-0001 tech §4.3).
type RateLimited struct {
	// After is the wait the server asked for; 0 — the answer named no time.
	After time.Duration
}

func (e *RateLimited) Error() string {
	if e.After <= 0 {
		return ErrSourceRateLimited.Error()
	}
	return ErrSourceRateLimited.Error() + ", retry in " + e.After.String()
}

// Unwrap keeps errors.Is(err, ErrSourceRateLimited) true for the callers that map the error to collect.ErrRateLimited.
func (e *RateLimited) Unwrap() error { return ErrSourceRateLimited }

// rateLimitAnswer reads the text of a failed tool of a source: did the server name a rate limit, and after how long
// does it let the run in again. The words are the ones servers of company systems use, in English and in Russian.
func rateLimitAnswer(text string) (time.Duration, bool) {
	low := strings.ToLower(text)
	if !strings.Contains(low, "rate limit") && !strings.Contains(low, "too many requests") &&
		!strings.Contains(low, "лимит запросов") && !strings.Contains(low, "слишком много запросов") {
		return 0, false
	}
	return retryAfter(low), true
}

// retryAfter reads the wait of the answer: «Retry in 276 seconds.», «retry after 5m». The servers of the company
// systems answer in English; the phrase of the limit itself is read in Russian too.
var retryAfterRE = regexp.MustCompile(`(?:retry|повтор\w*)\s*(?:in|after|через)?\s*(\d+)\s*(seconds?|secs?|s|minutes?|mins?|m|hours?|h)`)

func retryAfter(low string) time.Duration {
	m := retryAfterRE.FindStringSubmatch(low)
	if m == nil {
		return 0
	}
	n, err := strconv.Atoi(m[1])
	if err != nil || n <= 0 {
		return 0
	}
	switch unit := m[2]; {
	case strings.HasPrefix(unit, "h"):
		return time.Duration(n) * time.Hour
	case strings.HasPrefix(unit, "m"):
		return time.Duration(n) * time.Minute
	default:
		return time.Duration(n) * time.Second
	}
}

// CallSource calls a tool of a personal MCP server with the access of the
// user, outside a session of an agent: the adapters of the sources of
// communications learn what changed with it (FTR.NAB.CMN-0003 arch §3.1).
// It returns the text of the result.
func (s *Service) CallSource(ctx context.Context, uid, itemID uuid.UUID, tool string, args json.RawMessage) (string, error) {
	it, err := s.Get(ctx, itemID)
	if err != nil {
		return "", err
	}
	if !it.Published {
		return "", ErrUnavailable()
	}
	if !it.allowed(tool) {
		// the adapter calls only the tools the administrator allowed (GML-09)
		return "", fmt.Errorf("the tool %s is not allowed in the item %s", tool, it.Name)
	}
	if s.Access != nil && !s.Access.ItemGranted(ctx, uid, itemID) { // FTR.NAB.CMN-0007 RES-09: the collection pauses
		return "", ErrSourceAccess
	}
	headers, perr := s.itemHeaders(ctx, it, uid)
	if perr != nil {
		if perr.status == http.StatusUnauthorized || perr.status == http.StatusForbidden {
			return "", ErrSourceAccess
		}
		return "", errors.New(perr.msg)
	}
	text, isErr, err := mcp.CallTool(ctx, it.Source.URL, headers, tool, args)
	if err != nil {
		if strings.Contains(err.Error(), "HTTP 401") || strings.Contains(err.Error(), "HTTP 403") {
			// FTR.NAB.CMN-0001 R11: the access was refused by the source itself
			if personalAccess(it) {
				s.recordAuthError(ctx, uid, itemID)
			}
			return "", ErrSourceAccess
		}
		if strings.Contains(err.Error(), "HTTP 429") {
			return "", ErrSourceRateLimited
		}
		return "", err
	}
	if personalAccess(it) {
		s.clearAuthError(ctx, uid, itemID)
	}
	if isErr {
		// a server of a company system answers the limit of its own budget in the result of the tool, not as
		// HTTP 429 (FTR.NAB.ADM-0001 tech §4.3): the tick is not a failure, and it waits as the server says
		if after, ok := rateLimitAnswer(text); ok {
			return "", &RateLimited{After: after}
		}
		return "", fmt.Errorf("the tool %s failed: %s", tool, text)
	}
	return text, nil
}
