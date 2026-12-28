package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/jwt"
)

// Audience is the JWT audience of a plugin (FTR.NAB.PLG-0001 tech §4.3).
func Audience(id string) string { return "nabu:plugin:" + id }

func (s *Service) token(id string, uid uuid.UUID, scope string) string {
	return s.tokenConv(id, uid, scope, uuid.Nil)
}

func (s *Service) tokenConv(id string, uid uuid.UUID, scope string, conv uuid.UUID) string {
	return s.tokenConvTTL(id, uid, scope, conv, time.Minute)
}

func (s *Service) tokenConvTTL(id string, uid uuid.UUID, scope string, conv uuid.UUID, ttl time.Duration) string {
	return s.tokenConvProjectTTL(id, uid, scope, conv, "", ttl)
}

func (s *Service) tokenConvProjectTTL(id string, uid uuid.UUID, scope string, conv uuid.UUID, project string, ttl time.Duration) string {
	c := jwt.Claims{
		Subject:  scope + ":" + uid.String(),
		Audience: Audience(id),
		User:     uid.String(),
		Scope:    []string{scope, "plugin:" + id},
	}
	if conv != uuid.Nil {
		c.Conversation = conv.String()
	}
	if project != "" {
		c.Project = project
	}
	return s.Signer.Issue(c, ttl)
}

func (s *Service) auditProxy(ctx context.Context, pluginID string, uid uuid.UUID, admin bool, method, path string, status int, errText string) {
	s.auditEvent(ctx, pluginID, &uid, admin, "plugin.request", nil, map[string]any{"method": method, "path": path}, status, errText)
}

func (s *Service) checkEnabledFor(id string) (*Plugin, error) {
	if !s.Enabled {
		return nil, apperr.Unavailable("plugin_unavailable", "plugins are disabled in this deployment")
	}
	p, err := s.Get(context.Background(), id)
	if err != nil {
		return nil, err
	}
	if !p.Enabled {
		return nil, apperr.Forbidden("plugin_disabled", "the plugin is disabled").With("plugin", id)
	}
	if p.Status == "incompatible" {
		return nil, apperr.Conflict("plugin_incompatible", "the plugin is incompatible with this version of Nabu").With("plugin", id)
	}
	return p, nil
}

// ProxyPublic serves /api/v1/plugins/{id}/*: a user request through the gateway.
func (s *Service) ProxyPublic(w http.ResponseWriter, r *http.Request) {
	s.proxy(w, r, false)
}

// ProxyAdmin serves /admin/api/v1/plugins/{id}/*: only administrators (middleware in app).
func (s *Service) ProxyAdmin(w http.ResponseWriter, r *http.Request) {
	s.proxy(w, r, true)
}

func (s *Service) proxy(w http.ResponseWriter, r *http.Request, admin bool) {
	id := chi.URLParam(r, "id")
	p, err := httpx.MustPrincipal(r)
	if err != nil {
		httpx.Error(w, r, err)
		return
	}
	plugin, err := s.checkEnabledFor(id)
	if err != nil {
		s.auditProxy(r.Context(), id, p.UserID, admin, r.Method, r.URL.Path, errorStatus(err), err.Error())
		httpx.Error(w, r, err)
		return
	}
	// Access is checked on every call without a cache (R4).
	if !admin && (s.Access == nil || !s.Access.PluginGranted(r.Context(), p.UserID, id)) {
		err := apperr.Forbidden("plugin_not_granted", "the plugin is not granted to the user").With("plugin", id)
		s.auditProxy(r.Context(), id, p.UserID, admin, r.Method, r.URL.Path, http.StatusForbidden, err.Error())
		httpx.Error(w, r, err)
		return
	}
	rest := chi.URLParam(r, "*")
	path := r.URL.Path
	if rest != "" {
		path = "/" + strings.TrimLeft(rest, "/")
	}
	target := strings.TrimRight(plugin.Endpoint, "/") + path
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, s.maxBody()+1))
	if err != nil {
		httpx.Error(w, r, apperr.BadRequest("invalid_body", "could not read the request body"))
		return
	}
	if int64(len(body)) > s.maxBody() {
		httpx.Error(w, r, apperr.TooLarge("too_large", "request body too large"))
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
	if err != nil {
		httpx.Error(w, r, apperr.Unavailable("plugin_unavailable", "bad plugin endpoint"))
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	if accept := r.Header.Get("Accept"); accept != "" {
		req.Header.Set("Accept", accept)
	}
	scope := "user"
	if admin {
		scope = "admin"
	}
	req.Header.Set("Authorization", "Bearer "+s.token(id, p.UserID, scope))
	req.Header.Set("X-Nabu-Plugin", id)
	req.Header.Set("X-Nabu-Request-Id", uuid.NewString())
	client := s.client()
	resp, err := client.Do(req)
	if err != nil {
		msg := "plugin did not answer"
		if err != nil {
			msg = err.Error()
		}
		s.auditProxy(r.Context(), id, p.UserID, admin, r.Method, path, http.StatusServiceUnavailable, msg)
		httpx.Error(w, r, apperr.Unavailable("plugin_unavailable", "the plugin service is unavailable").With("plugin", id))
		return
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	for _, h := range []string{"Content-Type", "Cache-Control", "Retry-After"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(out)
	errText := ""
	if resp.StatusCode >= 400 {
		errText = "HTTP " + http.StatusText(resp.StatusCode)
	}
	s.auditProxy(r.Context(), id, p.UserID, admin, r.Method, path, resp.StatusCode, errText)
}

// InternalAuth verifies the plugin service secret on /internal/v1/plugins/{id}/*.
func (s *Service) InternalAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := chi.URLParam(r, "id")
		p, err := s.Get(r.Context(), id)
		if err != nil {
			httpx.Error(w, r, err)
			return
		}
		secret := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !sameSecret(p.SecretHash, strings.TrimSpace(secret)) {
			httpx.Error(w, r, apperr.Forbidden("plugin_forbidden", "invalid plugin credentials"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Service) InternalRoutes(r chi.Router) {
	r.Route("/internal/v1/plugins/{id}", func(r chi.Router) {
		r.Use(s.InternalAuth)
		s.jobRoutes(r)
		s.eventRoutes(r)
		s.modelRoutes(r)
		s.messageRoutes(r)
		s.sourceRoutes(r)
		s.sourceToolRoutes(r)
		s.meetingRoutes(r)
		s.serviceAgentRoutes(r)
		s.dashboardRoutes(r)
	})
}

func errorStatus(err error) int {
	if e, ok := apperr.As(err); ok {
		return e.Status
	}
	return http.StatusInternalServerError
}

// callJSON sends a signed request to a plugin and decodes the JSON answer.
// timeout is the HTTP client limit of the call (the kind timeout of a job, or
// the gateway timeout of a request).
func (s *Service) callJSON(ctx context.Context, p *Plugin, method, path string, body any, out any, timeout time.Duration) (int, error) {
	return s.callJSONToken(ctx, p, s.token(p.ID, uuid.Nil, "internal"), method, path, body, out, timeout)
}

func (s *Service) callJSONAs(ctx context.Context, p *Plugin, uid uuid.UUID, method, path string, body any, out any, timeout time.Duration) (int, error) {
	return s.callJSONToken(ctx, p, s.token(p.ID, uid, "user"), method, path, body, out, timeout)
}

func (s *Service) callJSONToken(ctx context.Context, p *Plugin, token, method, path string, body any, out any, timeout time.Duration) (int, error) {
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(p.Endpoint, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	client := s.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeoutOf(timeout)}
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if out != nil && len(data) > 0 {
		_ = json.Unmarshal(data, out)
	}
	if resp.StatusCode >= 400 {
		return resp.StatusCode, apperr.Unavailable("plugin_unavailable", "plugin returned HTTP "+http.StatusText(resp.StatusCode))
	}
	return resp.StatusCode, nil
}
