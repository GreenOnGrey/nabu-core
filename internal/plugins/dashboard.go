package plugins

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/chat"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// FTR.NAB.DSH-0002: internal endpoints used by the dashboards plugin for
// sharing groups and the owner's time zone.
func (s *Service) dashboardRoutes(r chi.Router) {
	h := httpx.Handler
	r.Get("/users/{userId}/groups", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT g.id, g.name, COALESCE(g.builtin = 'all', false)
			FROM user_groups g
			WHERE g.builtin = 'all'
			   OR (g.builtin = 'admins' AND (SELECT is_admin FROM users WHERE id = $1))
			   OR g.id IN (SELECT group_id FROM user_group_members WHERE user_id = $1)
			ORDER BY g.position, lower(g.name)`, uid)
		if err != nil {
			return err
		}
		defer rows.Close()
		groups := []map[string]any{}
		for rows.Next() {
			var id uuid.UUID
			var name string
			var all bool
			if err := rows.Scan(&id, &name, &all); err != nil {
				return err
			}
			groups = append(groups, map[string]any{"id": id, "title": name, "isAllUsers": all})
		}
		if err := rows.Err(); err != nil {
			return err
		}
		httpx.JSON(w, 200, map[string]any{"groups": groups})
		return nil
	}))
	r.Post("/chat/users/{userId}/conversations", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		var in struct {
			Title string `json:"title"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		in.Title = strings.TrimSpace(in.Title)
		if in.Title == "" {
			in.Title = "Dashboard chat"
		}
		if s.Chat == nil {
			return apperr.Unavailable("chat_unavailable", "chat bridge is not configured")
		}
		conv, err := s.Chat.CreateHiddenConversation(r.Context(), uid, in.Title)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusCreated, map[string]any{"id": conv.ID, "title": in.Title})
		return nil
	}))
	r.Get("/chat/users/{userId}/conversations/{conversationId}/messages", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		conv, err := uuid.Parse(chi.URLParam(r, "conversationId"))
		if err != nil {
			return apperr.Unprocessable("invalid_conversation", "conversationId must be a UUID")
		}
		page, err := httpx.ParsePage(r)
		if err != nil {
			return err
		}
		if s.Chat == nil {
			return apperr.Unavailable("chat_unavailable", "chat bridge is not configured")
		}
		list, err := s.Chat.HiddenMessages(r.Context(), uid, conv, page)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, list)
		return nil
	}))
	r.Post("/chat/users/{userId}/conversations/{conversationId}/messages", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		conv, err := uuid.Parse(chi.URLParam(r, "conversationId"))
		if err != nil {
			return apperr.Unprocessable("invalid_conversation", "conversationId must be a UUID")
		}
		var in struct {
			Text          string          `json:"text"`
			Context       json.RawMessage `json:"context"`
			AttachmentIDs []string        `json:"attachmentIds"`
			Voice         bool            `json:"voice"`
			Model         *struct {
				ConnectionID string `json:"connectionId"`
				Model        string `json:"model"`
			} `json:"model"`
			Purpose string `json:"purpose"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if strings.TrimSpace(in.Text) == "" && len(in.AttachmentIDs) == 0 {
			return apperr.Unprocessable("invalid_text", "text is required")
		}
		if len(in.Context) > 16<<10 {
			return apperr.Unprocessable("context_too_large", "context is larger than 16 KB")
		}
		if s.Chat == nil {
			return apperr.Unavailable("chat_unavailable", "chat bridge is not configured")
		}
		attachmentIDs := make([]uuid.UUID, 0, len(in.AttachmentIDs))
		for _, raw := range in.AttachmentIDs {
			a, err := uuid.Parse(raw)
			if err != nil {
				return apperr.Unprocessable("invalid_attachment", "attachmentId must be a UUID")
			}
			attachmentIDs = append(attachmentIDs, a)
		}
		modelConn, modelName := "", ""
		if in.Model != nil {
			modelConn, modelName = in.Model.ConnectionID, in.Model.Model
		}
		kind := strings.TrimSpace(in.Purpose)
		if kind == "" {
			kind = "chat"
		}
		m, err := s.Chat.PostMessage(r.Context(), uid, &conv, chat.PostInput{
			Text: in.Text, Channel: "web", Context: in.Context, Attachments: attachmentIDs, Voice: in.Voice,
			ModelConnectionID: modelConn, Model: modelName,
			PluginID: chi.URLParam(r, "id"), PluginKind: kind, AllowTask: true,
		})
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusAccepted, map[string]any{"messageId": m.ID, "message": m})
		return nil
	}))
	r.Get("/chat/users/{userId}/messages/{messageId}/answer", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		msg, err := uuid.Parse(chi.URLParam(r, "messageId"))
		if err != nil {
			return apperr.Unprocessable("invalid_message", "messageId must be a UUID")
		}
		if s.Chat == nil {
			return apperr.Unavailable("chat_unavailable", "chat bridge is not configured")
		}
		m, err := s.Chat.AnswerForUser(r.Context(), uid, msg)
		if err != nil {
			return err
		}
		if m == nil {
			httpx.JSON(w, http.StatusOK, map[string]any{"status": "running"})
			return nil
		}
		status := m.Status
		if status == "pending" || status == "streaming" {
			status = "running"
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"status": status, "text": m.Text, "errorClass": m.ErrorClass, "errorText": m.ErrorText})
		return nil
	}))
	r.Get("/usage/daily", h(func(w http.ResponseWriter, r *http.Request) error {
		from, err := time.Parse("2006-01-02", r.URL.Query().Get("from"))
		if err != nil {
			return apperr.Unprocessable("invalid_from", "from is YYYY-MM-DD")
		}
		to, err := time.Parse("2006-01-02", r.URL.Query().Get("to"))
		if err != nil {
			return apperr.Unprocessable("invalid_to", "to is YYYY-MM-DD")
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT to_char(u.created_at AT TIME ZONE 'UTC','YYYY-MM-DD'),
			COALESCE(u.user_id, usr.id, '00000000-0000-0000-0000-000000000000'::uuid), COALESCE(u.plugin_kind,''), count(*)::int,
			COALESCE(sum(u.tokens_in),0)::bigint, COALESCE(sum(u.tokens_out),0)::bigint, COALESCE(sum(u.cost_usd),0)::float8
			FROM usage u
			LEFT JOIN runs r ON r.id = u.run_id
			LEFT JOIN users usr ON lower(usr.email) = r.initiator_email
			WHERE u.plugin_id=$1 AND u.created_at >= $2 AND u.created_at < $3
			GROUP BY 1,2,3 ORDER BY 1,2,3`, chi.URLParam(r, "id"), from, to)
		if err != nil {
			return err
		}
		defer rows.Close()
		items := []map[string]any{}
		for rows.Next() {
			var day string
			var uid uuid.UUID
			var kind string
			var calls, tin, tout int64
			var cost float64
			if err := rows.Scan(&day, &uid, &kind, &calls, &tin, &tout, &cost); err != nil {
				return err
			}
			items = append(items, map[string]any{"day": day, "userId": uid, "kind": kind, "calls": calls,
				"tokensIn": tin, "tokensOut": tout, "costUsd": cost})
		}
		httpx.JSON(w, 200, map[string]any{"items": items})
		return nil
	}))
	r.Post("/cards", h(func(w http.ResponseWriter, r *http.Request) error {
		var in struct {
			UserID         uuid.UUID       `json:"userId"`
			ConversationID *uuid.UUID      `json:"conversationId"`
			CardID         string          `json:"cardId"`
			CardKey        string          `json:"cardKey"`
			Text           string          `json:"text"`
			Payload        json.RawMessage `json:"payload"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if in.UserID == uuid.Nil || in.CardID == "" || in.CardKey == "" || len(in.Payload) == 0 {
			return apperr.Unprocessable("invalid_card", "userId, cardId, cardKey and payload are required")
		}
		if s.Chat == nil {
			return apperr.Unavailable("chat_unavailable", "chat card bridge is not configured")
		}
		pluginID := chi.URLParam(r, "id")
		if in.ConversationID == nil || *in.ConversationID == uuid.Nil {
			ms, err := s.Chat.UpdatePluginCardsByCardID(r.Context(), pluginID, in.UserID, in.CardID, in.CardKey, in.Payload, in.Text)
			if err != nil {
				return err
			}
			items := make([]map[string]any, 0, len(ms))
			for i := range ms {
				items = append(items, map[string]any{"messageId": ms[i].ID, "conversationId": ms[i].ConversationID})
			}
			resp := map[string]any{"items": items, "updated": len(items), "created": false}
			if len(ms) > 0 {
				resp["messageId"] = ms[0].ID
				resp["conversationId"] = ms[0].ConversationID
			}
			httpx.JSON(w, 200, resp)
			return nil
		}
		m, created, err := s.Chat.UpsertPluginCard(r.Context(), pluginID, in.UserID, *in.ConversationID, in.CardID, in.CardKey, in.Payload, in.Text)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, map[string]any{"messageId": m.ID, "conversationId": m.ConversationID, "created": created})
		return nil
	}))
	r.Get("/users/{userId}/profile", h(func(w http.ResponseWriter, r *http.Request) error {
		uid, err := uuid.Parse(chi.URLParam(r, "userId"))
		if err != nil {
			return apperr.Unprocessable("invalid_user", "userId must be a UUID")
		}
		var tz string
		if err := s.Pool.QueryRow(r.Context(), `SELECT COALESCE(NULLIF(timezone,''),'UTC') FROM users WHERE id=$1`, uid).Scan(&tz); err != nil {
			return apperr.NotFound("not_found", "user not found")
		}
		httpx.JSON(w, 200, map[string]any{"timezone": tz})
		return nil
	}))
}
