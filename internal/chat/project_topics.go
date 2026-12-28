package chat

import (
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// ProjectTopicRoutes serves internal project topic operations for the projects plugin.
func (a *API) ProjectTopicRoutes(r chi.Router) {
	r.Get("/internal/v1/projects/{projectId}/topics", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		uid, pid, err := projectScope(r)
		if err != nil {
			return err
		}
		rows, err := a.Pool.Query(r.Context(), `SELECT id, title, archived_at IS NOT NULL,
			COALESCE(last_message_at, created_at), unread_count,
			EXISTS (SELECT 1 FROM messages m WHERE m.conversation_id = conversations.id
				AND m.role = 'assistant' AND m.status IN ('pending','streaming')) FROM conversations
			WHERE user_id = $1 AND project_id = $2 AND kind = 'topic' AND deleted_at IS NULL
			ORDER BY COALESCE(last_message_at, created_at) DESC`, uid, pid)
		if err != nil {
			return err
		}
		defer rows.Close()
		items := []map[string]any{}
		for rows.Next() {
			var id uuid.UUID
			var title *string
			var archived, busy bool
			var lastMessageAt time.Time
			var unread int
			if err := rows.Scan(&id, &title, &archived, &lastMessageAt, &unread, &busy); err != nil {
				return err
			}
			t := ""
			if title != nil {
				t = *title
			}
			items = append(items, map[string]any{
				"id": id, "title": t, "archived": archived,
				"lastMessageAt": lastMessageAt, "unreadCount": unread, "busy": busy,
			})
		}
		httpx.JSON(w, http.StatusOK, items)
		return rows.Err()
	}))
	r.Post("/internal/v1/projects/{projectId}/topics", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		uid, pid, err := projectScope(r)
		if err != nil {
			return err
		}
		var in struct {
			Title string `json:"title"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		title := strings.TrimSpace(in.Title)
		if title == "" || len([]rune(title)) > 120 {
			return apperr.Unprocessable("invalid_title", "the title is 1–120 characters")
		}
		c, err := a.Store.CreateProjectTopic(r.Context(), uid, title, &pid)
		if err != nil {
			return err
		}
		if a.Events != nil {
			a.Events.Publish(r.Context(), events.Event{Type: events.ConversationUpdated, UserID: &uid, Data: c})
		}
		httpx.JSON(w, http.StatusCreated, map[string]any{"conversationId": c.ID})
		return nil
	}))
	r.Delete("/internal/v1/projects/{projectId}/topics/{topicId}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		uid, pid, err := projectScope(r)
		if err != nil {
			return err
		}
		tid, err := uuid.Parse(chi.URLParam(r, "topicId"))
		if err != nil {
			return apperr.NotFound("project_topic_not_found", "topic not found")
		}
		c, err := a.Store.DeleteProjectTopic(r.Context(), uid, pid, tid)
		if err != nil {
			return err
		}
		if a.Events != nil {
			a.Events.Publish(r.Context(), events.Event{Type: events.ConversationUpdated, UserID: &uid, Data: c})
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))
}

func projectScope(r *http.Request) (uuid.UUID, uuid.UUID, error) {
	pid, err := uuid.Parse(chi.URLParam(r, "projectId"))
	if err != nil {
		return uuid.Nil, uuid.Nil, apperr.NotFound("project_not_found", "project not found")
	}
	uid, err := uuid.Parse(r.URL.Query().Get("userId"))
	if err != nil {
		return uuid.Nil, uuid.Nil, apperr.BadRequest("bad_request", "userId is required")
	}
	return uid, pid, nil
}
