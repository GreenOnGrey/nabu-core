//go:build integration

package itest

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/chat"
)

// FTR.NAB.CMN-0001 R5, CONV-18, CONV-19; FTR.NAB.PRJ-0001 R4, PRJ-11, PRJ-72.
func TestConversationSoftDelete(t *testing.T) {
	ctx := context.Background()
	st := &chat.Store{Pool: pool}
	uid := newUser(t, "soft-delete-"+uuid.NewString()[:8]+"@x.org")
	main, err := st.Main(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.DeleteArchived(ctx, uid, main.ID); err == nil {
		t.Fatal("main deleted")
	} else if e, ok := apperr.As(err); !ok || e.Code != "main_not_deletable" {
		t.Fatalf("main delete: %v", err)
	}

	active, err := st.CreateTopic(ctx, uid, "Active")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.DeleteArchived(ctx, uid, active.ID); err == nil {
		t.Fatal("active topic deleted")
	} else if e, ok := apperr.As(err); !ok || e.Code != "conversation_not_archived" {
		t.Fatalf("active delete: %v", err)
	}

	archived, err := st.CreateTopic(ctx, uid, "Archived")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Patch(ctx, uid, archived.ID, nil, ptr(true)); err != nil {
		t.Fatal(err)
	}
	msg, err := st.AddUser(ctx, archived.ID, "keep me", "web", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.DeleteArchived(ctx, uid, archived.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Get(ctx, uid, archived.ID); err == nil {
		t.Fatal("deleted topic is readable")
	} else if e, ok := apperr.As(err); !ok || e.Code != "not_found" {
		t.Fatalf("get deleted: %v", err)
	}
	if list, err := st.List(ctx, uid, true); err != nil || len(list) != 0 {
		t.Fatalf("archived list = %+v, err=%v", list, err)
	}
	var deleted bool
	if err := pool.QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM conversations WHERE id = $1`, archived.ID).Scan(&deleted); err != nil || !deleted {
		t.Fatalf("deleted_at = %v, err=%v", deleted, err)
	}
	var kept int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM messages WHERE conversation_id = $1`, archived.ID).Scan(&kept); err != nil || kept != 1 {
		t.Fatalf("messages kept = %d, err=%v", kept, err)
	}
	if _, err := st.Message(ctx, uid, msg.ID); err == nil {
		t.Fatal("message of deleted topic is readable")
	}

	projectID := uuid.New()
	projectTopic, err := st.CreateProjectTopic(ctx, uid, "Project topic", &projectID)
	if err != nil {
		t.Fatal(err)
	}
	userMsg, err := st.AddUser(ctx, projectTopic.ID, "question", "web", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	answer, err := st.AddAssistant(ctx, projectTopic.ID, "web", &userMsg.ID, "gpt", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO agent_queue (owner_id, kind, reason, ref, topic, key, value, conversation_id, message_id)
		VALUES ($1, 'message', 'order', $2, 'nabu.inbound', '', '{}', $3, $4)`,
		uid, "m:"+userMsg.ID.String(), projectTopic.ID, userMsg.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DeleteProjectTopic(ctx, uid, projectID, projectTopic.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DeleteProjectTopic(ctx, uid, projectID, projectTopic.ID); err == nil {
		t.Fatal("deleted project topic deleted again")
	} else if e, ok := apperr.As(err); !ok || e.Code != "project_topic_not_found" {
		t.Fatalf("second project delete: %v", err)
	}
	var queue string
	var stop bool
	if err := pool.QueryRow(ctx, `SELECT queue FROM messages WHERE id = $1`, userMsg.ID).Scan(&queue); err != nil || queue != "cancelled" {
		t.Fatalf("queue = %q, err=%v", queue, err)
	}
	if err := pool.QueryRow(ctx, `SELECT stop_requested_at IS NOT NULL FROM messages WHERE id = $1`, answer.ID).Scan(&stop); err != nil || !stop {
		t.Fatalf("stop_requested = %v, err=%v", stop, err)
	}
	var queued int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM agent_queue WHERE conversation_id = $1`, projectTopic.ID).Scan(&queued); err != nil || queued != 0 {
		t.Fatalf("agent_queue left = %d, err=%v", queued, err)
	}
}
