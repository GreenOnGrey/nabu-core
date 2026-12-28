//go:build integration

package itest

// FTR.NAB.PRJ-0001 R4 (qa PRJ-81): creating a project topic through the
// internal plugin endpoint publishes conversation.updated so the web chat list
// gets the new topic even when the route opens before the next list refresh.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/chat"
	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
)

func TestPRJ81ProjectTopicCreatePublishesConversationUpdated(t *testing.T) {
	ctx := context.Background()
	uid := newUser(t, "prj-topic-event-"+uuid.NewString()[:8]+"@x.org")
	pid := uuid.New()
	api := &chat.API{Store: &chat.Store{Pool: pool}, Pool: pool, Events: events.NewPGPublisher(pool)}
	router := chi.NewRouter()
	api.ProjectTopicRoutes(router)
	srv := httptest.NewServer(router)
	defer srv.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		srv.URL+"/internal/v1/projects/"+pid.String()+"/topics?userId="+uid.String(), strings.NewReader(`{"title":"New topic"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create topic status = %d", resp.StatusCode)
	}
	var out struct {
		ConversationID uuid.UUID `json:"conversationId"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || out.ConversationID == uuid.Nil {
		t.Fatalf("conversation id: %+v err=%v", out, err)
	}
	created, err := api.Store.Get(ctx, uid, out.ConversationID)
	if err != nil || created.ProjectID == nil || *created.ProjectID != pid {
		t.Fatalf("created project topic = %+v, err=%v", created, err)
	}
	replayed, err := events.Replay(ctx, pool, uid, 0, events.ReplayLimit)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range replayed {
		if ev.Type != events.ConversationUpdated {
			continue
		}
		raw, _ := json.Marshal(ev.Data)
		if strings.Contains(string(raw), out.ConversationID.String()) {
			return
		}
	}
	t.Fatalf("conversation.updated for %s is missing from %+v", out.ConversationID, replayed)
}
