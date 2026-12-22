package chat

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// Plugin bridge operations of FTR.NAB.DSH-0002. They reuse the conversation
// layer of the site and delegated clients (FTR.NAB.CHAT-0001): the plugin
// bridge only adds hidden task conversations, plugin attribution and an
// ownership check.

// CreateHiddenConversation creates a task conversation hidden from the user's
// list of topics.
func (a *API) CreateHiddenConversation(ctx context.Context, uid uuid.UUID, title string) (*Conversation, error) {
	return a.Store.CreateKindConversation(ctx, uid, "task", title)
}

// HiddenMessages returns a page of messages of a conversation of the user,
// including hidden task conversations.
func (a *API) HiddenMessages(ctx context.Context, uid, conv uuid.UUID, page httpx.Page) (httpx.List[Message], error) {
	if _, err := a.Store.GetIncludingTask(ctx, uid, conv); err != nil {
		return httpx.List[Message]{}, err
	}
	return a.Store.Messages(ctx, conv, page)
}

// AnswerForUser returns the latest assistant answer to a user message if the
// message belongs to the user.
func (a *API) AnswerForUser(ctx context.Context, uid, userMsgID uuid.UUID) (*Message, error) {
	if _, err := a.Store.Message(ctx, uid, userMsgID); err != nil {
		return nil, err
	}
	return a.Store.AnswerFor(ctx, userMsgID)
}

// UpsertPluginCard creates or updates a card message of a plugin in a
// conversation of the user, including hidden task conversations.
func (a *API) UpsertPluginCard(ctx context.Context, pluginID string, uid, conv uuid.UUID, cardID, cardKey string, payload json.RawMessage, text string) (*Message, bool, error) {
	m, created, err := a.Store.UpsertCardIncludingTask(ctx, uid, conv, pluginID, cardID, cardKey, payload, text)
	if err != nil {
		return nil, false, err
	}
	card := cardJSON(pluginID, cardID, cardKey, payload)
	m.Card = card
	typ := events.MessageDone
	if created {
		typ = events.MessageCreated
	}
	a.Events.Publish(ctx, events.Event{Type: typ, UserID: &uid, Data: m})
	a.Events.Publish(ctx, events.Event{Type: events.MessageDone, UserID: &uid, Data: m})
	return m, created, nil
}

// UpdatePluginCardsByCardID updates existing plugin cards of the user by cardId
// without a conversation binding and publishes message.done for each.
func (a *API) UpdatePluginCardsByCardID(ctx context.Context, pluginID string, uid uuid.UUID, cardID, cardKey string, payload json.RawMessage, text string) ([]Message, error) {
	ms, err := a.Store.UpdateCardsByCardID(ctx, uid, pluginID, cardID, cardKey, payload, text)
	if err != nil {
		return nil, err
	}
	card := cardJSON(pluginID, cardID, cardKey, payload)
	for i := range ms {
		m := ms[i]
		m.Card = card
		a.Events.Publish(ctx, events.Event{Type: events.MessageDone, UserID: &uid, Data: m})
		ms[i] = m
	}
	return ms, nil
}
