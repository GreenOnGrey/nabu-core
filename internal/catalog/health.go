package catalog

import (
	"context"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/events"
)

// personalKind reports whether the mode and the kind of an access name a
// credential the user issues in Connections: an OAuth access or a token
// (FTR.NAB.CMN-0001 R12). A delegation item signs a token of Nabu for the
// product itself: there is nothing for the user to connect again.
func personalKind(mode *string, kind string) bool {
	return mode != nil && *mode == "personal" && kind != "delegation"
}

// personalAccess: the item keeps a personal credential of the user.
func personalAccess(it *Item) bool {
	return it.PersonalAuth != nil && personalKind(it.Mode, it.PersonalAuth.Kind)
}

// sessionOpen reports a request that opens the server of an item: the handshake
// and the list of tools. A server that fails here gives the session no tools
// until the session opens again (FTR.NAB.CMN-0001 tech §9).
func sessionOpen(method string) bool {
	return method == "initialize" || method == "tools/list"
}

// guardedUpdate runs an update that changes the state at a transition only: the
// statement itself carries the condition, so a repeated state writes nothing.
// The state outlives the request that found it.
func (s *Service) guardedUpdate(ctx context.Context, q string, args ...any) bool {
	tag, err := s.Pool.Exec(context.WithoutCancel(ctx), q, args...)
	return err == nil && tag.RowsAffected() > 0
}

// publishConnection tells the site of the user that the state of an item
// changed, so an open Connections page shows it without a reload.
func (s *Service) publishConnection(ctx context.Context, uid, item uuid.UUID) {
	if s.Events == nil {
		return
	}
	s.Events.Publish(ctx, events.Event{Type: events.ConnectionsChanged, UserID: &uid, Data: map[string]any{"itemId": item}})
}

// recordAuthError marks the personal access of the user as refused: Connections
// shows «reconnect required». The transition is seen once: a refused access
// repeated at every call is not news (FTR.NAB.CMN-0001 R11).
func (s *Service) recordAuthError(ctx context.Context, uid, item uuid.UUID) {
	if s.guardedUpdate(ctx, `UPDATE user_connections SET auth_error_at = now()
		WHERE user_id = $1 AND item_id = $2 AND auth_error_at IS NULL`, uid, item) {
		s.publishConnection(ctx, uid, item)
	}
}

// clearAuthError: the server accepted the access again (FTR.NAB.CMN-0001 R11).
func (s *Service) clearAuthError(ctx context.Context, uid, item uuid.UUID) {
	if s.guardedUpdate(ctx, `UPDATE user_connections SET auth_error_at = NULL
		WHERE user_id = $1 AND item_id = $2 AND auth_error_at IS NOT NULL`, uid, item) {
		s.publishConnection(ctx, uid, item)
	}
}

// recordListError: the server gave no tools at the open of a session
// (FTR.NAB.CMN-0001 tech §9). The item, not the user: the same server answers
// every user.
func (s *Service) recordListError(ctx context.Context, item uuid.UUID) {
	s.guardedUpdate(ctx, `UPDATE catalog_items SET list_error_at = now() WHERE id = $1 AND list_error_at IS NULL`, item)
}

// clearListError: the server listed its tools again (FTR.NAB.CMN-0001 tech §9).
func (s *Service) clearListError(ctx context.Context, item uuid.UUID) {
	s.guardedUpdate(ctx, `UPDATE catalog_items SET list_error_at = NULL WHERE id = $1 AND list_error_at IS NOT NULL`, item)
}

// recordAnswer records what the answer of the server says about the access and
// about the server itself (FTR.NAB.CMN-0001 R11, tech §9): a 2xx clears the
// refusals, a 401 refuses the credential, a failed open of a session marks the
// server.
func (s *Service) recordAnswer(ctx context.Context, it *Item, uid uuid.UUID, method string, status int, call bool) {
	access := personalAccess(it) && uid != uuid.Nil
	if status/100 == 2 {
		if access {
			s.clearAuthError(ctx, uid, it.ID)
		}
		if sessionOpen(method) {
			s.clearListError(ctx, it.ID)
		}
		return
	}
	switch {
	case status == 401 || (status == 403 && !call): // the server refused the credential
		if access {
			s.recordAuthError(ctx, uid, it.ID)
		}
		if sessionOpen(method) {
			// the session opens again after a pause: the access may come back on
			// its own, and the user sees the refusal in Connections
			s.recordListError(ctx, it.ID)
		}
	case sessionOpen(method): // any other failure of the open leaves the session without tools
		s.recordListError(ctx, it.ID)
	}
}

// recordListAnswer: a tools/list answer that carries a JSON-RPC error gave the
// session no tools (FTR.NAB.CMN-0001 tech §9).
func (s *Service) recordListAnswer(ctx context.Context, item uuid.UUID, raw []byte) {
	var seen resultSniffer
	seen.write(raw)
	if seen.isError() {
		s.recordListError(ctx, item)
	}
}
