-- FTR.NAB.CMN-0001 R11, tech §3.5: the state of a personal access — the server
-- refused it (401/403) or its refresh failed — so Connections shows «reconnect
-- required» instead of a bare «connected».
-- FTR.NAB.CMN-0001 tech §9: a server that failed to list its tools at the open
-- of a session; the session opens again after a pause and picks the tools up.
-- FTR.NAB.CHAT-0002 tech §3.3: a session of another state of the access opens
-- from its snapshot on the next turn.

-- +goose Up
ALTER TABLE user_connections
  ADD COLUMN auth_error_at TIMESTAMPTZ,
  ADD COLUMN credential_version INT NOT NULL DEFAULT 0;

ALTER TABLE catalog_items ADD COLUMN list_error_at TIMESTAMPTZ;

ALTER TABLE harness_sessions ADD COLUMN mcp_retry_at TIMESTAMPTZ;

-- +goose Down
ALTER TABLE harness_sessions DROP COLUMN mcp_retry_at;
ALTER TABLE catalog_items DROP COLUMN list_error_at;
ALTER TABLE user_connections DROP COLUMN auth_error_at, DROP COLUMN credential_version;
