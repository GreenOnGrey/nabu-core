-- +goose Up
ALTER TABLE conversations ADD COLUMN deleted_at TIMESTAMPTZ;
DROP INDEX IF EXISTS conversations_project_idx;
CREATE INDEX conversations_project_idx ON conversations(project_id, kind, archived_at) WHERE deleted_at IS NULL;
CREATE INDEX conversations_user_live_idx ON conversations(user_id, archived_at, COALESCE(last_message_at, created_at) DESC)
  WHERE deleted_at IS NULL;

-- +goose Down
DROP INDEX IF EXISTS conversations_user_live_idx;
DROP INDEX IF EXISTS conversations_project_idx;
CREATE INDEX conversations_project_idx ON conversations(project_id, kind, archived_at);
ALTER TABLE conversations DROP COLUMN deleted_at;
