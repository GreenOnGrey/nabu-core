-- FTR.NAB.DSH-0002: attribute model usage initiated by plugins.
-- +goose Up
ALTER TABLE usage ADD COLUMN plugin_id text;
ALTER TABLE usage ADD COLUMN plugin_kind text;
CREATE INDEX usage_plugin_idx ON usage (plugin_id, created_at) WHERE plugin_id IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS usage_plugin_idx;
ALTER TABLE usage DROP COLUMN plugin_kind;
ALTER TABLE usage DROP COLUMN plugin_id;
