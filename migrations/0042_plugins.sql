-- FTR.NAB.PLG-0001: the registry of plugins, their jobs and menu order;
-- access grants gain the kind 'plugin'. Expand-only: existing grants stay.

-- +goose Up
CREATE TABLE plugins (
  id         TEXT PRIMARY KEY,
  name       TEXT NOT NULL,
  version    TEXT NOT NULL DEFAULT '',
  api_version TEXT NOT NULL DEFAULT '1',
  ui_kit     TEXT NOT NULL DEFAULT '',
  endpoint   TEXT NOT NULL,
  manifest   JSONB NOT NULL DEFAULT '{}'::jsonb,
  secret_hash TEXT NOT NULL DEFAULT '',
  enabled    BOOLEAN NOT NULL DEFAULT false,
  status     TEXT NOT NULL DEFAULT 'disabled',
  error      TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE plugin_jobs (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  plugin_id   TEXT NOT NULL REFERENCES plugins(id) ON DELETE CASCADE,
  kind        TEXT NOT NULL,
  user_id     UUID REFERENCES users(id) ON DELETE CASCADE,
  schedule    TEXT,
  once_at     TIMESTAMPTZ,
  payload     JSONB NOT NULL DEFAULT '{}'::jsonb,
  state       TEXT NOT NULL DEFAULT 'active',
  pause_kind  TEXT,
  next_run_at TIMESTAMPTZ,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX plugin_jobs_due ON plugin_jobs (state, next_run_at);

CREATE TABLE plugin_job_runs (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  job_id      UUID NOT NULL REFERENCES plugin_jobs(id) ON DELETE CASCADE,
  run_id      UUID NOT NULL DEFAULT gen_random_uuid(),
  attempt     INTEGER NOT NULL DEFAULT 1,
  state       TEXT NOT NULL DEFAULT 'running',
  lease_until TIMESTAMPTZ,
  started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ,
  error       TEXT
);
CREATE INDEX plugin_job_runs_job ON plugin_job_runs (job_id, started_at DESC);

CREATE TABLE plugin_menu_order (
  id         INTEGER PRIMARY KEY CHECK (id = 1),
  order_keys JSONB NOT NULL DEFAULT '[]'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO plugin_menu_order (id, order_keys) VALUES (1, '[]'::jsonb) ON CONFLICT DO NOTHING;

-- access_grants: rebuild the kind check with 'plugin' and add plugin_id.
-- +goose StatementBegin
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT conname FROM pg_constraint
           WHERE conrelid = 'access_grants'::regclass AND contype = 'c' LOOP
    EXECUTE format('ALTER TABLE access_grants DROP CONSTRAINT %I', r.conname);
  END LOOP;
END $$;
-- +goose StatementEnd
DROP INDEX IF EXISTS access_grants_unique;
DROP INDEX IF EXISTS access_grants_one_default;
ALTER TABLE access_grants ADD COLUMN plugin_id TEXT REFERENCES plugins(id) ON DELETE CASCADE;
ALTER TABLE access_grants ADD CONSTRAINT access_grants_kind_check
  CHECK (kind IN ('model','channel','catalog_item','plugin'));
ALTER TABLE access_grants ADD CONSTRAINT access_grants_shape_check CHECK (
  ((kind = 'model') = (connection_id IS NOT NULL AND model IS NOT NULL)) AND
  ((kind = 'channel') = (channel IS NOT NULL)) AND
  ((kind = 'catalog_item') = (item_id IS NOT NULL)) AND
  ((kind = 'plugin') = (plugin_id IS NOT NULL)) AND
  (channel IS NULL OR channel <> 'web') AND
  (NOT is_default OR kind = 'model')
);
CREATE UNIQUE INDEX access_grants_unique ON access_grants
  (group_id, kind, coalesce(connection_id::text || '/' || model, channel, item_id::text, plugin_id));
CREATE UNIQUE INDEX access_grants_one_default ON access_grants (group_id) WHERE is_default;
CREATE INDEX ON access_grants (plugin_id) WHERE plugin_id IS NOT NULL;

-- +goose Down
DROP TABLE plugin_job_runs;
DROP TABLE plugin_jobs;
DROP TABLE plugin_menu_order;
DROP INDEX IF EXISTS access_grants_plugin_id_idx;
DROP INDEX IF EXISTS access_grants_unique;
DROP INDEX IF EXISTS access_grants_one_default;
ALTER TABLE access_grants DROP CONSTRAINT IF EXISTS access_grants_shape_check;
ALTER TABLE access_grants DROP CONSTRAINT IF EXISTS access_grants_kind_check;
DELETE FROM access_grants WHERE kind = 'plugin';
ALTER TABLE access_grants DROP COLUMN plugin_id;
ALTER TABLE access_grants ADD CONSTRAINT access_grants_kind_check CHECK (kind IN ('model','channel','catalog_item'));
ALTER TABLE access_grants ADD CONSTRAINT access_grants_shape_check CHECK (
  ((kind = 'model') = (connection_id IS NOT NULL AND model IS NOT NULL)) AND
  ((kind = 'channel') = (channel IS NOT NULL)) AND
  ((kind = 'catalog_item') = (item_id IS NOT NULL)) AND
  (channel IS NULL OR channel <> 'web') AND
  (NOT is_default OR kind = 'model')
);
CREATE UNIQUE INDEX access_grants_unique ON access_grants
  (group_id, kind, coalesce(connection_id::text || '/' || model, channel, item_id::text));
CREATE UNIQUE INDEX access_grants_one_default ON access_grants (group_id) WHERE is_default;
DROP TABLE plugins;
