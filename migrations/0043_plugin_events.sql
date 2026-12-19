-- FTR.NAB.PLG-0001: reliable delivery of user lifecycle events to plugins.
-- Expand-only.

-- +goose Up
CREATE TABLE plugin_events (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id        UUID NOT NULL,
  plugin_id       TEXT NOT NULL REFERENCES plugins(id) ON DELETE CASCADE,
  type            TEXT NOT NULL,
  user_id         UUID NOT NULL,
  payload         JSONB NOT NULL DEFAULT '{}'::jsonb,
  attempts        INTEGER NOT NULL DEFAULT 0,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  delivered_at    TIMESTAMPTZ,
  last_error      TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (event_id, plugin_id)
);
CREATE INDEX plugin_events_due ON plugin_events (delivered_at, next_attempt_at) WHERE delivered_at IS NULL;
CREATE INDEX plugin_events_user ON plugin_events (user_id);

-- +goose Down
DROP TABLE plugin_events;
