-- FTR.NAB.CMN-0001: a service run is held by one worker with a lease, so a
-- run whose worker died is taken over or queued again instead of hanging.

-- +goose Up
ALTER TABLE runs
  ADD COLUMN worker_id TEXT,
  ADD COLUMN lease_until TIMESTAMPTZ;

CREATE INDEX runs_running_lease_idx ON runs (lease_until) WHERE status = 'running' AND client_id IS NOT NULL;

-- +goose Down
DROP INDEX runs_running_lease_idx;
ALTER TABLE runs DROP COLUMN lease_until, DROP COLUMN worker_id;
