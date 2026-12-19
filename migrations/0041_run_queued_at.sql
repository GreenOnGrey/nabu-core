-- FTR.NAB.CMN-0001: a queued service run remembers when it entered the queue,
-- so the sweeper re-wakes only runs that waited longer than 30 seconds.

-- +goose Up
ALTER TABLE runs ADD COLUMN queued_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- +goose Down
ALTER TABLE runs DROP COLUMN queued_at;
