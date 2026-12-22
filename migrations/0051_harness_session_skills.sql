-- FTR.NAB.SPC-0001: keep the hash of the skills bundle of an open session so
-- the retention sweep does not delete a merged session bundle while it is in use.
-- +goose Up
ALTER TABLE harness_sessions ADD COLUMN skills_hash TEXT NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE harness_sessions DROP COLUMN skills_hash;
