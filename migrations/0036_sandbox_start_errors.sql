-- FTR.NAB.CMN-0008 R20: why a sandbox did not come up. A sandbox that failed to fetch its working copy
-- reports it before it exits; the engine reads the reason instead of waiting for the relay to give up, and
-- the relay answers the next call of the workspace at once (tech §7.10).

-- +goose Up
CREATE TABLE sandbox_start_errors (
    workspace_id TEXT PRIMARY KEY,
    reason       TEXT NOT NULL,
    detail       TEXT NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE sandbox_start_errors;
