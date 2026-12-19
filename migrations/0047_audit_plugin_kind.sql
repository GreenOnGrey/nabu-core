-- FTR.NAB.PLG-0001 R10: plugin requests, tool calls and jobs are written to
-- the unified audit with agent_kind = 'plugin'.
-- +goose Up
ALTER TABLE audit DROP CONSTRAINT audit_agent_kind_check;
ALTER TABLE audit ADD CONSTRAINT audit_agent_kind_check CHECK (agent_kind IN ('personal', 'service', 'plugin'));

-- +goose Down
ALTER TABLE audit DROP CONSTRAINT audit_agent_kind_check;
ALTER TABLE audit ADD CONSTRAINT audit_agent_kind_check CHECK (agent_kind IN ('personal', 'service'));
