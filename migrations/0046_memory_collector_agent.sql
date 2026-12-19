-- FTR.NAB.MEM-0004 / FTR.NAB.PLG-0001: memory-collector is a visible,
-- configurable service agent of the memory plugin, not a hidden built-in.
-- +goose Up
INSERT INTO service_agents (name, config, enabled)
VALUES ('memory-collector', jsonb_build_object(
  'name', 'memory-collector',
  'description', 'Memory: collects mail threads and chats into the user''s memory',
  'harness', 'pi',
  'instructions', 'Collector runs are executed by the Memory plugin with its own instructions and tools.',
  'skills', '[]'::jsonb,
  'mcp', '[]'::jsonb,
  'acceptCallerMcp', true,
  'workspace', 'none',
  'limits', jsonb_build_object('timeoutSec', 3600, 'maxTokens', 0),
  'clients', '[]'::jsonb,
  'model', COALESCE(
    (SELECT value->'model' FROM settings WHERE key = 'comm'
       AND value ? 'model' AND value->'model' ? 'connectionId' AND value->'model' ? 'model'),
    (SELECT config->'model' FROM service_agents
       WHERE config ? 'model' AND config->'model' ? 'connectionId' AND config->'model' ? 'model'
       ORDER BY updated_at DESC LIMIT 1),
    '{}'::jsonb)
), true)
ON CONFLICT (name) DO UPDATE SET
  config = EXCLUDED.config - 'builtin',
  enabled = true,
  updated_at = now();

-- +goose Down
UPDATE service_agents SET config = jsonb_set(COALESCE(config, '{}'::jsonb), '{builtin}', 'true'::jsonb)
WHERE name = 'memory-collector';
