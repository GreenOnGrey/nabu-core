-- FTR.NAB.DSH-0002: dashboards-updater is the visible service agent of the dashboards plugin.
-- +goose Up
INSERT INTO service_agents (name, config, enabled)
VALUES ('dashboards-updater', jsonb_build_object(
  'name', 'dashboards-updater',
  'description', 'Dashboards: refreshes dashboard charts from the owner''s read-only data sources',
  'harness', 'pi',
  'instructions', 'You update dashboard visualizations. Read the user''s data sources with the available read-only MCP tools and save each chart with dashboard_data_save.',
  'skills', '[]'::jsonb,
  'mcp', '[]'::jsonb,
  'acceptCallerMcp', true,
  'workspace', 'none',
  'limits', jsonb_build_object('timeoutSec', 300, 'maxTokens', 0),
  'clients', '[]'::jsonb,
  'model', '{}'::jsonb
), true)
ON CONFLICT (name) DO UPDATE SET config = EXCLUDED.config - 'builtin', enabled = true, updated_at = now();

-- +goose Down
UPDATE service_agents SET config = jsonb_set(COALESCE(config, '{}'::jsonb), '{builtin}', 'true'::jsonb)
WHERE name = 'dashboards-updater';
