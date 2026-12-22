-- FTR.NAB.DSH-0002: plugin chat cards were stored with an empty pluginId, so
-- the host could not find the plugin and failed to load the card renderer.
-- +goose Up
UPDATE messages
SET card = jsonb_set(card, '{pluginId}', to_jsonb('dashboards'::text))
WHERE card ? 'cardId' AND COALESCE(card->>'pluginId', '') = '';

-- +goose Down
UPDATE messages
SET card = jsonb_set(card, '{pluginId}', to_jsonb(''::text))
WHERE card ? 'cardId' AND card->>'pluginId' = 'dashboards';
