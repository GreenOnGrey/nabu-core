-- FTR.NAB.MEM-0004 R5: the way to switch thinking off belongs to the model connection;
-- the settings of the memory keep only a boolean switch.
-- +goose Up
ALTER TABLE model_connections ADD COLUMN thinking_off_method TEXT
  CHECK (thinking_off_method IS NULL OR thinking_off_method IN ('chat-template','reasoning-effort'));

-- +goose StatementBegin
DO $$
DECLARE
  cfg JSONB;
  way TEXT;
  conn UUID;
  compact UUID;
  typ TEXT;
  enabled BOOLEAN;
BEGIN
  SELECT value INTO cfg FROM settings WHERE key = 'comm';
  IF cfg IS NOT NULL THEN
    way := cfg->>'thinkingOff';
    conn := CASE WHEN COALESCE(cfg->'model'->>'connectionId', '') ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
      THEN (cfg->'model'->>'connectionId')::uuid ELSE NULL END;
    compact := CASE WHEN COALESCE(cfg->'compactModel'->>'connectionId', '') ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
      THEN (cfg->'compactModel'->>'connectionId')::uuid ELSE NULL END;
    SELECT type INTO typ FROM model_connections WHERE id = conn;
    enabled := false;
    IF way IN ('provider','chat-template','reasoning-effort') THEN
      enabled := true;
      IF typ = 'openai_compatible' AND way = 'provider' THEN
        enabled := false;
      END IF;
      IF way IN ('chat-template','reasoning-effort') AND typ = 'openai_compatible' THEN
        UPDATE model_connections SET thinking_off_method = way WHERE id = conn;
      END IF;
    ELSIF way IS NULL THEN
      enabled := COALESCE(typ IN ('deepseek','zai'), false);
    END IF;
    IF way IN ('chat-template','reasoning-effort') AND compact IS NOT NULL THEN
      UPDATE model_connections SET thinking_off_method = way WHERE id = compact AND type = 'openai_compatible';
    END IF;
    UPDATE settings SET value = jsonb_set(cfg, '{thinkingOff}', to_jsonb(enabled)), updated_at = now() WHERE key = 'comm';
  END IF;
END $$;
-- +goose StatementEnd

-- +goose Down
ALTER TABLE model_connections DROP COLUMN thinking_off_method;
