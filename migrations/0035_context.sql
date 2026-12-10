-- FTR.NAB.CMN-0011: the context of a team — a catalog item of its own type (arch A1, A6).
-- The snapshot of a context is the whole tree of a git repository; skills are a
-- subdirectory of it. The type is a value of the check, so existing items stay
-- as they are (expand-only: a new file, the old check is replaced).

-- +goose Up
ALTER TABLE catalog_items DROP CONSTRAINT IF EXISTS catalog_items_type_check;
ALTER TABLE catalog_items ADD CONSTRAINT catalog_items_type_check
  CHECK (type IN ('mcp', 'skill', 'context'));

-- Paths to the card and to the skills, the exclusions, the declared connections and
-- what the last synchronization measured (tech §2.1).
ALTER TABLE catalog_items ADD COLUMN context_meta JSONB;

-- The type of the connected item: a partial unique index keeps «one context per user»
-- in the database, not only in the code. The trigger fills the column, so every path
-- that connects an item — the API, an OAuth callback, a test — keeps the invariant
-- without remembering it.
ALTER TABLE user_connections ADD COLUMN item_type TEXT;

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION user_connections_item_type() RETURNS trigger AS $$
BEGIN
  SELECT type INTO NEW.item_type FROM catalog_items WHERE id = NEW.item_id;
  IF NEW.item_type IS NULL THEN
    RAISE EXCEPTION 'catalog item % not found', NEW.item_id;
  END IF;
  RETURN NEW;
END
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER user_connections_item_type_trg BEFORE INSERT OR UPDATE OF item_id ON user_connections
  FOR EACH ROW EXECUTE FUNCTION user_connections_item_type();

UPDATE user_connections u SET item_type = c.type FROM catalog_items c WHERE c.id = u.item_id;
ALTER TABLE user_connections ALTER COLUMN item_type SET NOT NULL;
CREATE UNIQUE INDEX user_connections_one_context ON user_connections (user_id) WHERE item_type = 'context';

-- The tree of a context is written by the platform, not by the agent and not by
-- the user (FTR.NAB.CMN-0011 A4).
ALTER TABLE space_files DROP CONSTRAINT IF EXISTS space_files_modified_by_check;
ALTER TABLE space_files ADD CONSTRAINT space_files_modified_by_check CHECK (modified_by IN ('agent', 'user', 'system'));

-- +goose Down
ALTER TABLE space_files DROP CONSTRAINT IF EXISTS space_files_modified_by_check;
ALTER TABLE space_files ADD CONSTRAINT space_files_modified_by_check CHECK (modified_by IN ('agent', 'user'));
DROP INDEX user_connections_one_context;
DROP TRIGGER IF EXISTS user_connections_item_type_trg ON user_connections;
DROP FUNCTION IF EXISTS user_connections_item_type();
ALTER TABLE user_connections DROP COLUMN item_type;
ALTER TABLE catalog_items DROP COLUMN context_meta;
-- The type goes away with the rollback: its items leave the catalog (their
-- connections and grants go with them).
DELETE FROM catalog_items WHERE type = 'context';
ALTER TABLE catalog_items DROP CONSTRAINT catalog_items_type_check;
ALTER TABLE catalog_items ADD CONSTRAINT catalog_items_type_check CHECK (type IN ('mcp', 'skill'));
