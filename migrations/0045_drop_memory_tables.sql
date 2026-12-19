-- FTR.NAB.MEM-0004: the memory and communications domain moved to the
-- nabu-plugin-memory database. The old tables were the production backup
-- until the data migration and verification completed; this contract
-- migration removes them from the core database.
-- +goose Up
DROP TABLE IF EXISTS comm_batch_reads CASCADE;
DROP TABLE IF EXISTS comm_note_vectors CASCADE;
DROP TABLE IF EXISTS commitments CASCADE;
DROP TABLE IF EXISTS comm_note_tags CASCADE;
DROP TABLE IF EXISTS comm_note_messages CASCADE;
DROP TABLE IF EXISTS comm_notes CASCADE;
DROP TABLE IF EXISTS comm_note_days CASCADE;
DROP TABLE IF EXISTS comm_tag_days CASCADE;
DROP TABLE IF EXISTS comm_pair_days CASCADE;
DROP TABLE IF EXISTS comm_tag_removals CASCADE;
DROP TABLE IF EXISTS comm_level_days CASCADE;
DROP TABLE IF EXISTS comm_compact_state CASCADE;
DROP TABLE IF EXISTS comm_usage CASCADE;
DROP TABLE IF EXISTS comm_usage_days CASCADE;
DROP TABLE IF EXISTS comm_usage_source_days CASCADE;
DROP TABLE IF EXISTS comm_skipped CASCADE;
DROP TABLE IF EXISTS comm_tombstones CASCADE;
DROP TABLE IF EXISTS comm_topics CASCADE;
DROP TABLE IF EXISTS comm_people CASCADE;
DROP TABLE IF EXISTS comm_meetings CASCADE;
DROP TABLE IF EXISTS comm_batches CASCADE;
DROP TABLE IF EXISTS comm_cursors CASCADE;
DROP TABLE IF EXISTS comm_settings CASCADE;
DROP TABLE IF EXISTS memories CASCADE;
DELETE FROM scheduled_tasks WHERE kind IN ('memory_collect','memory_digest_day','memory_digest_week');

-- +goose Down
-- The data lives in the memory plugin database; the old backup cannot be
-- restored by a core migration.
SELECT 1;
