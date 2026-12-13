-- FTR.NAB.SPC-0001: the sections of the space and the retention of their
-- snapshots (arch A2, A7; tech §2). The table replaces the marker files of
-- the context and of the delivered skills: the cleaner and the worker see
-- every current hash in one query.

-- +goose Up
CREATE TABLE space_sections (
    user_id    UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    -- context — the connected context, skills — one catalog item, own — the personal skills
    section    TEXT NOT NULL CHECK (section IN ('context', 'skills', 'own')),
    item       TEXT NOT NULL DEFAULT '',
    hash       TEXT NOT NULL,
    meta       JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, section, item)
);
CREATE INDEX space_sections_hash ON space_sections (hash);
-- LIKE '.pi-output/%' on a C-collated database can use the primary key, but the
-- explicit pattern index keeps the tree query fast on any locale.
CREATE INDEX space_files_path_prefix ON space_files (user_id, path text_pattern_ops);

-- +goose Down
DROP INDEX space_files_path_prefix;
DROP INDEX space_sections_hash;
DROP TABLE space_sections;
