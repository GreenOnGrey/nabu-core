-- +goose Up
ALTER TABLE conversations ADD COLUMN project_id uuid;
CREATE INDEX conversations_project_idx ON conversations(project_id, kind, archived_at);

CREATE TABLE project_workspace_state (
  project_id uuid PRIMARY KEY,
  user_id uuid NOT NULL,
  mode text NOT NULL CHECK (mode IN ('read_only', 'full_access')),
  status text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE space_file_entries (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id uuid NOT NULL,
  project_id uuid,
  path text NOT NULL,
  path_key text NOT NULL,
  origin text NOT NULL CHECK (origin IN ('local', 'cloud')),
  readonly_for_agent boolean NOT NULL DEFAULT false,
  current_revision_id uuid,
  deleted_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (user_id, path_key)
);
CREATE INDEX space_file_entries_project_idx ON space_file_entries(project_id, deleted_at);

CREATE TABLE space_file_revisions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  entry_id uuid NOT NULL REFERENCES space_file_entries(id) ON DELETE CASCADE,
  blob_key text NOT NULL,
  size bigint NOT NULL,
  sha256 bytea NOT NULL,
  base_revision_id uuid,
  created_by text NOT NULL CHECK (created_by IN ('web', 'agent', 'sync')),
  created_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE IF EXISTS space_file_revisions;
DROP TABLE IF EXISTS space_file_entries;
DROP TABLE IF EXISTS project_workspace_state;
DROP INDEX IF EXISTS conversations_project_idx;
ALTER TABLE conversations DROP COLUMN IF EXISTS project_id;
