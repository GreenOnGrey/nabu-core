-- +goose Up
CREATE TABLE project_sync_leases (
  project_id uuid PRIMARY KEY,
  user_id uuid NOT NULL,
  client_id text NOT NULL,
  expires_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE IF EXISTS project_sync_leases;
