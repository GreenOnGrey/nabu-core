-- FTR.NAB.MEM-0003 tech §4.1: meeting recordings become records of the memory of communications — a note of the
-- level «meeting», proposals of commitments, the queue of recordings — and a person may have a name without an
-- email.

-- +goose Up
ALTER TABLE comm_notes
  DROP CONSTRAINT comm_notes_level_check,
  ADD CONSTRAINT comm_notes_level_check CHECK (level IN ('day','week','month','thread','meeting'));

ALTER TABLE commitments
  DROP CONSTRAINT commitments_origin_check,
  ADD CONSTRAINT commitments_origin_check CHECK (origin IN ('collected','chat','meeting'));

ALTER TABLE comm_people
  ALTER COLUMN email DROP NOT NULL,
  ADD COLUMN name_key TEXT GENERATED ALWAYS AS (lower(replace(name, 'ё', 'е'))) STORED;
CREATE UNIQUE INDEX comm_people_email ON comm_people (user_id, email) WHERE email IS NOT NULL;
CREATE INDEX comm_people_name_key ON comm_people (user_id, name_key);

CREATE TABLE comm_meetings (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  status TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','transcribing','summarizing','ready','failed','cancelled')),
  priority SMALLINT NOT NULL DEFAULT 10,
  title TEXT NOT NULL,
  meeting_at TIMESTAMPTZ NOT NULL,
  duration_seconds INTEGER,
  language TEXT NOT NULL DEFAULT 'auto',
  audio_path TEXT NOT NULL,
  audio_mime TEXT NOT NULL,
  audio_size BIGINT NOT NULL,
  engine TEXT, model TEXT,
  proposals JSONB NOT NULL DEFAULT '[]',
  note_id UUID,
  attempts SMALLINT NOT NULL DEFAULT 0,
  error_class TEXT, error_text TEXT,
  cost_usd NUMERIC(12,4) NOT NULL DEFAULT 0,
  queued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ,
  transcript_path TEXT, transcript_until TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX comm_meetings_queue ON comm_meetings (status, priority DESC, queued_at);
CREATE INDEX comm_meetings_user ON comm_meetings (user_id, queued_at DESC);
ALTER TABLE comm_meetings ENABLE ROW LEVEL SECURITY;
ALTER TABLE comm_meetings FORCE ROW LEVEL SECURITY;
CREATE POLICY comm_owner ON comm_meetings USING (
  user_id = nullif(current_setting('nabu.user_id', true), '')::uuid
  OR current_setting('nabu.maintenance', true) = 'on');

-- +goose Down
DROP TABLE comm_meetings;
DROP INDEX comm_people_name_key;
DROP INDEX comm_people_email;
ALTER TABLE comm_people DROP COLUMN name_key;
DELETE FROM comm_people WHERE email IS NULL;
ALTER TABLE comm_people ALTER COLUMN email SET NOT NULL;
ALTER TABLE commitments
  DROP CONSTRAINT commitments_origin_check,
  ADD CONSTRAINT commitments_origin_check CHECK (origin IN ('collected','chat'));
ALTER TABLE comm_notes
  DROP CONSTRAINT comm_notes_level_check,
  ADD CONSTRAINT comm_notes_level_check CHECK (level IN ('day','week','month','thread'));
