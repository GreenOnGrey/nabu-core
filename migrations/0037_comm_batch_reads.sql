-- FTR.NAB.CMN-0003 decision 66: what a run of the collector has actually read. A source answers with messages of days
-- the batch does not have (the agent pages back to the start of its day), and the keys and messages it saw are the
-- ones it may name — refusing everything the run read costs steps of the run.

-- +goose Up
CREATE TABLE comm_batch_reads (
    batch_id   UUID NOT NULL REFERENCES comm_batches(id) ON DELETE CASCADE,
    user_id    UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    -- message — a message of the answer; key — a thread the answer named (a discussion of a chat)
    kind       TEXT NOT NULL CHECK (kind IN ('message', 'key')),
    value      TEXT NOT NULL,
    -- the thread of the batch a message belongs to, or the key itself
    thread_key TEXT NOT NULL,
    PRIMARY KEY (batch_id, kind, value)
);

-- the rows of the memory of communications are read and written only inside postgres.AsUser (R22):
-- the policy hides the identifiers of another user's run
-- +goose StatementBegin
DO $$
DECLARE t TEXT;
BEGIN
  FOREACH t IN ARRAY ARRAY['comm_batch_reads'] LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
    EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', t);
    EXECUTE format($p$CREATE POLICY comm_owner ON %I USING (
      user_id = nullif(current_setting('nabu.user_id', true), '')::uuid
      OR current_setting('nabu.maintenance', true) = 'on')$p$, t);
  END LOOP;
END $$;
-- +goose StatementEnd

-- +goose Down
DROP TABLE comm_batch_reads;
