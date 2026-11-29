-- FTR.NAB.MEM-0003 tech §2: the recognition of a meeting is a job of the batch lane, not a request that is
-- held for an hour. The worker remembers the job of the recording — the api cancels it when the user drops
-- the meeting — and the moment it was submitted, for the sweep of a recording that lost its job.

-- +goose Up
ALTER TABLE comm_meetings
  ADD COLUMN asr_job TEXT,
  ADD COLUMN asr_job_at TIMESTAMPTZ;

-- +goose Down
ALTER TABLE comm_meetings
  DROP COLUMN asr_job_at,
  DROP COLUMN asr_job;
