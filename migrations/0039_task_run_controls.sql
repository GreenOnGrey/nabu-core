-- FTR.NAB.CMN-0001 R37: a run can be started by «Run now» and can record
-- its result with notify=false through task_result, so the user gets no message.

-- +goose Up
ALTER TABLE task_runs
  ADD COLUMN manual BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN notify BOOLEAN NOT NULL DEFAULT true,
  ADD COLUMN result TEXT;

-- +goose Down
ALTER TABLE task_runs DROP COLUMN result, DROP COLUMN notify, DROP COLUMN manual;
