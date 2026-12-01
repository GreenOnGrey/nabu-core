-- FTR.NAB.TSK-0001 tech §4: a task may run on a model of its own, and every
-- run records the model it was executed on. Both columns are nullable: a task
-- without a model follows the model of the agent at the moment of a run, and a
-- run of a prepared memory task keeps NULL — its model is the one of the
-- memory (FTR.NAB.CMN-0003).

-- +goose Up
ALTER TABLE scheduled_tasks
  ADD COLUMN model_connection_id UUID,
  ADD COLUMN model TEXT;

ALTER TABLE task_runs
  ADD COLUMN model TEXT,
  ADD COLUMN model_note TEXT;

-- +goose Down
ALTER TABLE task_runs DROP COLUMN model_note, DROP COLUMN model;
ALTER TABLE scheduled_tasks DROP COLUMN model, DROP COLUMN model_connection_id;
