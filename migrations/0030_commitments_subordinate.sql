-- FTR.NAB.MEM-0002 tech §4.1: the third direction of a commitment — what the subordinates of the user owe — and
-- the snapshot of the subordinates every batch of the collection carries. A batch made before the migration has
-- no subordinates: it collects as it did.

-- +goose Up
ALTER TABLE commitments
  DROP CONSTRAINT commitments_direction_check,
  ADD CONSTRAINT commitments_direction_check CHECK (direction IN ('mine','theirs','subordinate'));

ALTER TABLE comm_batches
  ADD COLUMN subordinates TEXT[] NOT NULL DEFAULT '{}';

-- +goose Down
ALTER TABLE comm_batches DROP COLUMN subordinates;
UPDATE commitments SET direction = 'theirs' WHERE direction = 'subordinate';
ALTER TABLE commitments
  DROP CONSTRAINT commitments_direction_check,
  ADD CONSTRAINT commitments_direction_check CHECK (direction IN ('mine','theirs'));
