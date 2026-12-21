-- FTR.NAB.DSH-0002: a plugin job may evaluate its cron in a time zone.
-- +goose Up
ALTER TABLE plugin_jobs ADD COLUMN timezone text;

-- +goose Down
ALTER TABLE plugin_jobs DROP COLUMN timezone;
