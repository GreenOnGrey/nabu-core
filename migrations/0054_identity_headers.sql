-- FTR.NAB.CMN-0012 R1: an OpenAI-compatible connection may forward the user's
-- email to LiteLLM as X-Nabu-User-Email; existing connections keep false.
-- +goose Up
ALTER TABLE model_connections ADD COLUMN identity_headers BOOLEAN NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE model_connections DROP COLUMN identity_headers;
