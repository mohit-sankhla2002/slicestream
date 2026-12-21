ALTER TABLE studies ADD COLUMN stable_at TEXT;

CREATE INDEX studies_unstable_updated ON studies(updated_at) WHERE stable_at IS NULL;
