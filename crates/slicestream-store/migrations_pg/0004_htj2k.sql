CREATE TABLE derived_htj2k (
    instance_fk   BIGINT PRIMARY KEY REFERENCES instances(id) ON DELETE CASCADE,
    source_blob   TEXT NOT NULL,
    codec_version BIGINT NOT NULL,
    state         TEXT NOT NULL CHECK (state IN ('ready', 'not_eligible', 'failed')),
    problem       TEXT,
    blob_sha256   TEXT,
    frames        BYTEA,
    claimed_by    TEXT,
    claimed_at    TEXT
);

CREATE INDEX derived_htj2k_blob ON derived_htj2k(blob_sha256);
