CREATE TABLE deleted_blobs (
    blob_sha256 TEXT NOT NULL,
    kind        TEXT NOT NULL,
    deleted_at  TEXT NOT NULL,
    PRIMARY KEY (blob_sha256, kind)
);

CREATE INDEX deleted_blobs_deleted_at ON deleted_blobs(deleted_at);
