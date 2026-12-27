CREATE TABLE routing_jobs (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rule_name     TEXT NOT NULL,
    target_type   TEXT NOT NULL,
    target_uid    TEXT NOT NULL,
    destination   TEXT NOT NULL,
    status        TEXT NOT NULL,
    attempts      BIGINT NOT NULL DEFAULT 0,
    max_attempts  BIGINT NOT NULL,
    next_retry_at TEXT,
    last_error    TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE INDEX routing_jobs_status_retry ON routing_jobs(status, next_retry_at);
CREATE INDEX routing_jobs_created ON routing_jobs(created_at DESC, id DESC);
