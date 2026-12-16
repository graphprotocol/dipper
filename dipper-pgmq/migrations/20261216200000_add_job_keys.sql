-- Keys for jobs that must be pushed at most once, such as 1 offer job per agreement. A key is
-- stored with its job in 1 transaction and kept after the job is done, so a push retried after its
-- reply was lost finds the key and pushes nothing.
CREATE TABLE IF NOT EXISTS pgmq_job_keys
(
    key        TEXT PRIMARY KEY,
    job_id     UUID        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
