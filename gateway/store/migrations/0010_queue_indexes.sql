-- 0010_queue_indexes.sql — indexes for queued/stale turn scans.

BEGIN;

CREATE INDEX IF NOT EXISTS turns_status_created_idx
    ON turns (status, created_at);
CREATE INDEX IF NOT EXISTS turns_session_status_idx
    ON turns (session_id, status);

COMMIT;
