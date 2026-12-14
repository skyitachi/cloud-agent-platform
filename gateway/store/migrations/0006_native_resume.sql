-- 0006_native_resume.sql — persist the harness-native session id so the next
-- turn can resume through the SDK instead of replaying text history.

BEGIN;

ALTER TABLE session_versions ADD COLUMN IF NOT EXISTS native_id text;
ALTER TABLE session_versions ADD COLUMN IF NOT EXISTS native_harness text;

COMMIT;
