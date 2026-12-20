-- 0013_multi_actor.sql — decouple 1 Session <-> 1 Actor into
-- 1 Session <-> N Actors + Standalone (Sessionless) Actors + Multi-Actor Orchestration.
-- Idempotent and backwards-compatible with 0012_substrate_runtime.sql.

BEGIN;

-- 1. Drop any UNIQUE constraint on actors(session_id).
DO $$
DECLARE
    cname text;
BEGIN
    FOR cname IN
        SELECT c.conname
        FROM pg_constraint c
        WHERE c.conrelid = 'actors'::regclass
          AND c.contype = 'u'
          AND array_length(c.conkey, 1) = 1
          AND (
              SELECT a.attname
              FROM pg_attribute a
              WHERE a.attrelid = c.conrelid
                AND a.attnum = c.conkey[1]
                AND NOT a.attisdropped
          ) = 'session_id'
    LOOP
        EXECUTE format('ALTER TABLE actors DROP CONSTRAINT %I', cname);
    END LOOP;
END $$;

-- 2. Allow standalone (sessionless) actors.
ALTER TABLE actors ALTER COLUMN session_id DROP NOT NULL;

-- 3. Extend actors with multi-actor identity, hierarchy, per-actor checkpoint, and metadata.
ALTER TABLE actors ADD COLUMN IF NOT EXISTS name text NOT NULL DEFAULT '';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS role text NOT NULL DEFAULT 'primary';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS is_primary boolean NOT NULL DEFAULT false;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS parent_actor_id text REFERENCES actors(id) ON DELETE SET NULL;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS checkpoint_snapshot_id text REFERENCES snapshots(id) ON DELETE SET NULL;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS checkpoint_version bigint NOT NULL DEFAULT 0;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS native_id text NOT NULL DEFAULT '';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS native_harness text NOT NULL DEFAULT '';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS metadata_json jsonb NOT NULL DEFAULT '{}'::jsonb;

-- 4. Backfill existing actors: mark earliest actor per session as primary and
--    copy per-session checkpoint/native resume state onto primary actors.
WITH ranked AS (
    SELECT id,
           ROW_NUMBER() OVER (PARTITION BY session_id ORDER BY created_at ASC, id ASC) AS rn
    FROM actors
    WHERE session_id IS NOT NULL
      AND session_id NOT IN (
          SELECT session_id FROM actors WHERE session_id IS NOT NULL AND is_primary = true
      )
)
UPDATE actors a
SET is_primary = true,
    name = CASE WHEN a.name = '' THEN 'primary' ELSE a.name END
FROM ranked r
WHERE a.id = r.id AND r.rn = 1;

UPDATE actors a
SET checkpoint_snapshot_id = COALESCE(a.checkpoint_snapshot_id, sv.checkpoint_snapshot_id),
    checkpoint_version     = sv.checkpoint_version,
    native_id              = CASE WHEN a.native_id = '' THEN COALESCE(sv.native_id, '') ELSE a.native_id END,
    native_harness         = CASE WHEN a.native_harness = '' THEN COALESCE(sv.native_harness, '') ELSE a.native_harness END
FROM session_versions sv
WHERE a.session_id = sv.session_id
  AND a.is_primary = true
  AND a.checkpoint_version = 0;

-- 5. Indexes on actors and per-actor snapshot uniqueness so multiple actors in
--    the same session can checkpoint concurrently without version collisions.
CREATE UNIQUE INDEX IF NOT EXISTS actors_session_primary_uniq
    ON actors (session_id) WHERE session_id IS NOT NULL AND is_primary = true;
CREATE INDEX IF NOT EXISTS actors_tenant_standalone_idx
    ON actors (tenant_id, created_at DESC) WHERE session_id IS NULL;
CREATE INDEX IF NOT EXISTS actors_parent_idx
    ON actors (parent_actor_id) WHERE parent_actor_id IS NOT NULL;

DO $$
DECLARE
    cname text;
BEGIN
    FOR cname IN
        SELECT c.conname
        FROM pg_constraint c
        WHERE c.conrelid = 'snapshots'::regclass
          AND c.contype = 'u'
          AND array_length(c.conkey, 1) = 3
          AND ARRAY(
              SELECT a.attname::text
              FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
              JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
              ORDER BY k.ord
          ) = ARRAY['session_id', 'kind', 'version']
    LOOP
        EXECUTE format('ALTER TABLE snapshots DROP CONSTRAINT %I', cname);
    END LOOP;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS snapshots_actor_kind_version_uniq
    ON snapshots (actor_id, kind, version) WHERE actor_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS snapshots_session_kind_version_legacy_uniq
    ON snapshots (session_id, kind, version) WHERE actor_id IS NULL;

-- 6. Allow standalone actors to take multi-fidelity actor snapshots.
ALTER TABLE actor_snapshots ALTER COLUMN session_id DROP NOT NULL;

-- 7. Distinguish normal chat sessions from standalone actor backing sessions.
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'chat'
    CHECK (kind IN ('chat', 'standalone'));

-- 8. Link turns to their target execution actor, parent turn, and orchestration.
ALTER TABLE turns ADD COLUMN IF NOT EXISTS execution_actor_id text REFERENCES actors(id) ON DELETE SET NULL;
ALTER TABLE turns ADD COLUMN IF NOT EXISTS parent_turn_id text;
ALTER TABLE turns ADD COLUMN IF NOT EXISTS orchestration_id text;
CREATE INDEX IF NOT EXISTS turns_exec_actor_status_idx
    ON turns (tenant_id, execution_actor_id, status) WHERE execution_actor_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS turns_orchestration_idx
    ON turns (orchestration_id) WHERE orchestration_id IS NOT NULL;

-- 9. Tag messages with execution actor identity and index messages by turn.
ALTER TABLE messages ADD COLUMN IF NOT EXISTS execution_actor_id text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS messages_turn_idx
    ON messages (tenant_id, session_id, turn_id);

-- 10. Multi-actor orchestrations and tasks.
CREATE TABLE IF NOT EXISTS actor_orchestrations (
    id              text PRIMARY KEY,
    tenant_id       text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id      text REFERENCES sessions(id) ON DELETE SET NULL,
    parent_actor_id text REFERENCES actors(id) ON DELETE SET NULL,
    created_by      text NOT NULL DEFAULT '',
    status          text NOT NULL DEFAULT 'running'
                    CHECK (status IN ('running', 'completed', 'partial_failed', 'failed', 'canceled')),
    title           text NOT NULL DEFAULT '',
    metadata_json   jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz
);

CREATE INDEX IF NOT EXISTS actor_orchestrations_tenant_created_idx
    ON actor_orchestrations (tenant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS actor_orchestrations_session_idx
    ON actor_orchestrations (tenant_id, session_id, created_at DESC)
    WHERE session_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS actor_orchestration_tasks (
    id               text PRIMARY KEY,
    orchestration_id text NOT NULL REFERENCES actor_orchestrations(id) ON DELETE CASCADE,
    tenant_id        text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name             text NOT NULL DEFAULT '',
    role             text NOT NULL DEFAULT '',
    actor_id         text REFERENCES actors(id) ON DELETE SET NULL,
    session_id       text REFERENCES sessions(id) ON DELETE SET NULL,
    workspace_id     text REFERENCES workspaces(id) ON DELETE SET NULL,
    turn_id          text REFERENCES turns(id) ON DELETE SET NULL,
    status           text NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'done', 'failed', 'canceled')),
    output           text NOT NULL DEFAULT '',
    error            text NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz
);

CREATE INDEX IF NOT EXISTS actor_orchestration_tasks_orch_idx
    ON actor_orchestration_tasks (orchestration_id, created_at ASC);
CREATE INDEX IF NOT EXISTS actor_orchestration_tasks_tenant_idx
    ON actor_orchestration_tasks (tenant_id, orchestration_id);
CREATE INDEX IF NOT EXISTS actor_orchestration_tasks_turn_idx
    ON actor_orchestration_tasks (turn_id) WHERE turn_id IS NOT NULL;

COMMIT;
