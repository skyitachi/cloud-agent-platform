-- 0011_actors.sql — actor abstraction (control plane + warm worker pool).
--
-- Mapping to Agent Substrate:
--   Actor        = durable execution identity of a session (1:1 in P0)
--   Worker       = a claimed warm-pool Sandbox Pod hosting one actor
--   assignment   = workers.actor_id (active row) + actors.worker_id
--   suspend/resume = actors.status state machine; /workspace is synced from the
--                    shared workspace CAS on every turn, /agent-home from the
--                    per-session checkpoint snapshot (fidelity=rootfs).
--
-- Idempotent so a partially applied/older branch database can catch up.

BEGIN;

CREATE TABLE IF NOT EXISTS actors (
    id             text PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id     text NOT NULL UNIQUE REFERENCES sessions(id) ON DELETE CASCADE,
    agent_id       text NOT NULL REFERENCES agents(id),
    workspace_id   text REFERENCES workspaces(id) ON DELETE SET NULL,
    status         text NOT NULL DEFAULT 'suspended'
                   CHECK (status IN ('suspended','resuming','running','suspending','failed')),
    fidelity       text NOT NULL DEFAULT 'rootfs'
                   CHECK (fidelity IN ('volumes','rootfs','memory')),
    worker_id      text,
    fencing_token  bigint NOT NULL DEFAULT 0,
    idle_since     timestamptz,
    suspended_at   timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS actors_tenant_session_idx ON actors (tenant_id, session_id);
CREATE INDEX IF NOT EXISTS actors_idle_idx ON actors (status, idle_since);

CREATE TABLE IF NOT EXISTS workers (
    id                text PRIMARY KEY,
    tenant_id         text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    pool              text NOT NULL,
    claim_name        text NOT NULL,
    sandbox_name      text NOT NULL DEFAULT '',
    pod_name          text NOT NULL DEFAULT '',
    pod_fqdn          text NOT NULL DEFAULT '',
    lease_id          text NOT NULL,
    status            text NOT NULL DEFAULT 'active'
                      CHECK (status IN ('active','draining','released')),
    actor_id          text REFERENCES actors(id) ON DELETE SET NULL,
    fencing_token     bigint NOT NULL DEFAULT 0,
    assigned_at       timestamptz,
    claim_expires_at  timestamptz,
    expires_at        timestamptz,
    released_at       timestamptz,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);

-- At most one active worker per actor.
CREATE UNIQUE INDEX IF NOT EXISTS workers_active_actor_uniq ON workers (actor_id)
    WHERE actor_id IS NOT NULL AND status = 'active';
CREATE INDEX IF NOT EXISTS workers_expires_idx ON workers (status, expires_at);

ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS actor_id text REFERENCES actors(id) ON DELETE SET NULL;
ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS fidelity text NOT NULL DEFAULT 'rootfs';
CREATE INDEX IF NOT EXISTS snapshots_actor_kind_version_idx
    ON snapshots (actor_id, kind, version DESC);

-- Give every existing session a suspended actor so 1 Session <-> 1 Actor holds
-- immediately after the migration.
INSERT INTO actors (id, tenant_id, session_id, agent_id, workspace_id, status, fidelity, created_at, updated_at)
SELECT 'act_' || substr(md5(s.id), 1, 16), s.tenant_id, s.id, s.agent_id, s.workspace_id,
       'suspended', 'rootfs', now(), now()
FROM sessions s
ON CONFLICT DO NOTHING;

COMMIT;
