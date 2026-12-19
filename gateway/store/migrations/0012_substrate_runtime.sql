-- 0012_substrate_runtime.sql — multi-runtime selection (gvisor/kata-qemu),
-- multi-fidelity actor snapshots, and golden template snapshots.
-- Idempotent and backwards-compatible with 0011_actors.sql.

BEGIN;

-- 1. ActorTemplate (agents) runtime & golden snapshot fields.
ALTER TABLE agents ADD COLUMN IF NOT EXISTS runtime_class text NOT NULL DEFAULT '';
ALTER TABLE agents ADD COLUMN IF NOT EXISTS default_fidelity text NOT NULL DEFAULT '';
ALTER TABLE agents ADD COLUMN IF NOT EXISTS sandbox_config_json jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE agents ADD COLUMN IF NOT EXISTS golden_snapshot_id text;

-- 2. Actors runtime pinning and latest snapshot pointer.
ALTER TABLE actors ADD COLUMN IF NOT EXISTS runtime_class text NOT NULL DEFAULT 'runc';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS runtime_config_json jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS last_snapshot_id text;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS last_snapshot_fidelity text NOT NULL DEFAULT '';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS last_workspace_version bigint NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS actors_runtime_status_idx
    ON actors (runtime_class, status);

-- 3. Workers node & runtime identity for cross-replica checkpoint/restore.
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_class text NOT NULL DEFAULT 'runc';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_version text NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_mode text NOT NULL DEFAULT 'native'
    CHECK (runtime_mode IN ('native', 'holder'));
ALTER TABLE workers ADD COLUMN IF NOT EXISTS node_name text NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_sandbox_id text NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS hydrated_workspace_version bigint NOT NULL DEFAULT 0;

-- 4. Immutable multi-fidelity actor snapshots (rootfs / memory).
CREATE TABLE IF NOT EXISTS actor_snapshots (
    id                           text PRIMARY KEY,
    tenant_id                    text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    actor_id                     text NOT NULL REFERENCES actors(id) ON DELETE CASCADE,
    session_id                   text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    parent_snapshot_id           text,
    fidelity                     text NOT NULL CHECK (fidelity IN ('volumes', 'rootfs', 'memory')),
    status                       text NOT NULL DEFAULT 'creating'
                                 CHECK (status IN ('creating', 'ready', 'invalidated', 'deleted')),
    runtime_class                text NOT NULL,
    runtime_version              text NOT NULL DEFAULT '',
    arch                         text NOT NULL DEFAULT 'amd64',
    image_digest                 text NOT NULL DEFAULT '',
    build_tag                    text NOT NULL DEFAULT '',
    sandbox_config_hash          text NOT NULL DEFAULT '',
    workspace_id                 text REFERENCES workspaces(id) ON DELETE SET NULL,
    workspace_version_at_capture bigint NOT NULL DEFAULT 0,
    checkpoint_version_at_capture bigint NOT NULL DEFAULT 0,
    manifest_uri                 text NOT NULL DEFAULT '',
    size_bytes                   bigint NOT NULL DEFAULT 0,
    created_at                   timestamptz NOT NULL DEFAULT now(),
    updated_at                   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS actor_snapshots_actor_ready_idx
    ON actor_snapshots (actor_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS actor_snapshots_gc_idx
    ON actor_snapshots (status, created_at);

-- 5. Immutable golden snapshots per Agent (ActorTemplate).
CREATE TABLE IF NOT EXISTS golden_snapshots (
    id                  text PRIMARY KEY,
    tenant_id           text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    agent_id            text NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    fidelity            text NOT NULL CHECK (fidelity IN ('rootfs', 'memory')),
    status              text NOT NULL DEFAULT 'creating'
                        CHECK (status IN ('creating', 'ready', 'invalidated', 'deleted')),
    runtime_class       text NOT NULL,
    runtime_version     text NOT NULL DEFAULT '',
    arch                text NOT NULL DEFAULT 'amd64',
    image_digest        text NOT NULL DEFAULT '',
    build_tag           text NOT NULL DEFAULT '',
    sandbox_config_hash text NOT NULL DEFAULT '',
    manifest_uri        text NOT NULL DEFAULT '',
    size_bytes          bigint NOT NULL DEFAULT 0,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS golden_snapshots_agent_ready_idx
    ON golden_snapshots (agent_id, runtime_class, status, created_at DESC);

COMMIT;
