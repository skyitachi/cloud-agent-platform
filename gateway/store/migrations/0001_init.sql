-- 0001_init.sql — P0 control-plane schema.
-- Canonical state is PostgreSQL; Redis is intentionally not required in P0.
-- Apply with: psql "$DATABASE_URL" -f 0001_init.sql

BEGIN;

CREATE TABLE tenants (
    id          text PRIMARY KEY,
    name        text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE users (
    id            text PRIMARY KEY,
    tenant_id     text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    email         text,
    display_name  text,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE agents (
    id             text PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name           text NOT NULL,
    harness_type   text NOT NULL,
    model          text,
    system_prompt  text,
    policy_json    jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE sessions (
    id             text PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    agent_id       text NOT NULL REFERENCES agents(id),
    owner_id       text NOT NULL REFERENCES users(id),
    status         text NOT NULL DEFAULT 'created'
                   CHECK (status IN ('created','active','idle','hibernated','archived')),
    title          text,
    workspace_ref  text,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE turns (
    id             text PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id     text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    actor_id       text NOT NULL,
    status         text NOT NULL DEFAULT 'queued'
                   CHECK (status IN ('queued','running','done','failed','canceled')),
    client_msg_id  text,
    created_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz
);

CREATE UNIQUE INDEX turns_session_client_msg_uniq
    ON turns (session_id, client_msg_id)
    WHERE client_msg_id IS NOT NULL AND client_msg_id <> '';

CREATE TABLE messages (
    id          text PRIMARY KEY,
    tenant_id   text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id  text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id     text REFERENCES turns(id) ON DELETE SET NULL,
    role        text NOT NULL CHECK (role IN ('user','assistant','tool','system')),
    parts_json  jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE events (
    id          text PRIMARY KEY,
    tenant_id   text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id  text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id     text REFERENCES turns(id) ON DELETE SET NULL,
    seq         bigint NOT NULL,
    kind        text NOT NULL,
    data_json   jsonb,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (session_id, seq)
);

-- A snapshot is an immutable S3 object. The active version is selected by
-- session_versions below; rows are never overwritten.
CREATE TABLE snapshots (
    id             text PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id     text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    kind           text NOT NULL CHECK (kind IN ('workspace','checkpoint')),
    harness_type   text,
    version        bigint NOT NULL,
    s3_uri         text NOT NULL,
    lease_id       text,
    fencing_token  bigint NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (session_id, kind, version)
);

-- Atomic pointer: a turn commits both snapshots and the message head in one
-- transaction. Readers never observe a half-committed pair.
CREATE TABLE session_versions (
    session_id             text PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
    tenant_id              text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    workspace_snapshot_id  text REFERENCES snapshots(id),
    checkpoint_snapshot_id text REFERENCES snapshots(id),
    head_message_id        text REFERENCES messages(id),
    workspace_version      bigint NOT NULL DEFAULT 0,
    checkpoint_version     bigint NOT NULL DEFAULT 0,
    updated_at             timestamptz NOT NULL DEFAULT now()
);

-- P0 lease: one active Pod per session. fencing_token becomes authoritative
-- when the control plane goes multi-replica in P2.
CREATE TABLE session_leases (
    session_id     text PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    claim_name     text NOT NULL,
    pod_fqdn       text NOT NULL,
    lease_id       text NOT NULL,
    fencing_token  bigint NOT NULL DEFAULT 0,
    expires_at     timestamptz NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX sessions_tenant_updated_idx ON sessions (tenant_id, updated_at DESC);
CREATE INDEX turns_session_created_idx ON turns (session_id, created_at DESC);
CREATE INDEX messages_session_created_idx ON messages (session_id, created_at);
CREATE INDEX events_session_seq_idx ON events (session_id, seq);
CREATE INDEX snapshots_session_kind_version_idx ON snapshots (session_id, kind, version DESC);
CREATE INDEX session_leases_expires_idx ON session_leases (expires_at);

COMMIT;
