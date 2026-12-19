-- 0004_workspaces.sql — persistent workspaces, manifest snapshots, writer
-- leases, and channel workspace bindings. Idempotent so it can be re-run
-- against an existing database.

BEGIN;

CREATE TABLE IF NOT EXISTS workspaces (
    id                   text PRIMARY KEY,
    tenant_id            text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    owner_id             text NOT NULL REFERENCES users(id),
    name                 text NOT NULL,
    slug                 text NOT NULL,
    status               text NOT NULL DEFAULT 'active'
                         CHECK (status IN ('active','archived','deleted')),
    current_version      bigint NOT NULL DEFAULT 0,
    current_snapshot_id  text,
    quota_bytes          bigint NOT NULL DEFAULT 2147483648,
    used_bytes           bigint NOT NULL DEFAULT 0,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    deleted_at           timestamptz
);

CREATE UNIQUE INDEX IF NOT EXISTS workspaces_tenant_slug_uniq
    ON workspaces (tenant_id, slug)
    WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS workspace_snapshots (
    id             text PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    workspace_id   text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    version        bigint NOT NULL,
    manifest_uri   text NOT NULL,
    size_bytes     bigint NOT NULL DEFAULT 0,
    file_count     int NOT NULL DEFAULT 0,
    fencing_token  bigint NOT NULL DEFAULT 0,
    turn_id        text REFERENCES turns(id) ON DELETE SET NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (workspace_id, version)
);

CREATE INDEX IF NOT EXISTS workspace_snapshots_workspace_version_idx
    ON workspace_snapshots (workspace_id, version DESC);

CREATE TABLE IF NOT EXISTS workspace_leases (
    workspace_id   text PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
    tenant_id      text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    holder_id      text NOT NULL DEFAULT '',
    session_id     text REFERENCES sessions(id) ON DELETE SET NULL,
    turn_id        text REFERENCES turns(id) ON DELETE SET NULL,
    fencing_token  bigint NOT NULL DEFAULT 1,
    expires_at     timestamptz NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS workspace_leases_expires_idx
    ON workspace_leases (expires_at);

ALTER TABLE sessions ADD COLUMN IF NOT EXISTS workspace_id text REFERENCES workspaces(id);
CREATE INDEX IF NOT EXISTS sessions_workspace_updated_idx
    ON sessions (tenant_id, workspace_id, updated_at DESC);

-- Channel chat -> workspace binding.
CREATE TABLE IF NOT EXISTS channel_workspace_bindings (
    provider      text NOT NULL,
    channel_id    text NOT NULL,
    thread_id     text NOT NULL DEFAULT '',
    tenant_id     text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    workspace_id  text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    bound_by      text NOT NULL REFERENCES users(id),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider, channel_id, thread_id)
);

-- One-time workspace binding codes generated in the Web UI.
CREATE TABLE IF NOT EXISTS workspace_binding_codes (
    code          text PRIMARY KEY,
    tenant_id     text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    workspace_id  text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    user_id       text NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    provider      text NOT NULL,
    expires_at    timestamptz NOT NULL,
    used_at       timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS workspace_binding_codes_expiry_idx
    ON workspace_binding_codes (expires_at);

-- Existing tenants get a deterministic default workspace; existing sessions
-- are moved into it. Fresh databases run this before seed data, so it is a
-- no-op there.
DO $$
DECLARE
    t record;
    owner text;
    ws_id text;
BEGIN
    FOR t IN SELECT id FROM tenants LOOP
        SELECT m.user_id INTO owner
        FROM tenant_members m
        WHERE m.tenant_id = t.id AND m.role = 'owner'
        ORDER BY m.created_at
        LIMIT 1;
        IF owner IS NULL THEN
            SELECT m.user_id INTO owner
            FROM tenant_members m
            WHERE m.tenant_id = t.id
            ORDER BY CASE m.role WHEN 'owner' THEN 0 WHEN 'admin' THEN 1 ELSE 2 END, m.created_at
            LIMIT 1;
        END IF;
        IF owner IS NULL THEN
            SELECT u.id INTO owner
            FROM users u
            WHERE u.tenant_id = t.id
            ORDER BY u.created_at
            LIMIT 1;
        END IF;
        IF owner IS NOT NULL THEN
            SELECT id INTO ws_id
            FROM workspaces
            WHERE tenant_id = t.id AND slug = 'default' AND status = 'active'
            LIMIT 1;
            IF ws_id IS NULL THEN
                ws_id := 'ws_' || substr(md5(t.id), 1, 16);
                INSERT INTO workspaces (id, tenant_id, owner_id, name, slug, status, quota_bytes)
                VALUES (ws_id, t.id, owner, '默认工作区', 'default', 'active', 2147483648)
                ON CONFLICT DO NOTHING;
            END IF;
            UPDATE sessions
            SET workspace_id = ws_id
            WHERE tenant_id = t.id AND workspace_id IS NULL;
        END IF;
    END LOOP;
END $$;

COMMIT;
