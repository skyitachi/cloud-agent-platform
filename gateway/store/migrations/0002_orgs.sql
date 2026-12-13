-- 0002_orgs.sql — tenant memberships and channel identity bindings.
-- The existing users.tenant_id remains the user's home tenant; authorization
-- for multi-tenant access comes from tenant_members.

BEGIN;

CREATE TABLE tenant_members (
    tenant_id   text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id     text NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role        text NOT NULL CHECK (role IN ('owner','admin','member','viewer')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, user_id)
);

-- Existing users become owners of their home tenant.
INSERT INTO tenant_members (tenant_id, user_id, role)
SELECT tenant_id, id, 'owner' FROM users
ON CONFLICT (tenant_id, user_id) DO NOTHING;

-- External channel identity (Feishu open_id, etc.) -> platform user.
CREATE TABLE identity_links (
    tenant_id     text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id       text NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    provider      text NOT NULL,
    external_uid  text NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider, external_uid)
);

-- A channel conversation (Feishu chat/thread, etc.) -> platform session.
CREATE TABLE channel_bindings (
    tenant_id   text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    provider    text NOT NULL,
    channel_id  text NOT NULL,
    thread_id   text NOT NULL DEFAULT '',
    session_id  text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider, channel_id, thread_id)
);

CREATE INDEX tenant_members_user_idx ON tenant_members (user_id);
CREATE INDEX channel_bindings_session_idx ON channel_bindings (session_id);

COMMIT;
