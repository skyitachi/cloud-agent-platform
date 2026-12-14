-- 0005_session_members.sql — shared-session RBAC.
-- A session is visible to its members; the session creator is auto-added as
-- owner. Tenant owners/admins implicitly manage all tenant sessions, and
-- tenant viewers implicitly read all tenant sessions.

BEGIN;

CREATE TABLE IF NOT EXISTS session_members (
    tenant_id   text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id  text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    user_id     text NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role        text NOT NULL CHECK (role IN ('owner','editor','viewer')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, user_id)
);

CREATE INDEX IF NOT EXISTS session_members_tenant_user_idx
    ON session_members (tenant_id, user_id);

-- Existing session creators become session owners.
INSERT INTO session_members (tenant_id, session_id, user_id, role)
SELECT s.tenant_id, s.id, s.owner_id, 'owner'
FROM sessions s
JOIN users u ON u.id = s.owner_id
ON CONFLICT (session_id, user_id) DO NOTHING;

COMMIT;
