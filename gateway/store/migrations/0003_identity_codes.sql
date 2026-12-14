-- 0003_identity_codes.sql — one-time binding codes for external channels.
-- A logged-in user generates a code in the web UI; sending it to the Feishu
-- bot links the sender's open_id to that platform user/tenant.

BEGIN;

CREATE TABLE IF NOT EXISTS identity_binding_codes (
    code        text PRIMARY KEY,
    tenant_id   text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id     text NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    provider    text NOT NULL,
    expires_at  timestamptz NOT NULL,
    used_at     timestamptz,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS identity_binding_codes_expiry_idx ON identity_binding_codes (expires_at);

COMMIT;
