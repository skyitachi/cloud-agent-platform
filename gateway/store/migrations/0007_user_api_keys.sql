-- 0007_user_api_keys.sql — personal API keys for Web/API login.

BEGIN;

CREATE TABLE IF NOT EXISTS user_api_keys (
    id            text PRIMARY KEY,
    tenant_id     text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    user_id       text NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name          text NOT NULL DEFAULT '',
    key_prefix    text NOT NULL,
    key_hash      text NOT NULL UNIQUE,
    created_at    timestamptz NOT NULL DEFAULT now(),
    last_used_at  timestamptz,
    revoked_at    timestamptz
);

CREATE INDEX IF NOT EXISTS user_api_keys_user_idx
    ON user_api_keys (tenant_id, user_id);

COMMIT;
