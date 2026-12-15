-- 0009_usage_audit.sql — per-turn usage ledger and control-plane audit log.

BEGIN;

CREATE TABLE IF NOT EXISTS usage_ledger (
    id                  text PRIMARY KEY,
    tenant_id           text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id          text REFERENCES sessions(id) ON DELETE SET NULL,
    turn_id             text REFERENCES turns(id) ON DELETE SET NULL,
    agent_id            text,
    model               text,
    input_tokens        bigint NOT NULL DEFAULT 0,
    output_tokens       bigint NOT NULL DEFAULT 0,
    cache_read_tokens   bigint NOT NULL DEFAULT 0,
    cache_write_tokens  bigint NOT NULL DEFAULT 0,
    created_at          timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS usage_ledger_tenant_created_idx
    ON usage_ledger (tenant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS usage_ledger_session_idx
    ON usage_ledger (session_id, created_at DESC);

CREATE TABLE IF NOT EXISTS audit_log (
    id           text PRIMARY KEY,
    tenant_id    text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    actor_id     text NOT NULL DEFAULT '',
    action       text NOT NULL,
    target       text NOT NULL DEFAULT '',
    detail_json  jsonb,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS audit_log_tenant_created_idx
    ON audit_log (tenant_id, created_at DESC);

COMMIT;
