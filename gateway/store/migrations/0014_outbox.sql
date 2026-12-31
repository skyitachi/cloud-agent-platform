-- 0014_outbox.sql — universal transactional outbox for durable, idempotent
-- external side effects (channel replies, proactive notifications, webhooks,
-- MCP write tools), plus persistent reply targets on turns so gateway restarts
-- never drop in-flight channel replies.

BEGIN;

CREATE TABLE IF NOT EXISTS outbox_deliveries (
    id               text PRIMARY KEY,
    tenant_id        text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id       text REFERENCES sessions(id) ON DELETE SET NULL,
    turn_id          text REFERENCES turns(id) ON DELETE SET NULL,
    channel          text NOT NULL,
    idempotency_key  text NOT NULL,
    operation        text NOT NULL,
    unknown_policy   text NOT NULL DEFAULT 'retry_same_key'
                     CHECK (unknown_policy IN ('retry_same_key','reconcile_then_retry','ask_human')),
    payload_json     jsonb NOT NULL DEFAULT '{}'::jsonb,
    result_json      jsonb,
    status           text NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending','unknown','sent','needs_human','failed')),
    attempts         integer NOT NULL DEFAULT 0,
    max_attempts     integer NOT NULL DEFAULT 5,
    last_error       text NOT NULL DEFAULT '',
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    sent_at          timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (channel, idempotency_key)
);

CREATE INDEX IF NOT EXISTS outbox_deliveries_due_idx
    ON outbox_deliveries (channel, status, next_attempt_at ASC)
    WHERE status IN ('pending', 'unknown');

CREATE INDEX IF NOT EXISTS outbox_deliveries_tenant_status_idx
    ON outbox_deliveries (tenant_id, status, updated_at DESC);

CREATE INDEX IF NOT EXISTS outbox_deliveries_turn_idx
    ON outbox_deliveries (tenant_id, turn_id)
    WHERE turn_id IS NOT NULL;

ALTER TABLE turns ADD COLUMN IF NOT EXISTS reply_target_json jsonb;

COMMIT;
