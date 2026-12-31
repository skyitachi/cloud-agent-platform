-- 0015_approvals.sql — durable human-in-the-loop approval suspend/resume
-- state machine. Turns hitting policy.approval_required suspend into
-- status='waiting_approval' (committing workspace/checkpoint and releasing
-- sandbox compute) until a human approves, rejects, or interrupts.

BEGIN;

ALTER TABLE turns DROP CONSTRAINT IF EXISTS turns_status_check;
ALTER TABLE turns ADD CONSTRAINT turns_status_check
    CHECK (status IN ('queued','running','waiting_approval','done','failed','canceled'));

CREATE TABLE IF NOT EXISTS approvals (
    id                  text PRIMARY KEY,
    tenant_id           text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    session_id          text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id             text NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    execution_actor_id  text,
    tool_use_id         text NOT NULL DEFAULT '',
    tool_name           text NOT NULL,
    tool_input_json     jsonb NOT NULL DEFAULT '{}'::jsonb,
    rule                text NOT NULL DEFAULT '',
    kind                text NOT NULL DEFAULT 'tool'
                        CHECK (kind IN ('tool','effect')),
    reason              text NOT NULL DEFAULT '',
    status              text NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending','approved','rejected','expired','canceled')),
    decided_by          text NOT NULL DEFAULT '',
    decision_note       text NOT NULL DEFAULT '',
    outbox_delivery_id  text,
    resume_turn_id      text,
    expires_at          timestamptz,
    decided_at          timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS approvals_turn_tool_use_uniq
    ON approvals (turn_id, tool_use_id)
    WHERE tool_use_id <> '';

CREATE INDEX IF NOT EXISTS approvals_tenant_status_idx
    ON approvals (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS approvals_tenant_session_idx
    ON approvals (tenant_id, session_id, created_at DESC);

CREATE INDEX IF NOT EXISTS approvals_tenant_turn_idx
    ON approvals (tenant_id, turn_id);

CREATE INDEX IF NOT EXISTS approvals_resume_turn_idx
    ON approvals (tenant_id, resume_turn_id)
    WHERE resume_turn_id IS NOT NULL;

COMMIT;
