package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"gateway/contracts"
)

const approvalColumns = `id, tenant_id, session_id, turn_id, execution_actor_id, tool_use_id, tool_name, tool_input_json, rule, kind, reason, status, decided_by, decision_note, outbox_delivery_id, resume_turn_id, expires_at, decided_at, created_at, updated_at`

func scanApproval(row scanner) (contracts.Approval, error) {
	var a contracts.Approval
	var execActorID, outboxID, resumeTurnID pgtype.Text
	var inputRaw []byte
	var kind, status string
	var expiresAt, decidedAt pgtype.Timestamptz
	if err := row.Scan(
		&a.ID, &a.TenantID, &a.SessionID, &a.TurnID, &execActorID,
		&a.ToolUseID, &a.ToolName, &inputRaw, &a.Rule, &kind, &a.Reason,
		&status, &a.DecidedBy, &a.DecisionNote, &outboxID, &resumeTurnID,
		&expiresAt, &decidedAt, &a.CreatedAt, &a.UpdatedAt,
	); err != nil {
		return a, err
	}
	a.Kind = contracts.ApprovalKind(kind)
	a.Status = contracts.ApprovalStatus(status)
	if execActorID.Valid {
		a.ExecutionActorID = execActorID.String
	}
	if len(inputRaw) > 0 {
		a.ToolInput = append([]byte(nil), inputRaw...)
	}
	if outboxID.Valid {
		a.OutboxDeliveryID = outboxID.String
	}
	if resumeTurnID.Valid {
		a.ResumeTurnID = resumeTurnID.String
	}
	if expiresAt.Valid {
		t := expiresAt.Time
		a.ExpiresAt = &t
	}
	if decidedAt.Valid {
		t := decidedAt.Time
		a.DecidedAt = &t
	}
	return a, nil
}

func (p *Postgres) CreateApproval(ctx context.Context, a contracts.Approval) (contracts.Approval, error) {
	now := time.Now().UTC()
	a = normalizeApproval(a, now)

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return a, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if a.ToolUseID != "" {
		tag, err := tx.Exec(ctx, `
			INSERT INTO approvals
				(id, tenant_id, session_id, turn_id, execution_actor_id, tool_use_id, tool_name,
				 tool_input_json, rule, kind, reason, status, decided_by, decision_note,
				 outbox_delivery_id, resume_turn_id, expires_at, decided_at, created_at, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)
			ON CONFLICT (turn_id, tool_use_id) WHERE tool_use_id <> '' DO NOTHING`,
			a.ID, a.TenantID, a.SessionID, a.TurnID, textOrNil(a.ExecutionActorID),
			a.ToolUseID, a.ToolName, jsonbOrEmpty(a.ToolInput), a.Rule, string(a.Kind), a.Reason,
			string(a.Status), a.DecidedBy, a.DecisionNote,
			textOrNil(a.OutboxDeliveryID), textOrNil(a.ResumeTurnID),
			timeOrNil(a.ExpiresAt), timeOrNil(a.DecidedAt), a.CreatedAt, a.UpdatedAt,
		)
		if err != nil {
			return a, err
		}
		if tag.RowsAffected() == 0 {
			existing, err := scanApproval(tx.QueryRow(ctx, `
				SELECT `+approvalColumns+`
				FROM approvals
				WHERE turn_id=$1 AND tool_use_id=$2`, a.TurnID, a.ToolUseID))
			if err != nil {
				return a, err
			}
			if err := tx.Commit(ctx); err != nil {
				return a, err
			}
			return existing, nil
		}
	} else {
		if _, err := tx.Exec(ctx, `
			INSERT INTO approvals
				(id, tenant_id, session_id, turn_id, execution_actor_id, tool_use_id, tool_name,
				 tool_input_json, rule, kind, reason, status, decided_by, decision_note,
				 outbox_delivery_id, resume_turn_id, expires_at, decided_at, created_at, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)`,
			a.ID, a.TenantID, a.SessionID, a.TurnID, textOrNil(a.ExecutionActorID),
			a.ToolUseID, a.ToolName, jsonbOrEmpty(a.ToolInput), a.Rule, string(a.Kind), a.Reason,
			string(a.Status), a.DecidedBy, a.DecisionNote,
			textOrNil(a.OutboxDeliveryID), textOrNil(a.ResumeTurnID),
			timeOrNil(a.ExpiresAt), timeOrNil(a.DecidedAt), a.CreatedAt, a.UpdatedAt,
		); err != nil {
			return a, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return a, err
	}
	return a, nil
}

func (p *Postgres) GetApproval(ctx context.Context, tenantID, id string) (contracts.Approval, error) {
	var row pgx.Row
	if tenantID == "" {
		row = p.pool.QueryRow(ctx, `SELECT `+approvalColumns+` FROM approvals WHERE id=$1`, id)
	} else {
		row = p.pool.QueryRow(ctx, `SELECT `+approvalColumns+` FROM approvals WHERE tenant_id=$1 AND id=$2`, tenantID, id)
	}
	a, err := scanApproval(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

func (p *Postgres) ListApprovals(ctx context.Context, tenantID string, filter contracts.ApprovalFilter) ([]contracts.Approval, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	rows, err := p.pool.Query(ctx, `
		SELECT `+approvalColumns+`
		FROM approvals
		WHERE tenant_id=$1
		  AND ($2 = '' OR session_id = $2)
		  AND ($3 = '' OR turn_id = $3)
		  AND ($4 = '' OR status = $4)
		ORDER BY created_at DESC, id DESC
		LIMIT $5`,
		tenantID, filter.SessionID, filter.TurnID, string(filter.Status), limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.Approval
	for rows.Next() {
		a, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) DecideApproval(ctx context.Context, tenantID, id string, decision contracts.ApprovalStatus, decidedBy, note string, now time.Time) (contracts.Approval, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	a, err := scanApproval(p.pool.QueryRow(ctx, `
		UPDATE approvals
		SET status=$3,
		    decided_by=$4,
		    decision_note=$5,
		    decided_at=$6,
		    updated_at=$6
		WHERE tenant_id=$1
		  AND id=$2
		  AND status='pending'
		  AND (expires_at IS NULL OR expires_at >= $6)
		RETURNING `+approvalColumns,
		tenantID, id, string(decision), decidedBy, note, now,
	))
	if err == nil {
		return a, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return a, err
	}
	// Check if missing, expired, or already decided.
	cur, gerr := p.GetApproval(ctx, tenantID, id)
	if gerr != nil {
		return cur, gerr
	}
	if cur.Status == contracts.ApprovalPending && cur.ExpiresAt != nil && now.After(*cur.ExpiresAt) {
		if expired, eerr := scanApproval(p.pool.QueryRow(ctx, `
			UPDATE approvals
			SET status='expired', updated_at=$3
			WHERE tenant_id=$1 AND id=$2 AND status='pending'
			RETURNING `+approvalColumns,
			tenantID, id, now,
		)); eerr == nil {
			return expired, ErrConflict
		}
	}
	return cur, ErrConflict
}

func (p *Postgres) SetApprovalOutbox(ctx context.Context, tenantID, id, deliveryID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE approvals
		SET outbox_delivery_id=$3, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, id, textOrNil(deliveryID),
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) SetApprovalResumeTurn(ctx context.Context, tenantID, id, resumeTurnID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE approvals
		SET resume_turn_id=$3, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, id, textOrNil(resumeTurnID),
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ListApprovalsByResumeTurn(ctx context.Context, tenantID, resumeTurnID string) ([]contracts.Approval, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+approvalColumns+`
		FROM approvals
		WHERE tenant_id=$1 AND resume_turn_id=$2
		ORDER BY created_at ASC`,
		tenantID, resumeTurnID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.Approval
	for rows.Next() {
		a, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) CancelPendingApprovalsForTurn(ctx context.Context, tenantID, turnID, reason string) ([]contracts.Approval, error) {
	rows, err := p.pool.Query(ctx, `
		UPDATE approvals
		SET status='canceled',
		    decision_note=$3,
		    decided_at=now(),
		    updated_at=now()
		WHERE tenant_id=$1 AND turn_id=$2 AND status='pending'
		RETURNING `+approvalColumns,
		tenantID, turnID, reason,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.Approval
	for rows.Next() {
		a, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
