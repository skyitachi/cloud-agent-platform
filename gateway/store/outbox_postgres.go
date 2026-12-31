package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"gateway/contracts"
)

const outboxColumns = `id, tenant_id, session_id, turn_id, channel, idempotency_key, operation, unknown_policy, payload_json, result_json, status, attempts, max_attempts, last_error, next_attempt_at, sent_at, created_at, updated_at`

func scanOutbox(row scanner) (contracts.OutboxDelivery, error) {
	var d contracts.OutboxDelivery
	var sessionID, turnID pgtype.Text
	var payload, result []byte
	var status, unknownPolicy string
	var sentAt pgtype.Timestamptz
	if err := row.Scan(
		&d.ID, &d.TenantID, &sessionID, &turnID,
		&d.Channel, &d.IdempotencyKey, &d.Operation, &unknownPolicy,
		&payload, &result,
		&status, &d.Attempts, &d.MaxAttempts, &d.LastError,
		&d.NextAttemptAt, &sentAt, &d.CreatedAt, &d.UpdatedAt,
	); err != nil {
		return d, err
	}
	d.Status = contracts.OutboxStatus(status)
	d.UnknownPolicy = contracts.UnknownPolicy(unknownPolicy)
	if sessionID.Valid {
		d.SessionID = sessionID.String
	}
	if turnID.Valid {
		d.TurnID = turnID.String
	}
	if len(payload) > 0 {
		d.Payload = append([]byte(nil), payload...)
	}
	if len(result) > 0 {
		d.Result = append([]byte(nil), result...)
	}
	if sentAt.Valid {
		v := sentAt.Time
		d.SentAt = &v
	}
	return d, nil
}

func insertOutboxTx(ctx context.Context, tx pgx.Tx, d contracts.OutboxDelivery, now time.Time) (contracts.OutboxDelivery, error) {
	d = normalizeOutbox(d, now)
	tag, err := tx.Exec(ctx, `
		INSERT INTO outbox_deliveries
			(id, tenant_id, session_id, turn_id, channel, idempotency_key, operation, unknown_policy,
			 payload_json, result_json, status, attempts, max_attempts, last_error, next_attempt_at, sent_at, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
		ON CONFLICT (channel, idempotency_key) DO NOTHING`,
		d.ID, d.TenantID, textOrNil(d.SessionID), textOrNil(d.TurnID),
		d.Channel, d.IdempotencyKey, d.Operation, string(d.UnknownPolicy),
		jsonbOrEmpty(d.Payload), nullJSON(d.Result),
		string(d.Status), d.Attempts, d.MaxAttempts, d.LastError,
		d.NextAttemptAt, timeOrNil(d.SentAt), d.CreatedAt, d.UpdatedAt,
	)
	if err != nil {
		return d, err
	}
	if tag.RowsAffected() == 1 {
		return d, nil
	}
	return scanOutbox(tx.QueryRow(ctx, `
		SELECT `+outboxColumns+`
		FROM outbox_deliveries
		WHERE channel=$1 AND idempotency_key=$2`,
		d.Channel, d.IdempotencyKey,
	))
}

func (p *Postgres) EnqueueOutbox(ctx context.Context, d contracts.OutboxDelivery) (contracts.OutboxDelivery, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return d, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	stored, err := insertOutboxTx(ctx, tx, d, time.Now().UTC())
	if err != nil {
		return d, err
	}
	if err := tx.Commit(ctx); err != nil {
		return d, err
	}
	return stored, nil
}

func (p *Postgres) GetOutbox(ctx context.Context, tenantID, id string) (contracts.OutboxDelivery, error) {
	var row pgx.Row
	if tenantID == "" {
		row = p.pool.QueryRow(ctx, `SELECT `+outboxColumns+` FROM outbox_deliveries WHERE id=$1`, id)
	} else {
		row = p.pool.QueryRow(ctx, `SELECT `+outboxColumns+` FROM outbox_deliveries WHERE tenant_id=$1 AND id=$2`, tenantID, id)
	}
	d, err := scanOutbox(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, ErrNotFound
	}
	return d, err
}

func (p *Postgres) ClaimDueOutbox(ctx context.Context, channel string, now time.Time, lease time.Duration, limit int) ([]contracts.OutboxDelivery, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	if limit <= 0 {
		limit = 20
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		WITH due AS (
			SELECT id AS due_id
			FROM outbox_deliveries
			WHERE ($1 = '' OR channel = $1)
			  AND status IN ('pending', 'unknown')
			  AND attempts < max_attempts
			  AND next_attempt_at <= $2
			ORDER BY next_attempt_at ASC, created_at ASC
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_deliveries o
		SET status = 'unknown',
		    attempts = o.attempts + 1,
		    next_attempt_at = $4,
		    updated_at = $2
		FROM due
		WHERE o.id = due.due_id
		RETURNING `+outboxColumns,
		channel, now, limit, now.Add(lease),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var claimed []contracts.OutboxDelivery
	for rows.Next() {
		d, err := scanOutbox(rows)
		if err != nil {
			return nil, err
		}
		claimed = append(claimed, d)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return claimed, nil
}

func (p *Postgres) ClaimOutboxByID(ctx context.Context, id string, now time.Time, lease time.Duration) (contracts.OutboxDelivery, bool, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	d, err := scanOutbox(p.pool.QueryRow(ctx, `
		UPDATE outbox_deliveries
		SET status = 'unknown',
		    attempts = attempts + 1,
		    next_attempt_at = $3,
		    updated_at = $2
		WHERE id = $1
		  AND status IN ('pending', 'unknown')
		  AND attempts < max_attempts
		  AND next_attempt_at <= $2
		RETURNING `+outboxColumns,
		id, now, now.Add(lease),
	))
	if err == nil {
		return d, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return contracts.OutboxDelivery{}, false, err
	}
	cur, gerr := p.GetOutbox(ctx, "", id)
	if gerr != nil {
		return contracts.OutboxDelivery{}, false, gerr
	}
	return cur, false, nil
}

func (p *Postgres) MarkOutboxSent(ctx context.Context, id string, result json.RawMessage, sentAt time.Time) error {
	if sentAt.IsZero() {
		sentAt = time.Now().UTC()
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE outbox_deliveries
		SET status='sent',
		    result_json=COALESCE($2, result_json),
		    sent_at=$3,
		    last_error='',
		    updated_at=$3
		WHERE id=$1`,
		id, nullJSON(result), sentAt,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) MarkOutboxRetry(ctx context.Context, id string, nextAttemptAt time.Time, lastErr string, permanent bool) error {
	now := time.Now().UTC()
	if nextAttemptAt.IsZero() {
		nextAttemptAt = now.Add(5 * time.Second)
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE outbox_deliveries
		SET status = CASE WHEN $4 OR attempts >= max_attempts THEN 'failed' ELSE 'unknown' END,
		    next_attempt_at = $2,
		    last_error = $3,
		    updated_at = $5
		WHERE id = $1`,
		id, nextAttemptAt, lastErr, permanent, now,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) MarkOutboxNeedsHuman(ctx context.Context, id string, lastErr string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE outbox_deliveries
		SET status='needs_human', last_error=$2, updated_at=now()
		WHERE id=$1`,
		id, lastErr,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ReplayOutbox(ctx context.Context, tenantID, id string) (contracts.OutboxDelivery, error) {
	d, err := scanOutbox(p.pool.QueryRow(ctx, `
		UPDATE outbox_deliveries
		SET status='pending', attempts=0, last_error='', next_attempt_at=now(), updated_at=now()
		WHERE tenant_id=$1 AND id=$2 AND status IN ('failed', 'needs_human')
		RETURNING `+outboxColumns,
		tenantID, id,
	))
	if err == nil {
		return d, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return d, err
	}
	cur, gerr := p.GetOutbox(ctx, tenantID, id)
	if gerr != nil {
		return cur, gerr
	}
	return cur, ErrConflict
}

func (p *Postgres) ListOutbox(ctx context.Context, tenantID string, status contracts.OutboxStatus, limit int) ([]contracts.OutboxDelivery, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := p.pool.Query(ctx, `
		SELECT `+outboxColumns+`
		FROM outbox_deliveries
		WHERE tenant_id=$1 AND ($2 = '' OR status = $2)
		ORDER BY updated_at DESC, created_at DESC
		LIMIT $3`,
		tenantID, string(status), limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.OutboxDelivery
	for rows.Next() {
		d, err := scanOutbox(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (p *Postgres) ListOutboxByTurn(ctx context.Context, tenantID, turnID string) ([]contracts.OutboxDelivery, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+outboxColumns+`
		FROM outbox_deliveries
		WHERE tenant_id=$1 AND turn_id=$2
		ORDER BY created_at ASC`,
		tenantID, turnID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.OutboxDelivery
	for rows.Next() {
		d, err := scanOutbox(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}
