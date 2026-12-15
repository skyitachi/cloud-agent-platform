package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"gateway/contracts"
)

// Postgres is the production Store implementation.
type Postgres struct {
	pool *pgxpool.Pool
}

func NewPostgres(ctx context.Context, dsn string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) Close() { p.pool.Close() }

// Pool exposes the shared pool to the directory package.
func (p *Postgres) Pool() *pgxpool.Pool { return p.pool }

type scanner interface {
	Scan(dest ...any) error
}

func textOrNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func timeOrNil(t *time.Time) any {
	if t == nil {
		return nil
	}
	return *t
}

func scanSession(row scanner) (contracts.Session, error) {
	var s contracts.Session
	var status string
	var title, workspaceRef, workspaceID pgtype.Text
	if err := row.Scan(
		&s.ID, &s.TenantID, &s.AgentID, &s.OwnerID, &status,
		&title, &workspaceRef, &workspaceID, &s.CreatedAt, &s.UpdatedAt,
	); err != nil {
		return s, err
	}
	s.Status = contracts.SessionStatus(status)
	if title.Valid {
		s.Title = title.String
	}
	if workspaceRef.Valid {
		s.WorkspaceRef = workspaceRef.String
	}
	if workspaceID.Valid {
		s.WorkspaceID = workspaceID.String
	}
	return s, nil
}

func scanTurn(row scanner) (contracts.Turn, error) {
	var t contracts.Turn
	var status string
	var clientMsg pgtype.Text
	var finished pgtype.Timestamptz
	if err := row.Scan(
		&t.ID, &t.TenantID, &t.SessionID, &t.ActorID, &status,
		&clientMsg, &t.CreatedAt, &finished,
	); err != nil {
		return t, err
	}
	t.Status = contracts.TurnStatus(status)
	if clientMsg.Valid {
		t.ClientMsgID = clientMsg.String
	}
	if finished.Valid {
		v := finished.Time
		t.FinishedAt = &v
	}
	return t, nil
}

func scanMessage(row scanner) (contracts.Message, error) {
	var m contracts.Message
	var turnID pgtype.Text
	var role string
	var parts []byte
	if err := row.Scan(&m.ID, &m.TenantID, &m.SessionID, &turnID, &role, &parts, &m.CreatedAt); err != nil {
		return m, err
	}
	m.Role = contracts.Role(role)
	if turnID.Valid {
		m.TurnID = turnID.String
	}
	if len(parts) > 0 {
		if err := json.Unmarshal(parts, &m.Parts); err != nil {
			return m, err
		}
	}
	return m, nil
}

func scanEvent(row scanner) (contracts.Event, error) {
	var e contracts.Event
	var turnID pgtype.Text
	var data []byte
	if err := row.Scan(&e.Seq, &e.TenantID, &e.SessionID, &turnID, &e.Kind, &data, &e.At); err != nil {
		return e, err
	}
	if turnID.Valid {
		e.TurnID = turnID.String
	}
	if len(data) > 0 {
		e.Data = append(e.Data[:0], data...)
	}
	return e, nil
}

func (p *Postgres) CreateSession(ctx context.Context, s contracts.Session) error {
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = s.CreatedAt
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO sessions (id, tenant_id, agent_id, owner_id, status, title, workspace_ref, workspace_id, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		s.ID, s.TenantID, s.AgentID, s.OwnerID, string(s.Status),
		textOrNil(s.Title), textOrNil(s.WorkspaceRef), textOrNil(s.WorkspaceID), s.CreatedAt, s.UpdatedAt,
	)
	return err
}

func (p *Postgres) GetSession(ctx context.Context, tenantID, sessionID string) (contracts.Session, error) {
	s, err := scanSession(p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, agent_id, owner_id, status, title, workspace_ref, workspace_id, created_at, updated_at
		FROM sessions WHERE tenant_id=$1 AND id=$2`, tenantID, sessionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrNotFound
	}
	return s, err
}

func (p *Postgres) ListSessions(ctx context.Context, tenantID string, limit int) ([]contracts.Session, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, agent_id, owner_id, status, title, workspace_ref, workspace_id, created_at, updated_at
		FROM sessions WHERE tenant_id=$1
		ORDER BY updated_at DESC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.Session
	for rows.Next() {
		s, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) UpdateSessionStatus(ctx context.Context, tenantID, sessionID string, status contracts.SessionStatus) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE sessions SET status=$3, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, sessionID, string(status))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) CreateTurn(ctx context.Context, t contracts.Turn) error {
	if t.CreatedAt.IsZero() {
		t.CreatedAt = time.Now().UTC()
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO turns (id, tenant_id, session_id, actor_id, status, client_msg_id, created_at, finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		t.ID, t.TenantID, t.SessionID, t.ActorID, string(t.Status),
		textOrNil(t.ClientMsgID), t.CreatedAt, timeOrNil(t.FinishedAt),
	)
	return err
}

func (p *Postgres) GetTurn(ctx context.Context, tenantID, turnID string) (contracts.Turn, error) {
	t, err := scanTurn(p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, session_id, actor_id, status, client_msg_id, created_at, finished_at
		FROM turns WHERE tenant_id=$1 AND id=$2`, tenantID, turnID))
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

func (p *Postgres) UpdateTurnStatus(ctx context.Context, tenantID, turnID string, status contracts.TurnStatus, finishedAt *time.Time) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE turns SET status=$3, finished_at=$4
		WHERE tenant_id=$1 AND id=$2`, tenantID, turnID, string(status), timeOrNil(finishedAt))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) AppendMessage(ctx context.Context, m contracts.Message) error {
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	parts, err := json.Marshal(m.Parts)
	if err != nil {
		return err
	}
	_, err = p.pool.Exec(ctx, `
		INSERT INTO messages (id, tenant_id, session_id, turn_id, role, parts_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (id) DO NOTHING`,
		m.ID, m.TenantID, m.SessionID, textOrNil(m.TurnID), string(m.Role), parts, m.CreatedAt,
	)
	return err
}

func (p *Postgres) ListMessages(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.Message, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, session_id, turn_id, role, parts_json, created_at
		FROM messages WHERE tenant_id=$1 AND session_id=$2
		ORDER BY created_at ASC LIMIT $3`, tenantID, sessionID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (p *Postgres) AppendEvent(ctx context.Context, e contracts.Event) error {
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO events (id, tenant_id, session_id, turn_id, seq, kind, data_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (session_id, seq) DO NOTHING`,
		NewID(), e.TenantID, e.SessionID, textOrNil(e.TurnID), e.Seq, e.Kind, nullJSON(e.Data), e.At,
	)
	return err
}

func nullJSON(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return []byte(raw)
}

func (p *Postgres) ListEvents(ctx context.Context, tenantID, sessionID string, afterSeq int64, limit int) ([]contracts.Event, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := p.pool.Query(ctx, `
		SELECT seq, tenant_id, session_id, turn_id, kind, COALESCE(data_json, 'null'::jsonb), created_at
		FROM events WHERE tenant_id=$1 AND session_id=$2 AND seq > $3
		ORDER BY seq ASC LIMIT $4`, tenantID, sessionID, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []contracts.Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *Postgres) CreateSnapshot(ctx context.Context, s Snapshot) error {
	if s.ID == "" {
		s.ID = NewID()
	}
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO snapshots (id, tenant_id, session_id, kind, harness_type, version, s3_uri, lease_id, fencing_token, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		s.ID, s.TenantID, s.SessionID, s.Kind, textOrNil(s.HarnessType),
		s.Version, s.S3URI, textOrNil(s.LeaseID), s.FencingToken, s.CreatedAt,
	)
	return err
}

func (p *Postgres) GetSnapshot(ctx context.Context, tenantID, snapshotID string) (Snapshot, error) {
	var s Snapshot
	var harnessType, leaseID pgtype.Text
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, session_id, kind, harness_type, version, s3_uri, lease_id, fencing_token, created_at
		FROM snapshots WHERE tenant_id=$1 AND id=$2`, tenantID, snapshotID,
	).Scan(&s.ID, &s.TenantID, &s.SessionID, &s.Kind, &harnessType, &s.Version,
		&s.S3URI, &leaseID, &s.FencingToken, &s.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrNotFound
	}
	if err != nil {
		return s, err
	}
	if harnessType.Valid {
		s.HarnessType = harnessType.String
	}
	if leaseID.Valid {
		s.LeaseID = leaseID.String
	}
	return s, nil
}

func insertSnapshotTx(ctx context.Context, tx pgx.Tx, s *Snapshot) (string, int64, error) {
	if s.ID == "" {
		s.ID = NewID()
	}
	if s.CreatedAt.IsZero() {
		s.CreatedAt = time.Now().UTC()
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO snapshots (id, tenant_id, session_id, kind, harness_type, version, s3_uri, lease_id, fencing_token, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (session_id, kind, version) DO NOTHING`,
		s.ID, s.TenantID, s.SessionID, s.Kind, textOrNil(s.HarnessType),
		s.Version, s.S3URI, textOrNil(s.LeaseID), s.FencingToken, s.CreatedAt,
	)
	if err != nil {
		return "", 0, err
	}
	if tag.RowsAffected() == 1 {
		return s.ID, s.Version, nil
	}
	// Idempotent retry: the immutable row must describe the same object.
	var id, uri string
	if err := tx.QueryRow(ctx, `
		SELECT id, s3_uri FROM snapshots
		WHERE session_id=$1 AND kind=$2 AND version=$3`,
		s.SessionID, s.Kind, s.Version).Scan(&id, &uri); err != nil {
		return "", 0, err
	}
	if uri != s.S3URI {
		return "", 0, ErrConflict
	}
	return id, s.Version, nil
}

func (p *Postgres) CommitTurn(ctx context.Context, c TurnCommit) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, m := range c.Messages {
		parts, err := json.Marshal(m.Parts)
		if err != nil {
			return err
		}
		if m.CreatedAt.IsZero() {
			m.CreatedAt = time.Now().UTC()
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO messages (id, tenant_id, session_id, turn_id, role, parts_json, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT (id) DO NOTHING`,
			m.ID, m.TenantID, m.SessionID, textOrNil(m.TurnID), string(m.Role), parts, m.CreatedAt,
		); err != nil {
			return err
		}
	}

	for _, e := range c.Events {
		if e.At.IsZero() {
			e.At = time.Now().UTC()
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO events (id, tenant_id, session_id, turn_id, seq, kind, data_json, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
			ON CONFLICT (session_id, seq) DO NOTHING`,
			NewID(), e.TenantID, e.SessionID, textOrNil(e.TurnID), e.Seq, e.Kind, nullJSON(e.Data), e.At,
		); err != nil {
			return err
		}
	}

	var curWSID, curCPID, curHead, curNativeID, curNativeHarness pgtype.Text
	var curWSVer, curCPVer int64
	err = tx.QueryRow(ctx, `
		SELECT workspace_snapshot_id, checkpoint_snapshot_id, head_message_id,
		       workspace_version, checkpoint_version, native_id, native_harness
		FROM session_versions WHERE session_id=$1 FOR UPDATE`, c.SessionID,
	).Scan(&curWSID, &curCPID, &curHead, &curWSVer, &curCPVer, &curNativeID, &curNativeHarness)
	exists := true
	if errors.Is(err, pgx.ErrNoRows) {
		exists = false
		curWSVer, curCPVer = 0, 0
	} else if err != nil {
		return err
	}

	if c.WorkspaceID != "" {
		if c.ExpectedCheckpointVersion != curCPVer {
			return ErrConflict
		}
	} else if c.ExpectedWorkspaceVersion != curWSVer || c.ExpectedCheckpointVersion != curCPVer {
		return ErrConflict
	}

	wsID, wsVer := curWSID.String, curWSVer
	if c.WorkspaceID != "" {
		var curVer, quota int64
		var status string
		err := tx.QueryRow(ctx, `
			SELECT current_version, quota_bytes, status FROM workspaces
			WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, c.TenantID, c.WorkspaceID,
		).Scan(&curVer, &quota, &status)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if status == "deleted" {
			return ErrNotFound
		}
		if curVer != c.ExpectedWorkspaceVersion {
			return ErrConflict
		}
		if c.WorkspaceFencingToken != 0 {
			var leaseToken int64
			var leaseExpires time.Time
			err := tx.QueryRow(ctx, `
				SELECT fencing_token, expires_at FROM workspace_leases WHERE workspace_id=$1`,
				c.WorkspaceID).Scan(&leaseToken, &leaseExpires)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrConflict
			}
			if err != nil {
				return err
			}
			if leaseToken != c.WorkspaceFencingToken || !leaseExpires.After(time.Now()) {
				return ErrConflict
			}
		}
		if quota > 0 && c.WorkspaceSizeBytes > quota {
			return ErrConflict
		}
		snapID := "wss_" + NewID()[:16]
		if _, err := tx.Exec(ctx, `
			INSERT INTO workspace_snapshots
				(id, tenant_id, workspace_id, version, manifest_uri, size_bytes, file_count, fencing_token, turn_id)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			snapID, c.TenantID, c.WorkspaceID, curVer+1, c.WorkspaceManifestURI,
			c.WorkspaceSizeBytes, c.WorkspaceFileCount, c.WorkspaceFencingToken, textOrNil(c.TurnID),
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE workspaces
			SET current_version=$3, current_snapshot_id=$4, used_bytes=$5, updated_at=now()
			WHERE tenant_id=$1 AND id=$2`,
			c.TenantID, c.WorkspaceID, curVer+1, snapID, c.WorkspaceSizeBytes,
		); err != nil {
			return err
		}
	} else if c.WorkspaceSnapshot != nil {
		if c.WorkspaceSnapshot.Version <= 0 {
			c.WorkspaceSnapshot.Version = curWSVer + 1
		}
		if c.WorkspaceSnapshot.Version <= curWSVer {
			return ErrConflict
		}
		id, ver, err := insertSnapshotTx(ctx, tx, c.WorkspaceSnapshot)
		if err != nil {
			return err
		}
		wsID, wsVer = id, ver
	}

	cpID, cpVer := curCPID.String, curCPVer
	if c.CheckpointSnapshot != nil {
		if c.CheckpointSnapshot.Version <= 0 {
			c.CheckpointSnapshot.Version = curCPVer + 1
		}
		if c.CheckpointSnapshot.Version <= curCPVer {
			return ErrConflict
		}
		id, ver, err := insertSnapshotTx(ctx, tx, c.CheckpointSnapshot)
		if err != nil {
			return err
		}
		cpID, cpVer = id, ver
	}

	head := c.HeadMessageID
	if head == "" && len(c.Messages) > 0 {
		head = c.Messages[len(c.Messages)-1].ID
	}
	if head == "" && curHead.Valid {
		head = curHead.String
	}

	nativeID, nativeHarness := curNativeID.String, curNativeHarness.String
	if c.NativeID != "" {
		nativeID, nativeHarness = c.NativeID, c.NativeHarness
	}
	if exists {
		if _, err := tx.Exec(ctx, `
			UPDATE session_versions
			SET workspace_snapshot_id=$2, checkpoint_snapshot_id=$3, head_message_id=$4,
			    workspace_version=$5, checkpoint_version=$6,
			    native_id=$7, native_harness=$8, updated_at=now()
			WHERE session_id=$1`,
			c.SessionID, textOrNil(wsID), textOrNil(cpID), textOrNil(head), wsVer, cpVer,
			textOrNil(nativeID), textOrNil(nativeHarness),
		); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `
			INSERT INTO session_versions
				(session_id, tenant_id, workspace_snapshot_id, checkpoint_snapshot_id, head_message_id,
				 workspace_version, checkpoint_version, native_id, native_harness)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			c.SessionID, c.TenantID, textOrNil(wsID), textOrNil(cpID), textOrNil(head), wsVer, cpVer,
			textOrNil(nativeID), textOrNil(nativeHarness),
		); err != nil {
			return err
		}
	}

	status := c.Status
	if status == "" {
		status = contracts.TurnDone
	}
	finished := c.FinishedAt
	if finished == nil {
		now := time.Now().UTC()
		finished = &now
	}
	tag, err := tx.Exec(ctx, `
		UPDATE turns SET status=$3, finished_at=$4
		WHERE tenant_id=$1 AND id=$2`, c.TenantID, c.TurnID, string(status), *finished)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}

	if c.Usage != nil {
		rec := *c.Usage
		if rec.ID == "" {
			rec.ID = "use_" + NewID()[:16]
		}
		agentID := rec.AgentID
		if agentID == "" {
			agentID = c.AgentID
		}
		model := rec.Model
		if model == "" {
			model = c.Model
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO usage_ledger
				(id, tenant_id, session_id, turn_id, agent_id, model,
				 input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,now())`,
			rec.ID, c.TenantID, c.SessionID, c.TurnID, textOrNil(agentID), textOrNil(model),
			rec.InputTokens, rec.OutputTokens, rec.CacheReadTokens, rec.CacheWriteTokens,
		); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE sessions SET updated_at=now() WHERE tenant_id=$1 AND id=$2`,
		c.TenantID, c.SessionID); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (p *Postgres) GetSessionVersion(ctx context.Context, tenantID, sessionID string) (SessionVersion, error) {
	var v SessionVersion
	var wsID, cpID, head, nativeID, nativeHarness pgtype.Text
	err := p.pool.QueryRow(ctx, `
		SELECT session_id, tenant_id, workspace_snapshot_id, checkpoint_snapshot_id,
		       head_message_id, workspace_version, checkpoint_version, native_id, native_harness, updated_at
		FROM session_versions WHERE tenant_id=$1 AND session_id=$2`,
		tenantID, sessionID,
	).Scan(&v.SessionID, &v.TenantID, &wsID, &cpID, &head, &v.WorkspaceVersion, &v.CheckpointVersion,
		&nativeID, &nativeHarness, &v.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, ErrNotFound
	}
	if err != nil {
		return v, err
	}
	if wsID.Valid {
		v.WorkspaceSnapshotID = wsID.String
	}
	if cpID.Valid {
		v.CheckpointSnapshotID = cpID.String
	}
	if head.Valid {
		v.HeadMessageID = head.String
	}
	if nativeID.Valid {
		v.NativeID = nativeID.String
	}
	if nativeHarness.Valid {
		v.NativeHarness = nativeHarness.String
	}
	return v, nil
}

func (p *Postgres) UpsertLease(ctx context.Context, l Lease) error {
	if l.UpdatedAt.IsZero() {
		l.UpdatedAt = time.Now().UTC()
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO session_leases
			(session_id, tenant_id, claim_name, pod_fqdn, lease_id, fencing_token, expires_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (session_id) DO UPDATE SET
			tenant_id=EXCLUDED.tenant_id,
			claim_name=EXCLUDED.claim_name,
			pod_fqdn=EXCLUDED.pod_fqdn,
			lease_id=EXCLUDED.lease_id,
			fencing_token=GREATEST(session_leases.fencing_token, EXCLUDED.fencing_token),
			expires_at=EXCLUDED.expires_at,
			updated_at=now()`,
		l.SessionID, l.TenantID, l.ClaimName, l.PodFQDN, l.LeaseID,
		l.FencingToken, l.ExpiresAt, l.UpdatedAt,
	)
	return err
}

func (p *Postgres) GetLease(ctx context.Context, sessionID string) (Lease, error) {
	var l Lease
	err := p.pool.QueryRow(ctx, `
		SELECT session_id, tenant_id, claim_name, pod_fqdn, lease_id, fencing_token, expires_at, updated_at
		FROM session_leases WHERE session_id=$1`, sessionID,
	).Scan(&l.SessionID, &l.TenantID, &l.ClaimName, &l.PodFQDN, &l.LeaseID, &l.FencingToken, &l.ExpiresAt, &l.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, ErrNotFound
	}
	return l, err
}

func (p *Postgres) DeleteLease(ctx context.Context, sessionID string) error {
	_, err := p.pool.Exec(ctx, `DELETE FROM session_leases WHERE session_id=$1`, sessionID)
	return err
}

func (p *Postgres) ListExpiredLeases(ctx context.Context, now time.Time) ([]Lease, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT session_id, tenant_id, claim_name, pod_fqdn, lease_id, fencing_token, expires_at, updated_at
		FROM session_leases WHERE expires_at < $1 ORDER BY expires_at ASC LIMIT 100`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Lease
	for rows.Next() {
		var l Lease
		if err := rows.Scan(&l.SessionID, &l.TenantID, &l.ClaimName, &l.PodFQDN, &l.LeaseID, &l.FencingToken, &l.ExpiresAt, &l.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func lockSessionTx(ctx context.Context, tx pgx.Tx, tenantID, sessionID string) error {
	var id string
	err := tx.QueryRow(ctx, `
		SELECT id FROM sessions WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
		tenantID, sessionID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func nextEventSeqTx(ctx context.Context, tx pgx.Tx, tenantID, sessionID string) (int64, error) {
	var seq int64
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(seq),0)+1 FROM events
		WHERE tenant_id=$1 AND session_id=$2`, tenantID, sessionID).Scan(&seq)
	return seq, err
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func (p *Postgres) SubmitTurn(ctx context.Context, t contracts.Turn, msg contracts.Message, ev contracts.Event) (contracts.Event, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return ev, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockSessionTx(ctx, tx, t.TenantID, t.SessionID); err != nil {
		return ev, err
	}
	seq, err := nextEventSeqTx(ctx, tx, t.TenantID, t.SessionID)
	if err != nil {
		return ev, err
	}
	ev.Seq = seq

	now := time.Now().UTC()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = now
	}
	if ev.At.IsZero() {
		ev.At = now
	}
	msg.TenantID, msg.SessionID, msg.TurnID = t.TenantID, t.SessionID, t.ID
	ev.TenantID, ev.SessionID, ev.TurnID = t.TenantID, t.SessionID, t.ID

	if _, err := tx.Exec(ctx, `
		INSERT INTO turns (id, tenant_id, session_id, actor_id, status, client_msg_id, created_at, finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		t.ID, t.TenantID, t.SessionID, t.ActorID, string(t.Status),
		textOrNil(t.ClientMsgID), t.CreatedAt, timeOrNil(t.FinishedAt),
	); err != nil {
		if isUniqueViolation(err) {
			return ev, ErrConflict
		}
		return ev, err
	}

	parts, err := json.Marshal(msg.Parts)
	if err != nil {
		return ev, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO messages (id, tenant_id, session_id, turn_id, role, parts_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		msg.ID, msg.TenantID, msg.SessionID, textOrNil(msg.TurnID), string(msg.Role), parts, msg.CreatedAt,
	); err != nil {
		return ev, err
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO events (id, tenant_id, session_id, turn_id, seq, kind, data_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		NewID(), ev.TenantID, ev.SessionID, textOrNil(ev.TurnID), ev.Seq, ev.Kind, nullJSON(ev.Data), ev.At,
	); err != nil {
		return ev, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE sessions SET updated_at=now() WHERE tenant_id=$1 AND id=$2`,
		t.TenantID, t.SessionID); err != nil {
		return ev, err
	}

	if err := tx.Commit(ctx); err != nil {
		return ev, err
	}
	return ev, nil
}

func (p *Postgres) AppendSessionEvent(ctx context.Context, ev contracts.Event) (contracts.Event, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return ev, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockSessionTx(ctx, tx, ev.TenantID, ev.SessionID); err != nil {
		return ev, err
	}
	seq, err := nextEventSeqTx(ctx, tx, ev.TenantID, ev.SessionID)
	if err != nil {
		return ev, err
	}
	ev.Seq = seq
	if ev.At.IsZero() {
		ev.At = time.Now().UTC()
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO events (id, tenant_id, session_id, turn_id, seq, kind, data_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		NewID(), ev.TenantID, ev.SessionID, textOrNil(ev.TurnID), ev.Seq, ev.Kind, nullJSON(ev.Data), ev.At,
	); err != nil {
		return ev, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sessions SET updated_at=now() WHERE tenant_id=$1 AND id=$2`,
		ev.TenantID, ev.SessionID); err != nil {
		return ev, err
	}
	if err := tx.Commit(ctx); err != nil {
		return ev, err
	}
	return ev, nil
}

func (p *Postgres) ActiveTurn(ctx context.Context, tenantID, sessionID string) (contracts.Turn, error) {
	t, err := scanTurn(p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, session_id, actor_id, status, client_msg_id, created_at, finished_at
		FROM turns
		WHERE tenant_id=$1 AND session_id=$2 AND status IN ('queued','running')
		ORDER BY created_at DESC LIMIT 1`, tenantID, sessionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

// ---- Workspace methods ----

func scanWorkspace(row scanner) (contracts.Workspace, error) {
	var w contracts.Workspace
	var status string
	var snapshotID pgtype.Text
	var deletedAt pgtype.Timestamptz
	if err := row.Scan(
		&w.ID, &w.TenantID, &w.OwnerID, &w.Name, &w.Slug, &status,
		&w.CurrentVersion, &snapshotID, &w.QuotaBytes, &w.UsedBytes,
		&w.CreatedAt, &w.UpdatedAt, &deletedAt,
	); err != nil {
		return w, err
	}
	w.Status = status
	if snapshotID.Valid {
		w.CurrentSnapshotID = snapshotID.String
	}
	return w, nil
}

const workspaceCols = `id, tenant_id, owner_id, name, slug, status, current_version,
	current_snapshot_id, quota_bytes, used_bytes, created_at, updated_at, deleted_at`

func (p *Postgres) CreateWorkspace(ctx context.Context, w contracts.Workspace) error {
	now := time.Now().UTC()
	if w.CreatedAt.IsZero() {
		w.CreatedAt = now
	}
	if w.UpdatedAt.IsZero() {
		w.UpdatedAt = w.CreatedAt
	}
	if w.Status == "" {
		w.Status = "active"
	}
	if w.QuotaBytes <= 0 {
		w.QuotaBytes = 2 << 30
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO workspaces (id, tenant_id, owner_id, name, slug, status, quota_bytes, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		w.ID, w.TenantID, w.OwnerID, w.Name, w.Slug, w.Status, w.QuotaBytes, w.CreatedAt, w.UpdatedAt)
	if isUniqueViolation(err) {
		return ErrConflict
	}
	return err
}

func (p *Postgres) GetWorkspace(ctx context.Context, tenantID, workspaceID string) (contracts.Workspace, error) {
	w, err := scanWorkspace(p.pool.QueryRow(ctx, `
		SELECT `+workspaceCols+` FROM workspaces
		WHERE tenant_id=$1 AND id=$2 AND status <> 'deleted'`, tenantID, workspaceID))
	if errors.Is(err, pgx.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (p *Postgres) GetWorkspaceBySlug(ctx context.Context, tenantID, slug string) (contracts.Workspace, error) {
	w, err := scanWorkspace(p.pool.QueryRow(ctx, `
		SELECT `+workspaceCols+` FROM workspaces
		WHERE tenant_id=$1 AND slug=$2 AND status <> 'deleted'`, tenantID, slug))
	if errors.Is(err, pgx.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (p *Postgres) ListWorkspaces(ctx context.Context, tenantID string) ([]contracts.Workspace, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+workspaceCols+` FROM workspaces
		WHERE tenant_id=$1 AND status <> 'deleted'
		ORDER BY (slug = 'default') DESC, updated_at DESC`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Workspace
	for rows.Next() {
		w, err := scanWorkspace(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (p *Postgres) UpdateWorkspaceName(ctx context.Context, tenantID, workspaceID, name string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE workspaces SET name=$3, updated_at=now()
		WHERE tenant_id=$1 AND id=$2 AND status <> 'deleted'`,
		tenantID, workspaceID, name)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) DeleteWorkspace(ctx context.Context, tenantID, workspaceID string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var status string
	err = tx.QueryRow(ctx, `
		SELECT status FROM workspaces WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
		tenantID, workspaceID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) || status == "deleted" {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	var activeLease bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM workspace_leases WHERE workspace_id=$1 AND expires_at > now())`,
		workspaceID).Scan(&activeLease); err != nil {
		return err
	}
	if activeLease {
		return ErrConflict
	}
	if _, err := tx.Exec(ctx, `
		UPDATE workspaces SET status='deleted', deleted_at=now(), updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, workspaceID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p *Postgres) EnsureDefaultWorkspace(ctx context.Context, tenantID, ownerID string) (contracts.Workspace, error) {
	if w, err := p.GetWorkspaceBySlug(ctx, tenantID, "default"); err == nil {
		return w, nil
	} else if !errors.Is(err, ErrNotFound) {
		return contracts.Workspace{}, err
	}
	if ownerID == "" {
		return contracts.Workspace{}, fmt.Errorf("store: default workspace needs an owner")
	}
	id := "ws_" + NewID()[:16]
	now := time.Now().UTC()
	_, err := p.pool.Exec(ctx, `
		INSERT INTO workspaces (id, tenant_id, owner_id, name, slug, status, quota_bytes, created_at, updated_at)
		VALUES ($1,$2,$3,'默认工作区','default','active',$4,$5,$5)
		ON CONFLICT (tenant_id, slug) WHERE deleted_at IS NULL DO NOTHING`,
		id, tenantID, ownerID, int64(2<<30), now)
	if err != nil && !isUniqueViolation(err) {
		return contracts.Workspace{}, err
	}
	return p.GetWorkspaceBySlug(ctx, tenantID, "default")
}

func (p *Postgres) SetSessionWorkspace(ctx context.Context, tenantID, sessionID, workspaceID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE sessions SET workspace_id=$3, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, sessionID, workspaceID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func scanWorkspaceSnapshot(row scanner) (contracts.WorkspaceSnapshot, error) {
	var s contracts.WorkspaceSnapshot
	var turnID pgtype.Text
	if err := row.Scan(
		&s.ID, &s.TenantID, &s.WorkspaceID, &s.Version, &s.ManifestURI,
		&s.SizeBytes, &s.FileCount, &s.FencingToken, &turnID, &s.CreatedAt,
	); err != nil {
		return s, err
	}
	if turnID.Valid {
		s.TurnID = turnID.String
	}
	return s, nil
}

func (p *Postgres) GetWorkspaceSnapshot(ctx context.Context, tenantID, snapshotID string) (contracts.WorkspaceSnapshot, error) {
	s, err := scanWorkspaceSnapshot(p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, workspace_id, version, manifest_uri, size_bytes,
		       file_count, fencing_token, turn_id, created_at
		FROM workspace_snapshots WHERE tenant_id=$1 AND id=$2`, tenantID, snapshotID))
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrNotFound
	}
	return s, err
}

func (p *Postgres) ListWorkspaceSnapshots(ctx context.Context, tenantID, workspaceID string, limit int) ([]contracts.WorkspaceSnapshot, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, workspace_id, version, manifest_uri, size_bytes,
		       file_count, fencing_token, turn_id, created_at
		FROM workspace_snapshots
		WHERE tenant_id=$1 AND workspace_id=$2
		ORDER BY version DESC LIMIT $3`, tenantID, workspaceID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.WorkspaceSnapshot
	for rows.Next() {
		s, err := scanWorkspaceSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) CommitWorkspaceVersion(ctx context.Context, c contracts.WorkspaceVersionCommit) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var curVer, quota int64
	var status string
	err = tx.QueryRow(ctx, `
		SELECT current_version, quota_bytes, status FROM workspaces
		WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, c.TenantID, c.WorkspaceID,
	).Scan(&curVer, &quota, &status)
	if errors.Is(err, pgx.ErrNoRows) || status == "deleted" {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if curVer != c.ExpectedVersion {
		return ErrConflict
	}
	if c.FencingToken != 0 {
		var leaseToken int64
		var leaseExpires time.Time
		err := tx.QueryRow(ctx, `
			SELECT fencing_token, expires_at FROM workspace_leases WHERE workspace_id=$1`,
			c.WorkspaceID).Scan(&leaseToken, &leaseExpires)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return err
		}
		if leaseToken != c.FencingToken || !leaseExpires.After(time.Now()) {
			return ErrConflict
		}
	}
	if quota > 0 && c.SizeBytes > quota {
		return ErrConflict
	}
	snapID := "wss_" + NewID()[:16]
	if _, err := tx.Exec(ctx, `
		INSERT INTO workspace_snapshots
			(id, tenant_id, workspace_id, version, manifest_uri, size_bytes, file_count, fencing_token)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		snapID, c.TenantID, c.WorkspaceID, curVer+1, c.ManifestURI,
		c.SizeBytes, c.FileCount, c.FencingToken); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE workspaces
		SET current_version=$3, current_snapshot_id=$4, used_bytes=$5, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		c.TenantID, c.WorkspaceID, curVer+1, snapID, c.SizeBytes); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p *Postgres) AcquireWorkspaceLease(ctx context.Context, l contracts.WorkspaceLease) (contracts.WorkspaceLease, error) {
	if l.ExpiresAt.IsZero() {
		l.ExpiresAt = time.Now().UTC().Add(time.Minute)
	}
	var token int64
	err := p.pool.QueryRow(ctx, `
		INSERT INTO workspace_leases
			(workspace_id, tenant_id, holder_id, session_id, turn_id, fencing_token, expires_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,1,$6,now())
		ON CONFLICT (workspace_id) DO UPDATE SET
			tenant_id=EXCLUDED.tenant_id,
			holder_id=EXCLUDED.holder_id,
			session_id=EXCLUDED.session_id,
			turn_id=EXCLUDED.turn_id,
			fencing_token=workspace_leases.fencing_token + 1,
			expires_at=EXCLUDED.expires_at,
			updated_at=now()
		WHERE workspace_leases.expires_at < now()
		   OR (workspace_leases.session_id = EXCLUDED.session_id
		       AND workspace_leases.turn_id = EXCLUDED.turn_id)
		RETURNING fencing_token`,
		l.WorkspaceID, l.TenantID, l.HolderID,
		textOrNil(l.SessionID), textOrNil(l.TurnID), l.ExpiresAt,
	).Scan(&token)
	if errors.Is(err, pgx.ErrNoRows) {
		return contracts.WorkspaceLease{}, ErrConflict
	}
	if err != nil {
		return contracts.WorkspaceLease{}, err
	}
	l.FencingToken = token
	l.UpdatedAt = time.Now().UTC()
	return l, nil
}

func (p *Postgres) RenewWorkspaceLease(ctx context.Context, workspaceID string, fencingToken int64, expiresAt time.Time) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE workspace_leases SET expires_at=$3, updated_at=now()
		WHERE workspace_id=$1 AND fencing_token=$2`, workspaceID, fencingToken, expiresAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ReleaseWorkspaceLease(ctx context.Context, workspaceID string, fencingToken int64) error {
	if fencingToken == 0 {
		_, err := p.pool.Exec(ctx, `DELETE FROM workspace_leases WHERE workspace_id=$1`, workspaceID)
		return err
	}
	_, err := p.pool.Exec(ctx, `
		DELETE FROM workspace_leases WHERE workspace_id=$1 AND fencing_token=$2`,
		workspaceID, fencingToken)
	return err
}

func (p *Postgres) GetWorkspaceLease(ctx context.Context, workspaceID string) (contracts.WorkspaceLease, error) {
	var l contracts.WorkspaceLease
	var holderID, sessionID, turnID pgtype.Text
	err := p.pool.QueryRow(ctx, `
		SELECT workspace_id, tenant_id, holder_id, session_id, turn_id, fencing_token, expires_at, updated_at
		FROM workspace_leases WHERE workspace_id=$1`, workspaceID,
	).Scan(&l.WorkspaceID, &l.TenantID, &holderID, &sessionID, &turnID,
		&l.FencingToken, &l.ExpiresAt, &l.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, ErrNotFound
	}
	if err != nil {
		return l, err
	}
	l.HolderID = holderID.String
	l.SessionID = sessionID.String
	l.TurnID = turnID.String
	return l, nil
}

func (p *Postgres) RecoverStaleState(ctx context.Context) (int, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `
		UPDATE turns t SET status='failed', finished_at=now()
		WHERE t.status='running' AND NOT EXISTS (
			SELECT 1 FROM sessions s
			JOIN workspace_leases l ON l.workspace_id = s.workspace_id
			WHERE s.tenant_id = t.tenant_id AND s.id = t.session_id AND l.expires_at > now()
		)`)
	if err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM workspace_leases WHERE expires_at < now()`); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM session_leases WHERE expires_at < now()`); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

func (p *Postgres) MarkTurnRunning(ctx context.Context, tenantID, turnID string) (bool, error) {
	tag, err := p.pool.Exec(ctx, `
		UPDATE turns SET status='running'
		WHERE tenant_id=$1 AND id=$2 AND status='queued'`, tenantID, turnID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		var exists bool
		if err := p.pool.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM turns WHERE tenant_id=$1 AND id=$2)`,
			tenantID, turnID).Scan(&exists); err != nil {
			return false, err
		}
		if !exists {
			return false, ErrNotFound
		}
		return false, nil
	}
	return true, nil
}

func (p *Postgres) ListAllWorkspaces(ctx context.Context) ([]contracts.Workspace, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+workspaceCols+` FROM workspaces ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Workspace
	for rows.Next() {
		w, err := scanWorkspace(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (p *Postgres) PruneWorkspaceSnapshots(ctx context.Context, tenantID, workspaceID string, keep int) ([]contracts.WorkspaceSnapshot, error) {
	if keep <= 0 {
		keep = 20
	}
	rows, err := p.pool.Query(ctx, `
		WITH ranked AS (
			SELECT id, row_number() OVER (ORDER BY version DESC) AS rn
			FROM workspace_snapshots
			WHERE tenant_id=$1 AND workspace_id=$2
		)
		DELETE FROM workspace_snapshots ws
		USING ranked r
		WHERE ws.id = r.id AND r.rn > $3
		RETURNING ws.id, ws.tenant_id, ws.workspace_id, ws.version, ws.manifest_uri,
		          ws.size_bytes, ws.file_count, ws.fencing_token, ws.turn_id, ws.created_at`,
		tenantID, workspaceID, keep)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.WorkspaceSnapshot
	for rows.Next() {
		s, err := scanWorkspaceSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) GetAgent(ctx context.Context, tenantID, agentID string) (contracts.Agent, error) {
	var a contracts.Agent
	var model, systemPrompt pgtype.Text
	var policyRaw []byte
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, name, harness_type, model, system_prompt,
		       COALESCE(policy_json, '{}'::jsonb), created_at, updated_at
		FROM agents WHERE tenant_id=$1 AND id=$2`, tenantID, agentID,
	).Scan(&a.ID, &a.TenantID, &a.Name, &a.HarnessType, &model,
		&systemPrompt, &policyRaw, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNotFound
	}
	if err != nil {
		return a, err
	}
	if model.Valid {
		a.Model = model.String
	}
	if systemPrompt.Valid {
		a.SystemPrompt = systemPrompt.String
	}
	if len(policyRaw) > 0 {
		_ = json.Unmarshal(policyRaw, &a.Policy)
	}
	return a, nil
}

func (p *Postgres) CreateSkill(ctx context.Context, skill contracts.Skill, version contracts.SkillVersion) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	now := time.Now().UTC()
	if skill.CreatedAt.IsZero() {
		skill.CreatedAt = now
	}
	if skill.ID == "" {
		skill.ID = "sk_" + NewID()[:16]
	}
	if version.ID == "" {
		version.ID = "skv_" + NewID()[:16]
	}
	if version.Files == nil {
		version.Files = []contracts.SkillFile{}
	}
	files, err := json.Marshal(version.Files)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO skills (id, tenant_id, name, description, current_version, created_by, created_at, updated_at)
		VALUES ($1,$2,$3,$4,1,$5,$6,$6)`,
		skill.ID, skill.TenantID, skill.Name, skill.Description, textOrNil(skill.CreatedBy), skill.CreatedAt)
	if isUniqueViolation(err) {
		return ErrConflict
	}
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO skill_versions (id, tenant_id, skill_id, version, instructions_md, files_json, created_at)
		VALUES ($1,$2,$3,1,$4,$5,$6)`,
		version.ID, skill.TenantID, skill.ID, version.InstructionsMD, files, now)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p *Postgres) GetSkill(ctx context.Context, tenantID, skillID string) (contracts.Skill, error) {
	var s contracts.Skill
	var createdBy pgtype.Text
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, name, description, current_version, created_by, created_at, updated_at
		FROM skills WHERE tenant_id=$1 AND id=$2`, tenantID, skillID,
	).Scan(&s.ID, &s.TenantID, &s.Name, &s.Description, &s.CurrentVersion,
		&createdBy, &s.CreatedAt, &s.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrNotFound
	}
	if err != nil {
		return s, err
	}
	if createdBy.Valid {
		s.CreatedBy = createdBy.String
	}
	return s, nil
}

func (p *Postgres) ListSkills(ctx context.Context, tenantID string) ([]contracts.Skill, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, name, description, current_version, created_by, created_at, updated_at
		FROM skills WHERE tenant_id=$1 ORDER BY name`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Skill
	for rows.Next() {
		var s contracts.Skill
		var createdBy pgtype.Text
		if err := rows.Scan(&s.ID, &s.TenantID, &s.Name, &s.Description,
			&s.CurrentVersion, &createdBy, &s.CreatedAt, &s.UpdatedAt); err != nil {
			return nil, err
		}
		if createdBy.Valid {
			s.CreatedBy = createdBy.String
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) GetSkillVersion(ctx context.Context, tenantID, skillID string, version int64) (contracts.SkillVersion, error) {
	var v contracts.SkillVersion
	var files []byte
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, skill_id, version, instructions_md, files_json, created_at
		FROM skill_versions
		WHERE tenant_id=$1 AND skill_id=$2 AND version=$3`,
		tenantID, skillID, version,
	).Scan(&v.ID, &v.TenantID, &v.SkillID, &v.Version, &v.InstructionsMD, &files, &v.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, ErrNotFound
	}
	if err != nil {
		return v, err
	}
	if len(files) > 0 {
		_ = json.Unmarshal(files, &v.Files)
	}
	if v.Files == nil {
		v.Files = []contracts.SkillFile{}
	}
	return v, nil
}

func (p *Postgres) AddSkillVersion(ctx context.Context, tenantID, skillID, description string, version contracts.SkillVersion) (contracts.Skill, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return contracts.Skill{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var curVer int64
	err = tx.QueryRow(ctx, `
		SELECT current_version FROM skills WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
		tenantID, skillID).Scan(&curVer)
	if errors.Is(err, pgx.ErrNoRows) {
		return contracts.Skill{}, ErrNotFound
	}
	if err != nil {
		return contracts.Skill{}, err
	}
	now := time.Now().UTC()
	if version.ID == "" {
		version.ID = "skv_" + NewID()[:16]
	}
	if version.Files == nil {
		version.Files = []contracts.SkillFile{}
	}
	files, err := json.Marshal(version.Files)
	if err != nil {
		return contracts.Skill{}, err
	}
	next := curVer + 1
	if _, err := tx.Exec(ctx, `
		INSERT INTO skill_versions (id, tenant_id, skill_id, version, instructions_md, files_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		version.ID, tenantID, skillID, next, version.InstructionsMD, files, now); err != nil {
		return contracts.Skill{}, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE skills SET description=$3, current_version=$4, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, skillID, description, next); err != nil {
		return contracts.Skill{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return contracts.Skill{}, err
	}
	return p.GetSkill(ctx, tenantID, skillID)
}

func (p *Postgres) DeleteSkill(ctx context.Context, tenantID, skillID string) error {
	tag, err := p.pool.Exec(ctx, `
		DELETE FROM skills WHERE tenant_id=$1 AND id=$2`, tenantID, skillID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ForkSession(ctx context.Context, in contracts.ForkSessionInput) (contracts.Session, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return contracts.Session{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var agentID string
	var workspaceID pgtype.Text
	err = tx.QueryRow(ctx, `
		SELECT agent_id, workspace_id FROM sessions
		WHERE tenant_id=$1 AND id=$2 FOR SHARE`,
		in.TenantID, in.SourceSessionID).Scan(&agentID, &workspaceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return contracts.Session{}, ErrNotFound
	}
	if err != nil {
		return contracts.Session{}, err
	}
	now := time.Now().UTC()
	if _, err := tx.Exec(ctx, `
		INSERT INTO sessions (id, tenant_id, agent_id, owner_id, status, title, workspace_id, created_at, updated_at)
		VALUES ($1,$2,$3,$4,'created',$5,$6,$7,$7)`,
		in.NewSessionID, in.TenantID, agentID, in.OwnerID, textOrNil(in.NewTitle),
		textOrNil(in.WorkspaceID), now); err != nil {
		return contracts.Session{}, err
	}

	type srcTurn struct {
		ID         string
		ActorID    string
		Status     string
		ClientMsg  pgtype.Text
		CreatedAt  time.Time
		FinishedAt pgtype.Timestamptz
	}
	rows, err := tx.Query(ctx, `
		SELECT id, actor_id, status, client_msg_id, created_at, finished_at
		FROM turns WHERE tenant_id=$1 AND session_id=$2 ORDER BY created_at`,
		in.TenantID, in.SourceSessionID)
	if err != nil {
		return contracts.Session{}, err
	}
	var turns []srcTurn
	for rows.Next() {
		var t srcTurn
		if err := rows.Scan(&t.ID, &t.ActorID, &t.Status, &t.ClientMsg, &t.CreatedAt, &t.FinishedAt); err != nil {
			rows.Close()
			return contracts.Session{}, err
		}
		turns = append(turns, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return contracts.Session{}, err
	}

	turnMap := map[string]string{}
	for _, t := range turns {
		newID := "turn_" + NewID()[:16]
		turnMap[t.ID] = newID
		var finished any
		if t.FinishedAt.Valid {
			finished = t.FinishedAt.Time
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO turns (id, tenant_id, session_id, actor_id, status, client_msg_id, created_at, finished_at)
			VALUES ($1,$2,$3,$4,$5,NULL,$6,$7)`,
			newID, in.TenantID, in.NewSessionID, t.ActorID, t.Status, t.CreatedAt, finished); err != nil {
			return contracts.Session{}, err
		}
	}

	type srcMsg struct {
		ID        string
		TurnID    pgtype.Text
		Role      string
		Parts     []byte
		CreatedAt time.Time
	}
	rows, err = tx.Query(ctx, `
		SELECT id, turn_id, role, parts_json, created_at
		FROM messages WHERE tenant_id=$1 AND session_id=$2 ORDER BY created_at`,
		in.TenantID, in.SourceSessionID)
	if err != nil {
		return contracts.Session{}, err
	}
	var msgs []srcMsg
	for rows.Next() {
		var m srcMsg
		if err := rows.Scan(&m.ID, &m.TurnID, &m.Role, &m.Parts, &m.CreatedAt); err != nil {
			rows.Close()
			return contracts.Session{}, err
		}
		msgs = append(msgs, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return contracts.Session{}, err
	}
	for _, m := range msgs {
		turnID := ""
		if m.TurnID.Valid {
			if mapped, ok := turnMap[m.TurnID.String]; ok {
				turnID = mapped
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO messages (id, tenant_id, session_id, turn_id, role, parts_json, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7)`,
			"msg_"+NewID()[:16], in.TenantID, in.NewSessionID, textOrNil(turnID),
			m.Role, m.Parts, m.CreatedAt); err != nil {
			return contracts.Session{}, err
		}
	}

	type srcEvent struct {
		Seq       int64
		TurnID    pgtype.Text
		Kind      string
		Data      []byte
		CreatedAt time.Time
	}
	rows, err = tx.Query(ctx, `
		SELECT seq, turn_id, kind, COALESCE(data_json, 'null'::jsonb), created_at
		FROM events WHERE tenant_id=$1 AND session_id=$2 ORDER BY seq`,
		in.TenantID, in.SourceSessionID)
	if err != nil {
		return contracts.Session{}, err
	}
	var events []srcEvent
	for rows.Next() {
		var e srcEvent
		var data pgtype.Text
		_ = data
		var dataBytes []byte
		if err := rows.Scan(&e.Seq, &e.TurnID, &e.Kind, &dataBytes, &e.CreatedAt); err != nil {
			rows.Close()
			return contracts.Session{}, err
		}
		e.Data = dataBytes
		events = append(events, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return contracts.Session{}, err
	}
	for _, e := range events {
		turnID := ""
		if e.TurnID.Valid {
			if mapped, ok := turnMap[e.TurnID.String]; ok {
				turnID = mapped
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO events (id, tenant_id, session_id, turn_id, seq, kind, data_json, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			NewID(), in.TenantID, in.NewSessionID, textOrNil(turnID), e.Seq, e.Kind,
			nullJSON(e.Data), e.CreatedAt); err != nil {
			return contracts.Session{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return contracts.Session{}, err
	}
	sess := contracts.Session{
		ID: in.NewSessionID, TenantID: in.TenantID, AgentID: agentID, OwnerID: in.OwnerID,
		WorkspaceID: in.WorkspaceID, Status: contracts.SessionCreated, Title: in.NewTitle,
		CreatedAt: now, UpdatedAt: now,
	}
	return sess, nil
}

func (p *Postgres) ListUsage(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.UsageRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	query := `SELECT id, tenant_id, session_id, turn_id, agent_id, model,
	                 input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, created_at
	          FROM usage_ledger WHERE tenant_id=$1`
	args := []any{tenantID}
	if sessionID != "" {
		query += ` AND session_id=$2`
		args = append(args, sessionID)
	}
	query += ` ORDER BY created_at DESC LIMIT $` + fmt.Sprint(len(args)+1)
	args = append(args, limit)
	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.UsageRecord
	for rows.Next() {
		var r contracts.UsageRecord
		var sid, tid, agentID, model pgtype.Text
		if err := rows.Scan(&r.ID, &r.TenantID, &sid, &tid, &agentID, &model,
			&r.InputTokens, &r.OutputTokens, &r.CacheReadTokens, &r.CacheWriteTokens, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.SessionID = sid.String
		r.TurnID = tid.String
		r.AgentID = agentID.String
		r.Model = model.String
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *Postgres) UsageTotals(ctx context.Context, tenantID string) (contracts.UsageTotals, error) {
	var t contracts.UsageTotals
	err := p.pool.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0),
		       COALESCE(SUM(cache_read_tokens),0), COALESCE(SUM(cache_write_tokens),0)
		FROM usage_ledger WHERE tenant_id=$1`, tenantID,
	).Scan(&t.Records, &t.InputTokens, &t.OutputTokens, &t.CacheReadTokens, &t.CacheWriteTokens)
	return t, err
}

func (p *Postgres) AppendAudit(ctx context.Context, e contracts.AuditEntry) error {
	if e.ID == "" {
		e.ID = "aud_" + NewID()[:16]
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO audit_log (id, tenant_id, actor_id, action, target, detail_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		e.ID, e.TenantID, e.ActorID, e.Action, e.Target, nullJSON(json.RawMessage(e.Detail)), e.CreatedAt)
	return err
}

func (p *Postgres) ListAudit(ctx context.Context, tenantID string, limit int) ([]contracts.AuditEntry, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, actor_id, action, target, COALESCE(detail_json::text, '{}'), created_at
		FROM audit_log WHERE tenant_id=$1
		ORDER BY created_at DESC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.AuditEntry
	for rows.Next() {
		var e contracts.AuditEntry
		if err := rows.Scan(&e.ID, &e.TenantID, &e.ActorID, &e.Action, &e.Target, &e.Detail, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *Postgres) ArchiveSession(ctx context.Context, tenantID, sessionID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE sessions SET status='archived', updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, sessionID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) DeleteSession(ctx context.Context, tenantID, sessionID string) ([]string, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `
		SELECT s3_uri FROM snapshots WHERE tenant_id=$1 AND session_id=$2 AND s3_uri <> ''`,
		tenantID, sessionID)
	if err != nil {
		return nil, err
	}
	var uris []string
	for rows.Next() {
		var uri string
		if err := rows.Scan(&uri); err != nil {
			rows.Close()
			return nil, err
		}
		uris = append(uris, uri)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	tag, err := tx.Exec(ctx, `DELETE FROM sessions WHERE tenant_id=$1 AND id=$2`, tenantID, sessionID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrNotFound
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return uris, nil
}

func (p *Postgres) ListSessionsByWorkspace(ctx context.Context, tenantID, workspaceID string) ([]contracts.Session, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, agent_id, owner_id, status, title, workspace_ref, workspace_id, created_at, updated_at
		FROM sessions WHERE tenant_id=$1 AND workspace_id=$2 ORDER BY created_at`, tenantID, workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Session
	for rows.Next() {
		s, err := scanSession(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) ListDeletedWorkspacesBefore(ctx context.Context, before time.Time) ([]contracts.Workspace, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+workspaceCols+` FROM workspaces
		WHERE status='deleted' AND COALESCE(deleted_at, updated_at) < $1
		ORDER BY COALESCE(deleted_at, updated_at)`, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Workspace
	for rows.Next() {
		w, err := scanWorkspace(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (p *Postgres) PurgeWorkspace(ctx context.Context, tenantID, workspaceID string) ([]string, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var exists bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM workspaces WHERE tenant_id=$1 AND id=$2)`,
		tenantID, workspaceID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotFound
	}
	var hasSessions bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM sessions WHERE tenant_id=$1 AND workspace_id=$2)`,
		tenantID, workspaceID).Scan(&hasSessions); err != nil {
		return nil, err
	}
	if hasSessions {
		return nil, ErrConflict
	}
	rows, err := tx.Query(ctx, `
		SELECT manifest_uri FROM workspace_snapshots WHERE tenant_id=$1 AND workspace_id=$2`,
		tenantID, workspaceID)
	if err != nil {
		return nil, err
	}
	var uris []string
	for rows.Next() {
		var uri string
		if err := rows.Scan(&uri); err != nil {
			rows.Close()
			return nil, err
		}
		uris = append(uris, uri)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM workspaces WHERE tenant_id=$1 AND id=$2`, tenantID, workspaceID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return uris, nil
}

func (p *Postgres) ValidateWorkspaceWrite(ctx context.Context, tenantID, workspaceID string, expectedVersion, fencingToken int64) error {
	var curVer int64
	var status string
	err := p.pool.QueryRow(ctx, `
		SELECT current_version, status FROM workspaces
		WHERE tenant_id=$1 AND id=$2`, tenantID, workspaceID).Scan(&curVer, &status)
	if errors.Is(err, pgx.ErrNoRows) || status == "deleted" {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if curVer != expectedVersion {
		return ErrConflict
	}
	if fencingToken != 0 {
		var leaseToken int64
		var expiresAt time.Time
		err := p.pool.QueryRow(ctx, `
			SELECT fencing_token, expires_at FROM workspace_leases WHERE workspace_id=$1`,
			workspaceID).Scan(&leaseToken, &expiresAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return err
		}
		if leaseToken != fencingToken || !expiresAt.After(time.Now()) {
			return ErrConflict
		}
	}
	return nil
}

func (p *Postgres) ListQueuedTurns(ctx context.Context, limit int) ([]contracts.Turn, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, session_id, actor_id, status, client_msg_id, created_at, finished_at
		FROM turns WHERE status='queued' ORDER BY created_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Turn
	for rows.Next() {
		t, err := scanTurn(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (p *Postgres) UsageTotalsSince(ctx context.Context, tenantID string, since time.Time) (contracts.UsageTotals, error) {
	var t contracts.UsageTotals
	err := p.pool.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0),
		       COALESCE(SUM(cache_read_tokens),0), COALESCE(SUM(cache_write_tokens),0)
		FROM usage_ledger WHERE tenant_id=$1 AND created_at >= $2`, tenantID, since,
	).Scan(&t.Records, &t.InputTokens, &t.OutputTokens, &t.CacheReadTokens, &t.CacheWriteTokens)
	return t, err
}

func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

func (p *Postgres) LookupSessionTenant(ctx context.Context, sessionID string) (string, error) {
	var tenantID string
	err := p.pool.QueryRow(ctx, `SELECT tenant_id FROM sessions WHERE id=$1`, sessionID).Scan(&tenantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	return tenantID, err
}

func (p *Postgres) AcquireLeaderLock(ctx context.Context, name string) (func(), bool, error) {
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return nil, false, err
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext($1))`, name).Scan(&ok); err != nil {
		conn.Release()
		return nil, false, err
	}
	if !ok {
		conn.Release()
		return nil, false, nil
	}
	release := func() {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(rctx, `SELECT pg_advisory_unlock(hashtext($1))`, name)
		conn.Release()
	}
	return release, true, nil
}
