package store

import (
	"bytes"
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

const (
	sessionColumns = `id, tenant_id, agent_id, owner_id, status, kind, title, workspace_ref, workspace_id, created_at, updated_at`
	turnColumns    = `id, tenant_id, session_id, actor_id, execution_actor_id, parent_turn_id, orchestration_id, status, client_msg_id, reply_target_json, created_at, finished_at`
	messageColumns = `id, tenant_id, session_id, turn_id, execution_actor_id, role, parts_json, created_at`
)

func jsonbOrEmpty(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return []byte("{}")
	}
	return trimmed
}

func scanJSONMetadata(raw []byte) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("{}")) || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	return append(json.RawMessage(nil), trimmed...)
}

func scanSession(row scanner) (contracts.Session, error) {
	var s contracts.Session
	var status string
	var kind, title, workspaceRef, workspaceID pgtype.Text
	if err := row.Scan(
		&s.ID, &s.TenantID, &s.AgentID, &s.OwnerID, &status, &kind,
		&title, &workspaceRef, &workspaceID, &s.CreatedAt, &s.UpdatedAt,
	); err != nil {
		return s, err
	}
	s.Status = contracts.SessionStatus(status)
	if kind.Valid {
		s.Kind = kind.String
	}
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

func replyTargetJSON(rt *contracts.ReplyTarget) ([]byte, error) {
	if rt == nil {
		return nil, nil
	}
	return json.Marshal(rt)
}

func scanTurn(row scanner) (contracts.Turn, error) {
	var t contracts.Turn
	var status string
	var execActorID, parentTurnID, orchID, clientMsg pgtype.Text
	var replyTargetRaw []byte
	var finished pgtype.Timestamptz
	if err := row.Scan(
		&t.ID, &t.TenantID, &t.SessionID, &t.ActorID,
		&execActorID, &parentTurnID, &orchID,
		&status, &clientMsg, &replyTargetRaw, &t.CreatedAt, &finished,
	); err != nil {
		return t, err
	}
	t.Status = contracts.TurnStatus(status)
	if execActorID.Valid {
		t.ExecutionActorID = execActorID.String
	}
	if parentTurnID.Valid {
		t.ParentTurnID = parentTurnID.String
	}
	if orchID.Valid {
		t.OrchestrationID = orchID.String
	}
	if clientMsg.Valid {
		t.ClientMsgID = clientMsg.String
	}
	if len(replyTargetRaw) > 0 && !bytes.Equal(bytes.TrimSpace(replyTargetRaw), []byte("null")) {
		var rt contracts.ReplyTarget
		if err := json.Unmarshal(replyTargetRaw, &rt); err != nil {
			return t, err
		}
		t.ReplyTarget = &rt
	}
	if finished.Valid {
		v := finished.Time
		t.FinishedAt = &v
	}
	return t, nil
}

func scanMessage(row scanner) (contracts.Message, error) {
	var m contracts.Message
	var turnID, execActorID pgtype.Text
	var role string
	var parts []byte
	if err := row.Scan(&m.ID, &m.TenantID, &m.SessionID, &turnID, &execActorID, &role, &parts, &m.CreatedAt); err != nil {
		return m, err
	}
	m.Role = contracts.Role(role)
	if turnID.Valid {
		m.TurnID = turnID.String
	}
	if execActorID.Valid {
		m.ExecutionActorID = execActorID.String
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
	if s.Kind == "" {
		s.Kind = contracts.SessionKindChat
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO sessions (id, tenant_id, agent_id, owner_id, status, kind, title, workspace_ref, workspace_id, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		s.ID, s.TenantID, s.AgentID, s.OwnerID, string(s.Status), s.Kind,
		textOrNil(s.Title), textOrNil(s.WorkspaceRef), textOrNil(s.WorkspaceID), s.CreatedAt, s.UpdatedAt,
	)
	return err
}

func (p *Postgres) GetSession(ctx context.Context, tenantID, sessionID string) (contracts.Session, error) {
	s, err := scanSession(p.pool.QueryRow(ctx, `
		SELECT `+sessionColumns+`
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
		SELECT `+sessionColumns+`
		FROM sessions WHERE tenant_id=$1 AND kind='chat'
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
	replyRaw, err := replyTargetJSON(t.ReplyTarget)
	if err != nil {
		return err
	}
	_, err = p.pool.Exec(ctx, `
		INSERT INTO turns (id, tenant_id, session_id, actor_id, execution_actor_id, parent_turn_id, orchestration_id, status, client_msg_id, reply_target_json, created_at, finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		t.ID, t.TenantID, t.SessionID, t.ActorID,
		textOrNil(t.ExecutionActorID), textOrNil(t.ParentTurnID), textOrNil(t.OrchestrationID),
		string(t.Status), textOrNil(t.ClientMsgID), replyRaw, t.CreatedAt, timeOrNil(t.FinishedAt),
	)
	return err
}

func (p *Postgres) GetTurn(ctx context.Context, tenantID, turnID string) (contracts.Turn, error) {
	t, err := scanTurn(p.pool.QueryRow(ctx, `
		SELECT `+turnColumns+`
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
		INSERT INTO messages (id, tenant_id, session_id, turn_id, execution_actor_id, role, parts_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (id) DO NOTHING`,
		m.ID, m.TenantID, m.SessionID, textOrNil(m.TurnID), m.ExecutionActorID, string(m.Role), parts, m.CreatedAt,
	)
	return err
}

func (p *Postgres) ListMessages(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.Message, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT `+messageColumns+`
		FROM (
			SELECT `+messageColumns+`
			FROM messages WHERE tenant_id=$1 AND session_id=$2
			ORDER BY created_at DESC, id DESC LIMIT $3
		) sub
		ORDER BY created_at ASC, id ASC`, tenantID, sessionID, limit)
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

func (p *Postgres) ListMessagesByTurn(ctx context.Context, tenantID, sessionID, turnID string) ([]contracts.Message, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+messageColumns+`
		FROM messages WHERE tenant_id=$1 AND session_id=$2 AND turn_id=$3
		ORDER BY created_at ASC, id ASC`, tenantID, sessionID, turnID)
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
	if s.Fidelity == "" {
		s.Fidelity = contracts.FidelityRootfs
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO snapshots (id, tenant_id, session_id, actor_id, kind, fidelity, harness_type, version, s3_uri, lease_id, fencing_token, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		s.ID, s.TenantID, s.SessionID, textOrNil(s.ActorID), s.Kind, s.Fidelity, textOrNil(s.HarnessType),
		s.Version, s.S3URI, textOrNil(s.LeaseID), s.FencingToken, s.CreatedAt,
	)
	return err
}

func (p *Postgres) GetSnapshot(ctx context.Context, tenantID, snapshotID string) (Snapshot, error) {
	var s Snapshot
	var actorID, harnessType, leaseID pgtype.Text
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, session_id, actor_id, kind, fidelity, harness_type, version, s3_uri, lease_id, fencing_token, created_at
		FROM snapshots WHERE tenant_id=$1 AND id=$2`, tenantID, snapshotID,
	).Scan(&s.ID, &s.TenantID, &s.SessionID, &actorID, &s.Kind, &s.Fidelity, &harnessType, &s.Version,
		&s.S3URI, &leaseID, &s.FencingToken, &s.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrNotFound
	}
	if err != nil {
		return s, err
	}
	if actorID.Valid {
		s.ActorID = actorID.String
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
	if s.Fidelity == "" {
		s.Fidelity = contracts.FidelityRootfs
	}
	var tag pgconn.CommandTag
	var err error
	if s.ActorID != "" {
		tag, err = tx.Exec(ctx, `
			INSERT INTO snapshots (id, tenant_id, session_id, actor_id, kind, fidelity, harness_type, version, s3_uri, lease_id, fencing_token, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
			ON CONFLICT (actor_id, kind, version) WHERE actor_id IS NOT NULL DO NOTHING`,
			s.ID, s.TenantID, s.SessionID, s.ActorID, s.Kind, s.Fidelity, textOrNil(s.HarnessType),
			s.Version, s.S3URI, textOrNil(s.LeaseID), s.FencingToken, s.CreatedAt,
		)
	} else {
		tag, err = tx.Exec(ctx, `
			INSERT INTO snapshots (id, tenant_id, session_id, actor_id, kind, fidelity, harness_type, version, s3_uri, lease_id, fencing_token, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
			ON CONFLICT (session_id, kind, version) WHERE actor_id IS NULL DO NOTHING`,
			s.ID, s.TenantID, s.SessionID, nil, s.Kind, s.Fidelity, textOrNil(s.HarnessType),
			s.Version, s.S3URI, textOrNil(s.LeaseID), s.FencingToken, s.CreatedAt,
		)
	}
	if err != nil {
		return "", 0, err
	}
	if tag.RowsAffected() == 1 {
		return s.ID, s.Version, nil
	}
	// Idempotent retry: the immutable row must describe the same object.
	var id, uri string
	if s.ActorID != "" {
		err = tx.QueryRow(ctx, `
			SELECT id, s3_uri FROM snapshots
			WHERE actor_id=$1 AND kind=$2 AND version=$3`,
			s.ActorID, s.Kind, s.Version).Scan(&id, &uri)
	} else {
		err = tx.QueryRow(ctx, `
			SELECT id, s3_uri FROM snapshots
			WHERE session_id=$1 AND actor_id IS NULL AND kind=$2 AND version=$3`,
			s.SessionID, s.Kind, s.Version).Scan(&id, &uri)
	}
	if err != nil {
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

	hasExecActor := c.ExecutionActorID != ""
	var execActorIsPrimary bool
	var execActorCPVer int64
	if hasExecActor {
		err = tx.QueryRow(ctx, `
			SELECT is_primary, checkpoint_version
			FROM actors WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
			c.TenantID, c.ExecutionActorID,
		).Scan(&execActorIsPrimary, &execActorCPVer)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
	}

	updateSessionVersions := !hasExecActor || execActorIsPrimary

	for _, m := range c.Messages {
		parts, err := json.Marshal(m.Parts)
		if err != nil {
			return err
		}
		if m.ExecutionActorID == "" && c.ExecutionActorID != "" {
			m.ExecutionActorID = c.ExecutionActorID
		}
		if m.CreatedAt.IsZero() {
			m.CreatedAt = time.Now().UTC()
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO messages (id, tenant_id, session_id, turn_id, execution_actor_id, role, parts_json, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
			ON CONFLICT (id) DO NOTHING`,
			m.ID, m.TenantID, m.SessionID, textOrNil(m.TurnID), m.ExecutionActorID, string(m.Role), parts, m.CreatedAt,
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
	svExists := false
	needSessionVersion := updateSessionVersions || c.WorkspaceSnapshot != nil
	if needSessionVersion {
		err = tx.QueryRow(ctx, `
			SELECT workspace_snapshot_id, checkpoint_snapshot_id, head_message_id,
			       workspace_version, checkpoint_version, native_id, native_harness
			FROM session_versions WHERE session_id=$1 FOR UPDATE`, c.SessionID,
		).Scan(&curWSID, &curCPID, &curHead, &curWSVer, &curCPVer, &curNativeID, &curNativeHarness)
		if errors.Is(err, pgx.ErrNoRows) {
			svExists = false
			curWSVer, curCPVer = 0, 0
		} else if err != nil {
			return err
		} else {
			svExists = true
		}
	}

	if hasExecActor {
		if c.CheckpointSnapshot != nil && c.ExpectedCheckpointVersion != execActorCPVer {
			return ErrConflict
		}
		if c.WorkspaceID == "" && needSessionVersion && c.ExpectedWorkspaceVersion != curWSVer {
			return ErrConflict
		}
	} else {
		if c.WorkspaceID != "" {
			if c.ExpectedCheckpointVersion != curCPVer {
				return ErrConflict
			}
		} else if c.ExpectedWorkspaceVersion != curWSVer || c.ExpectedCheckpointVersion != curCPVer {
			return ErrConflict
		}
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
		wsSnap := *c.WorkspaceSnapshot
		if wsSnap.TenantID == "" {
			wsSnap.TenantID = c.TenantID
		}
		if wsSnap.SessionID == "" {
			wsSnap.SessionID = c.SessionID
		}
		if wsSnap.ActorID == "" && c.ExecutionActorID != "" {
			wsSnap.ActorID = c.ExecutionActorID
		}
		if wsSnap.Version <= 0 {
			wsSnap.Version = curWSVer + 1
		}
		if wsSnap.Version <= curWSVer {
			return ErrConflict
		}
		id, ver, err := insertSnapshotTx(ctx, tx, &wsSnap)
		if err != nil {
			return err
		}
		wsID, wsVer = id, ver
	}

	cpID, cpVer := curCPID.String, curCPVer
	var committedCPID string
	var committedCPVer int64
	if c.CheckpointSnapshot != nil {
		cpSnap := *c.CheckpointSnapshot
		if cpSnap.TenantID == "" {
			cpSnap.TenantID = c.TenantID
		}
		if cpSnap.SessionID == "" {
			cpSnap.SessionID = c.SessionID
		}
		if cpSnap.ActorID == "" && c.ExecutionActorID != "" {
			cpSnap.ActorID = c.ExecutionActorID
		}
		baseCPVer := curCPVer
		if hasExecActor {
			baseCPVer = execActorCPVer
		}
		if cpSnap.Version <= 0 {
			cpSnap.Version = baseCPVer + 1
		}
		if cpSnap.Version <= baseCPVer {
			return ErrConflict
		}
		id, ver, err := insertSnapshotTx(ctx, tx, &cpSnap)
		if err != nil {
			return err
		}
		committedCPID, committedCPVer = id, ver
		cpID, cpVer = id, ver
	}

	if hasExecActor {
		if c.CheckpointSnapshot != nil {
			tag, err := tx.Exec(ctx, `
				UPDATE actors
				SET checkpoint_snapshot_id=$3,
				    checkpoint_version=$4,
				    native_id=CASE WHEN $5 <> '' THEN $5 ELSE native_id END,
				    native_harness=CASE WHEN $5 <> '' THEN $6 ELSE native_harness END,
				    updated_at=now()
				WHERE tenant_id=$1 AND id=$2 AND checkpoint_version=$7`,
				c.TenantID, c.ExecutionActorID, committedCPID, committedCPVer,
				c.NativeID, c.NativeHarness, c.ExpectedCheckpointVersion,
			)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return ErrConflict
			}
		} else if c.NativeID != "" {
			if _, err := tx.Exec(ctx, `
				UPDATE actors
				SET native_id=$3, native_harness=$4, updated_at=now()
				WHERE tenant_id=$1 AND id=$2`,
				c.TenantID, c.ExecutionActorID, c.NativeID, c.NativeHarness,
			); err != nil {
				return err
			}
		}
	}

	if updateSessionVersions {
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
		if svExists {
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
	} else if c.WorkspaceSnapshot != nil {
		if svExists {
			if _, err := tx.Exec(ctx, `
				UPDATE session_versions
				SET workspace_snapshot_id=$2, workspace_version=$3, updated_at=now()
				WHERE session_id=$1`,
				c.SessionID, textOrNil(wsID), wsVer,
			); err != nil {
				return err
			}
		} else {
			if _, err := tx.Exec(ctx, `
				INSERT INTO session_versions
					(session_id, tenant_id, workspace_snapshot_id, workspace_version)
				VALUES ($1,$2,$3,$4)`,
				c.SessionID, c.TenantID, textOrNil(wsID), wsVer,
			); err != nil {
				return err
			}
		}
	}

	status := c.Status
	if status == "" {
		status = contracts.TurnDone
	}
	finished := c.FinishedAt
	if finished == nil && status != contracts.TurnWaitingApproval {
		now := time.Now().UTC()
		finished = &now
	}
	tag, err := tx.Exec(ctx, `
		UPDATE turns SET status=$3, finished_at=$4
		WHERE tenant_id=$1 AND id=$2`, c.TenantID, c.TurnID, string(status), timeOrNil(finished))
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

	nowOutbox := time.Now().UTC()
	for _, d := range c.Outbox {
		if d.TenantID == "" {
			d.TenantID = c.TenantID
		}
		if d.SessionID == "" {
			d.SessionID = c.SessionID
		}
		if d.TurnID == "" {
			d.TurnID = c.TurnID
		}
		if _, err := insertOutboxTx(ctx, tx, d, nowOutbox); err != nil {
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

const actorColumns = `id, tenant_id, session_id, agent_id, workspace_id, name, role, is_primary, parent_actor_id, status, fidelity, runtime_class, COALESCE(runtime_config_json, '{}'::jsonb), last_snapshot_id, last_snapshot_fidelity, last_workspace_version, checkpoint_snapshot_id, checkpoint_version, native_id, native_harness, COALESCE(metadata_json, '{}'::jsonb), worker_id, fencing_token, idle_since, suspended_at, created_at, updated_at`

func scanActor(row scanner) (contracts.Actor, error) {
	var a contracts.Actor
	var status, fidelity string
	var runtimeConfigRaw, metaRaw []byte
	var sessionID, workspaceID, parentActorID, workerID, lastSnapshotID, checkpointSnapshotID pgtype.Text
	var idleSince, suspendedAt pgtype.Timestamptz
	if err := row.Scan(
		&a.ID, &a.TenantID, &sessionID, &a.AgentID, &workspaceID,
		&a.Name, &a.Role, &a.IsPrimary, &parentActorID,
		&status, &fidelity, &a.RuntimeClass, &runtimeConfigRaw,
		&lastSnapshotID, &a.LastSnapshotFidelity, &a.LastWorkspaceVersion,
		&checkpointSnapshotID, &a.CheckpointVersion, &a.NativeID, &a.NativeHarness, &metaRaw,
		&workerID, &a.FencingToken, &idleSince, &suspendedAt,
		&a.CreatedAt, &a.UpdatedAt,
	); err != nil {
		return a, err
	}
	a.Status = contracts.ActorStatus(status)
	a.Fidelity = fidelity
	if sessionID.Valid {
		a.SessionID = sessionID.String
	}
	if len(runtimeConfigRaw) > 0 {
		_ = json.Unmarshal(runtimeConfigRaw, &a.RuntimeConfig)
	}
	if workspaceID.Valid {
		a.WorkspaceID = workspaceID.String
	}
	if parentActorID.Valid {
		a.ParentActorID = parentActorID.String
	}
	if workerID.Valid {
		a.WorkerID = workerID.String
	}
	if lastSnapshotID.Valid {
		a.LastSnapshotID = lastSnapshotID.String
	}
	if checkpointSnapshotID.Valid {
		a.CheckpointSnapshotID = checkpointSnapshotID.String
	}
	a.Metadata = scanJSONMetadata(metaRaw)
	if idleSince.Valid {
		v := idleSince.Time
		a.IdleSince = &v
	}
	if suspendedAt.Valid {
		v := suspendedAt.Time
		a.SuspendedAt = &v
	}
	return a, nil
}

func (p *Postgres) CreateActor(ctx context.Context, a contracts.Actor) error {
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}
	if a.Status == "" {
		a.Status = contracts.ActorSuspended
	}
	if a.Fidelity == "" {
		a.Fidelity = contracts.FidelityRootfs
	}
	if a.RuntimeClass == "" {
		a.RuntimeClass = contracts.RuntimeClassRunc
	}
	if a.Role == "" {
		if a.IsPrimary {
			a.Role = "primary"
		} else {
			a.Role = "worker"
		}
	}
	runtimeConfig, err := json.Marshal(a.RuntimeConfig)
	if err != nil {
		return err
	}
	_, err = p.pool.Exec(ctx, `
		INSERT INTO actors (id, tenant_id, session_id, agent_id, workspace_id, name, role, is_primary, parent_actor_id, status, fidelity, runtime_class, runtime_config_json, last_snapshot_id, last_snapshot_fidelity, last_workspace_version, checkpoint_snapshot_id, checkpoint_version, native_id, native_harness, metadata_json, worker_id, fencing_token, idle_since, suspended_at, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27)`,
		a.ID, a.TenantID, textOrNil(a.SessionID), a.AgentID, textOrNil(a.WorkspaceID),
		a.Name, a.Role, a.IsPrimary, textOrNil(a.ParentActorID),
		string(a.Status), a.Fidelity, a.RuntimeClass, runtimeConfig,
		textOrNil(a.LastSnapshotID), a.LastSnapshotFidelity, a.LastWorkspaceVersion,
		textOrNil(a.CheckpointSnapshotID), a.CheckpointVersion, a.NativeID, a.NativeHarness, jsonbOrEmpty(a.Metadata),
		textOrNil(a.WorkerID), a.FencingToken, timeOrNil(a.IdleSince), timeOrNil(a.SuspendedAt),
		a.CreatedAt, a.UpdatedAt,
	)
	if isUniqueViolation(err) {
		return ErrConflict
	}
	return err
}

func (p *Postgres) GetActor(ctx context.Context, tenantID, actorID string) (contracts.Actor, error) {
	a, err := scanActor(p.pool.QueryRow(ctx, `
		SELECT `+actorColumns+` FROM actors WHERE tenant_id=$1 AND id=$2`, tenantID, actorID))
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

func (p *Postgres) GetActorBySession(ctx context.Context, tenantID, sessionID string) (contracts.Actor, error) {
	if sessionID == "" {
		return contracts.Actor{}, ErrNotFound
	}
	a, err := scanActor(p.pool.QueryRow(ctx, `
		SELECT `+actorColumns+` FROM actors
		WHERE tenant_id=$1 AND session_id=$2
		ORDER BY is_primary DESC, created_at ASC, id ASC
		LIMIT 1`, tenantID, sessionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

func (p *Postgres) ListActors(ctx context.Context, tenantID string, f ActorFilter) ([]contracts.Actor, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	query := `SELECT ` + actorColumns + ` FROM actors WHERE tenant_id=$1`
	args := []any{tenantID}
	if f.StandaloneOnly {
		query += ` AND session_id IS NULL`
	}
	if f.SessionID != "" {
		args = append(args, f.SessionID)
		query += fmt.Sprintf(` AND session_id=$%d`, len(args))
	}
	if f.Status != "" {
		args = append(args, string(f.Status))
		query += fmt.Sprintf(` AND status=$%d`, len(args))
	}
	if f.Role != "" {
		args = append(args, f.Role)
		query += fmt.Sprintf(` AND role=$%d`, len(args))
	}
	args = append(args, limit)
	query += fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT $%d`, len(args))

	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Actor
	for rows.Next() {
		a, err := scanActor(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) ListActorsBySession(ctx context.Context, tenantID, sessionID string) ([]contracts.Actor, error) {
	if sessionID == "" {
		return nil, nil
	}
	rows, err := p.pool.Query(ctx, `
		SELECT `+actorColumns+` FROM actors
		WHERE tenant_id=$1 AND session_id=$2
		ORDER BY is_primary DESC, created_at ASC, id ASC`, tenantID, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Actor
	for rows.Next() {
		a, err := scanActor(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) UpdateActorMetadata(ctx context.Context, tenantID, actorID, name, role string, metadata json.RawMessage) error {
	var metaArg any
	if len(metadata) > 0 {
		metaArg = []byte(metadata)
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE actors
		SET name = COALESCE(NULLIF($3,''), name),
		    role = COALESCE(NULLIF($4,''), role),
		    metadata_json = COALESCE($5::jsonb, metadata_json),
		    updated_at = now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, actorID, name, role, metaArg)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) DeleteActor(ctx context.Context, tenantID, actorID string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Clear the actor's own checkpoint pointer and prune its unreferenced
	// per-actor snapshots before deleting the actor row; otherwise
	// snapshots.actor_id ON DELETE SET NULL can collide on the legacy
	// (session_id, kind, version) WHERE actor_id IS NULL unique index when
	// multiple actors in one session are deleted.
	if _, err := tx.Exec(ctx, `
		UPDATE actors SET checkpoint_snapshot_id = NULL
		WHERE tenant_id=$1 AND id=$2`, tenantID, actorID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM snapshots
		WHERE tenant_id=$1 AND actor_id=$2
		  AND id NOT IN (SELECT checkpoint_snapshot_id FROM session_versions WHERE checkpoint_snapshot_id IS NOT NULL)
		  AND id NOT IN (SELECT workspace_snapshot_id FROM session_versions WHERE workspace_snapshot_id IS NOT NULL)
		  AND id NOT IN (SELECT checkpoint_snapshot_id FROM actors WHERE checkpoint_snapshot_id IS NOT NULL AND id <> $2)`,
		tenantID, actorID); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		DELETE FROM actors WHERE tenant_id=$1 AND id=$2`, tenantID, actorID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return tx.Commit(ctx)
}

func (p *Postgres) UpdateActorState(ctx context.Context, tenantID, actorID string, status contracts.ActorStatus, workerID, workspaceID string, idleSince, suspendedAt *time.Time) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actors
		SET status=$3, worker_id=$4, workspace_id=COALESCE(NULLIF($5,''), workspace_id),
		    idle_since=$6, suspended_at=$7, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, actorID, string(status), textOrNil(workerID), workspaceID,
		timeOrNil(idleSince), timeOrNil(suspendedAt),
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) CASBeginResume(ctx context.Context, tenantID, actorID, expectWorkerID string) (bool, error) {
	var tag pgconn.CommandTag
	var err error
	if expectWorkerID != "" {
		tag, err = p.pool.Exec(ctx, `
			UPDATE actors SET status='resuming', idle_since=NULL, updated_at=now()
			WHERE tenant_id=$1 AND id=$2 AND status='running' AND worker_id=$3 AND idle_since IS NOT NULL`,
			tenantID, actorID, expectWorkerID)
	} else {
		tag, err = p.pool.Exec(ctx, `
			UPDATE actors SET status='resuming', idle_since=NULL, updated_at=now()
			WHERE tenant_id=$1 AND id=$2 AND status IN ('suspended','failed')`,
			tenantID, actorID)
	}
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (p *Postgres) CASBeginSuspend(ctx context.Context, tenantID, actorID, expectWorkerID string, expectIdleSince *time.Time) (bool, error) {
	var tag pgconn.CommandTag
	var err error
	switch {
	case expectIdleSince != nil:
		tag, err = p.pool.Exec(ctx, `
			UPDATE actors SET status='suspending', updated_at=now()
			WHERE tenant_id=$1 AND id=$2 AND status='running' AND idle_since=$3`,
			tenantID, actorID, *expectIdleSince)
	case expectWorkerID != "":
		tag, err = p.pool.Exec(ctx, `
			UPDATE actors SET status='suspending', updated_at=now()
			WHERE tenant_id=$1 AND id=$2 AND status IN ('running','resuming') AND worker_id=$3`,
			tenantID, actorID, expectWorkerID)
	default:
		tag, err = p.pool.Exec(ctx, `
			UPDATE actors SET status='suspending', updated_at=now()
			WHERE tenant_id=$1 AND id=$2 AND status IN ('running','resuming')`,
			tenantID, actorID)
	}
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (p *Postgres) MarkActorIdle(ctx context.Context, tenantID, actorID, workerID, workspaceID string, idleSince time.Time) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actors
		SET status='running', worker_id=$3, workspace_id=COALESCE(NULLIF($4,''), workspace_id),
		    idle_since=$5, suspended_at=NULL, updated_at=now()
		WHERE tenant_id=$1 AND id=$2 AND status IN ('resuming','running')`,
		tenantID, actorID, textOrNil(workerID), workspaceID, idleSince)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

func (p *Postgres) MarkActorSuspended(ctx context.Context, tenantID, actorID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actors
		SET status='suspended', worker_id=NULL, idle_since=NULL, suspended_at=now(), updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, actorID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) MarkActorFailed(ctx context.Context, tenantID, actorID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actors
		SET status='failed', worker_id=NULL, idle_since=NULL, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, actorID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ListIdleActors(ctx context.Context, before time.Time) ([]contracts.Actor, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+actorColumns+` FROM actors
		WHERE status='running' AND idle_since IS NOT NULL AND idle_since <= $1
		ORDER BY idle_since ASC LIMIT 100`, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Actor
	for rows.Next() {
		a, err := scanActor(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) ListStaleActors(ctx context.Context, before time.Time) ([]contracts.Actor, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+actorColumns+` FROM actors
		WHERE status IN ('resuming','suspending') AND updated_at < $1
		ORDER BY updated_at ASC LIMIT 100`, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Actor
	for rows.Next() {
		a, err := scanActor(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) ListStaleActorsByStatus(ctx context.Context, status contracts.ActorStatus, before time.Time) ([]contracts.Actor, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+actorColumns+` FROM actors
		WHERE status=$1 AND updated_at < $2
		ORDER BY updated_at ASC LIMIT 100`, string(status), before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Actor
	for rows.Next() {
		a, err := scanActor(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) BackfillLegacyActorRuntimeClass(ctx context.Context, runtimeClass string) (int64, error) {
	if runtimeClass == "" {
		return 0, nil
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE actors SET runtime_class=$1, updated_at=now()
		WHERE runtime_class=$2`, runtimeClass, contracts.RuntimeClassRunc)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (p *Postgres) UpdateActorRuntime(ctx context.Context, tenantID, actorID, runtimeClass, fidelity string, cfg contracts.SandboxConfig, invalidateSnapshot bool) error {
	rawCfg, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var oldLast string
	err = tx.QueryRow(ctx, `SELECT COALESCE(last_snapshot_id,'') FROM actors WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, tenantID, actorID).Scan(&oldLast)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	_, err = tx.Exec(ctx, `
		UPDATE actors
		SET runtime_class=$3, fidelity=$4, runtime_config_json=$5, updated_at=now(),
		    last_snapshot_id = CASE WHEN $6 THEN NULL ELSE last_snapshot_id END,
		    last_snapshot_fidelity = CASE WHEN $6 THEN '' ELSE last_snapshot_fidelity END,
		    last_workspace_version = CASE WHEN $6 THEN 0 ELSE last_workspace_version END
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, actorID, runtimeClass, fidelity, rawCfg, invalidateSnapshot)
	if err != nil {
		return err
	}
	if invalidateSnapshot && oldLast != "" {
		if _, err := tx.Exec(ctx, `
			UPDATE actor_snapshots SET status='invalidated', updated_at=now()
			WHERE tenant_id=$1 AND id=$2 AND status IN ('ready','creating')`, tenantID, oldLast); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

const workerColumns = `id, tenant_id, pool, claim_name, sandbox_name, pod_name, pod_fqdn, lease_id, status, actor_id, fencing_token, runtime_class, runtime_version, runtime_mode, node_name, runtime_sandbox_id, hydrated_workspace_version, assigned_at, claim_expires_at, expires_at, released_at, created_at, updated_at`

func scanWorker(row scanner) (Worker, error) {
	var w Worker
	var actorID pgtype.Text
	var assignedAt, claimExpiresAt, expiresAt, releasedAt pgtype.Timestamptz
	if err := row.Scan(
		&w.ID, &w.TenantID, &w.Pool, &w.ClaimName, &w.SandboxName, &w.PodName, &w.PodFQDN,
		&w.LeaseID, &w.Status, &actorID, &w.FencingToken,
		&w.RuntimeClass, &w.RuntimeVersion, &w.RuntimeMode, &w.NodeName, &w.RuntimeSandboxID, &w.HydratedWorkspaceVersion,
		&assignedAt, &claimExpiresAt, &expiresAt, &releasedAt, &w.CreatedAt, &w.UpdatedAt,
	); err != nil {
		return w, err
	}
	if actorID.Valid {
		w.ActorID = actorID.String
	}
	if assignedAt.Valid {
		v := assignedAt.Time
		w.AssignedAt = &v
	}
	if claimExpiresAt.Valid {
		v := claimExpiresAt.Time
		w.ClaimExpiresAt = &v
	}
	if expiresAt.Valid {
		v := expiresAt.Time
		w.ExpiresAt = &v
	}
	if releasedAt.Valid {
		v := releasedAt.Time
		w.ReleasedAt = &v
	}
	return w, nil
}

func (p *Postgres) CreateWorker(ctx context.Context, w Worker) error {
	if w.ID == "" {
		w.ID = NewID()
	}
	if w.CreatedAt.IsZero() {
		w.CreatedAt = time.Now().UTC()
	}
	if w.UpdatedAt.IsZero() {
		w.UpdatedAt = w.CreatedAt
	}
	if w.Status == "" {
		w.Status = WorkerStatusActive
	}
	if w.RuntimeClass == "" {
		w.RuntimeClass = contracts.RuntimeClassRunc
	}
	if w.RuntimeMode == "" {
		w.RuntimeMode = RuntimeModeNative
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO workers (id, tenant_id, pool, claim_name, sandbox_name, pod_name, pod_fqdn, lease_id, status, actor_id, fencing_token, runtime_class, runtime_version, runtime_mode, node_name, runtime_sandbox_id, hydrated_workspace_version, assigned_at, claim_expires_at, expires_at, released_at, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)`,
		w.ID, w.TenantID, w.Pool, w.ClaimName, w.SandboxName, w.PodName, w.PodFQDN,
		w.LeaseID, w.Status, textOrNil(w.ActorID), w.FencingToken,
		w.RuntimeClass, w.RuntimeVersion, w.RuntimeMode, w.NodeName, w.RuntimeSandboxID, w.HydratedWorkspaceVersion,
		timeOrNil(w.AssignedAt), timeOrNil(w.ClaimExpiresAt), timeOrNil(w.ExpiresAt), timeOrNil(w.ReleasedAt),
		w.CreatedAt, w.UpdatedAt,
	)
	if isUniqueViolation(err) {
		return ErrConflict
	}
	return err
}

func (p *Postgres) GetWorker(ctx context.Context, tenantID, workerID string) (Worker, error) {
	w, err := scanWorker(p.pool.QueryRow(ctx, `
		SELECT `+workerColumns+` FROM workers WHERE tenant_id=$1 AND id=$2`, tenantID, workerID))
	if errors.Is(err, pgx.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (p *Postgres) GetActiveWorkerForActor(ctx context.Context, tenantID, actorID string) (Worker, error) {
	w, err := scanWorker(p.pool.QueryRow(ctx, `
		SELECT `+workerColumns+` FROM workers
		WHERE tenant_id=$1 AND actor_id=$2 AND status='active'
		ORDER BY assigned_at DESC NULLS LAST LIMIT 1`, tenantID, actorID))
	if errors.Is(err, pgx.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (p *Postgres) UpdateWorker(ctx context.Context, tenantID, workerID, sandboxName, podName, podFQDN string, claimExpiresAt, assignedAt *time.Time) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE workers SET
			sandbox_name = COALESCE(NULLIF($3,''), sandbox_name),
			pod_name = COALESCE(NULLIF($4,''), pod_name),
			pod_fqdn = COALESCE(NULLIF($5,''), pod_fqdn),
			claim_expires_at = COALESCE($6::timestamptz, claim_expires_at),
			assigned_at = COALESCE($7::timestamptz, assigned_at),
			updated_at = now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, workerID, sandboxName, podName, podFQDN, timeOrNil(claimExpiresAt), timeOrNil(assignedAt),
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) UpdateWorkerLease(ctx context.Context, tenantID, workerID string, expiresAt time.Time, fencingToken int64) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE workers
		SET expires_at=$3, fencing_token=GREATEST(fencing_token, $4), updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, workerID, expiresAt, fencingToken,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) UpdateWorkerHydratedWorkspace(ctx context.Context, tenantID, workerID string, wsVersion int64) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE workers
		SET hydrated_workspace_version=$3, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, workerID, wsVersion)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ReleaseWorker(ctx context.Context, tenantID, workerID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE workers
		SET status='released', released_at=COALESCE(released_at, now()), updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, workerID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ListExpiredWorkers(ctx context.Context, now time.Time) ([]Worker, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+workerColumns+` FROM workers
		WHERE status='active' AND expires_at IS NOT NULL AND expires_at < $1
		ORDER BY expires_at ASC LIMIT 100`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Worker
	for rows.Next() {
		w, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

const actorSnapshotColumns = `id, tenant_id, actor_id, session_id, parent_snapshot_id, fidelity, status, runtime_class, runtime_version, arch, image_digest, build_tag, sandbox_config_hash, workspace_id, workspace_version_at_capture, checkpoint_version_at_capture, manifest_uri, size_bytes, created_at, updated_at`

func scanActorSnapshot(row scanner) (ActorSnapshot, error) {
	var s ActorSnapshot
	var sessionID, parentID, workspaceID pgtype.Text
	if err := row.Scan(
		&s.ID, &s.TenantID, &s.ActorID, &sessionID, &parentID, &s.Fidelity, &s.Status,
		&s.RuntimeClass, &s.RuntimeVersion, &s.Arch, &s.ImageDigest, &s.BuildTag,
		&s.SandboxConfigHash, &workspaceID, &s.WorkspaceVersionAtCapture,
		&s.CheckpointVersionAtCapture, &s.ManifestURI, &s.SizeBytes, &s.CreatedAt, &s.UpdatedAt,
	); err != nil {
		return s, err
	}
	if sessionID.Valid {
		s.SessionID = sessionID.String
	}
	if parentID.Valid {
		s.ParentSnapshotID = parentID.String
	}
	if workspaceID.Valid {
		s.WorkspaceID = workspaceID.String
	}
	return s, nil
}

func (p *Postgres) CreateActorSnapshot(ctx context.Context, s ActorSnapshot) error {
	if s.ID == "" {
		s.ID = NewID()
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = s.CreatedAt
	}
	if s.Status == "" {
		s.Status = SnapshotStatusCreating
	}
	if s.Arch == "" {
		s.Arch = "amd64"
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO actor_snapshots (id, tenant_id, actor_id, session_id, parent_snapshot_id, fidelity, status, runtime_class, runtime_version, arch, image_digest, build_tag, sandbox_config_hash, workspace_id, workspace_version_at_capture, checkpoint_version_at_capture, manifest_uri, size_bytes, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)`,
		s.ID, s.TenantID, s.ActorID, textOrNil(s.SessionID), textOrNil(s.ParentSnapshotID), s.Fidelity, s.Status,
		s.RuntimeClass, s.RuntimeVersion, s.Arch, s.ImageDigest, s.BuildTag, s.SandboxConfigHash,
		textOrNil(s.WorkspaceID), s.WorkspaceVersionAtCapture, s.CheckpointVersionAtCapture,
		s.ManifestURI, s.SizeBytes, s.CreatedAt, s.UpdatedAt)
	if isUniqueViolation(err) {
		return ErrConflict
	}
	return err
}

func (p *Postgres) GetActorSnapshot(ctx context.Context, tenantID, snapshotID string) (ActorSnapshot, error) {
	s, err := scanActorSnapshot(p.pool.QueryRow(ctx, `
		SELECT `+actorSnapshotColumns+` FROM actor_snapshots
		WHERE tenant_id=$1 AND id=$2`, tenantID, snapshotID))
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrNotFound
	}
	return s, err
}

func (p *Postgres) UpdateActorSnapshotStatus(ctx context.Context, tenantID, snapshotID, status, manifestURI string, sizeBytes int64) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actor_snapshots
		SET status=$3,
		    manifest_uri=COALESCE(NULLIF($4,''), manifest_uri),
		    size_bytes=CASE WHEN $5 > 0 THEN $5 ELSE size_bytes END,
		    updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, snapshotID, status, manifestURI, sizeBytes)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) ListActorSnapshots(ctx context.Context, tenantID, actorID string, limit int) ([]ActorSnapshot, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := p.pool.Query(ctx, `
		SELECT `+actorSnapshotColumns+` FROM actor_snapshots
		WHERE tenant_id=$1 AND actor_id=$2
		ORDER BY created_at DESC, id DESC LIMIT $3`, tenantID, actorID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ActorSnapshot
	for rows.Next() {
		s, err := scanActorSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) ListPrunableActorSnapshots(ctx context.Context, keepPerActor int, staleBefore time.Time) ([]ActorSnapshot, error) {
	rows, err := p.pool.Query(ctx, `SELECT `+actorSnapshotColumns+` FROM actor_snapshots ORDER BY created_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var all []ActorSnapshot
	for rows.Next() {
		s, err := scanActorSnapshot(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		all = append(all, s)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	// Protect snapshots referenced by an actor's last_snapshot_id.
	protected := map[string]bool{}
	arows, err := p.pool.Query(ctx, `SELECT last_snapshot_id FROM actors WHERE last_snapshot_id IS NOT NULL AND last_snapshot_id <> ''`)
	if err != nil {
		return nil, err
	}
	for arows.Next() {
		var id string
		if err := arows.Scan(&id); err != nil {
			arows.Close()
			return nil, err
		}
		protected[id] = true
	}
	arows.Close()
	if err := arows.Err(); err != nil {
		return nil, err
	}
	return prunableActorSnapshots(all, protected, keepPerActor, staleBefore), nil
}

func (p *Postgres) ListCreatingActorSnapshots(ctx context.Context, before time.Time) ([]ActorSnapshot, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+actorSnapshotColumns+` FROM actor_snapshots
		WHERE status='creating' AND updated_at < $1
		ORDER BY created_at ASC LIMIT 500`, before)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ActorSnapshot
	for rows.Next() {
		s, err := scanActorSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) ListAllActorSnapshots(ctx context.Context) ([]ActorSnapshot, error) {
	rows, err := p.pool.Query(ctx, `SELECT `+actorSnapshotColumns+` FROM actor_snapshots ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ActorSnapshot
	for rows.Next() {
		s, err := scanActorSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (p *Postgres) MarkActorSuspendedWithSnapshot(ctx context.Context, tenantID, actorID, snapshotID, fidelity string, wsVersion int64) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actors
		SET status='suspended', worker_id=NULL, idle_since=NULL, suspended_at=now(),
		    last_snapshot_id=$3, last_snapshot_fidelity=$4, last_workspace_version=$5,
		    updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, actorID, textOrNil(snapshotID), fidelity, wsVersion)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

const goldenSnapshotColumns = `id, tenant_id, agent_id, fidelity, status, runtime_class, runtime_version, arch, image_digest, build_tag, sandbox_config_hash, manifest_uri, size_bytes, created_at, updated_at`

func scanGoldenSnapshot(row scanner) (GoldenSnapshot, error) {
	var g GoldenSnapshot
	err := row.Scan(&g.ID, &g.TenantID, &g.AgentID, &g.Fidelity, &g.Status,
		&g.RuntimeClass, &g.RuntimeVersion, &g.Arch, &g.ImageDigest, &g.BuildTag,
		&g.SandboxConfigHash, &g.ManifestURI, &g.SizeBytes, &g.CreatedAt, &g.UpdatedAt)
	return g, err
}

func (p *Postgres) CreateGoldenSnapshot(ctx context.Context, g GoldenSnapshot) error {
	if g.ID == "" {
		g.ID = NewID()
	}
	now := time.Now().UTC()
	if g.CreatedAt.IsZero() {
		g.CreatedAt = now
	}
	if g.UpdatedAt.IsZero() {
		g.UpdatedAt = g.CreatedAt
	}
	if g.Status == "" {
		g.Status = SnapshotStatusCreating
	}
	if g.Arch == "" {
		g.Arch = "amd64"
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO golden_snapshots (id, tenant_id, agent_id, fidelity, status, runtime_class, runtime_version, arch, image_digest, build_tag, sandbox_config_hash, manifest_uri, size_bytes, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		g.ID, g.TenantID, g.AgentID, g.Fidelity, g.Status, g.RuntimeClass, g.RuntimeVersion,
		g.Arch, g.ImageDigest, g.BuildTag, g.SandboxConfigHash, g.ManifestURI, g.SizeBytes,
		g.CreatedAt, g.UpdatedAt)
	if isUniqueViolation(err) {
		return ErrConflict
	}
	return err
}

func (p *Postgres) GetGoldenSnapshot(ctx context.Context, tenantID, goldenID string) (GoldenSnapshot, error) {
	g, err := scanGoldenSnapshot(p.pool.QueryRow(ctx, `
		SELECT `+goldenSnapshotColumns+` FROM golden_snapshots
		WHERE tenant_id=$1 AND id=$2`, tenantID, goldenID))
	if errors.Is(err, pgx.ErrNoRows) {
		return g, ErrNotFound
	}
	return g, err
}

func (p *Postgres) UpdateGoldenSnapshotStatus(ctx context.Context, tenantID, goldenID, status, manifestURI string, sizeBytes int64) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE golden_snapshots
		SET status=$3,
		    manifest_uri=COALESCE(NULLIF($4,''), manifest_uri),
		    size_bytes=CASE WHEN $5 > 0 THEN $5 ELSE size_bytes END,
		    updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, goldenID, status, manifestURI, sizeBytes)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) SetAgentGoldenSnapshot(ctx context.Context, tenantID, agentID, goldenID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE agents SET golden_snapshot_id=$3, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`, tenantID, agentID, textOrNil(goldenID))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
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
	if msg.ExecutionActorID == "" && t.ExecutionActorID != "" {
		msg.ExecutionActorID = t.ExecutionActorID
	}
	ev.TenantID, ev.SessionID, ev.TurnID = t.TenantID, t.SessionID, t.ID

	replyRaw, err := replyTargetJSON(t.ReplyTarget)
	if err != nil {
		return ev, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO turns (id, tenant_id, session_id, actor_id, execution_actor_id, parent_turn_id, orchestration_id, status, client_msg_id, reply_target_json, created_at, finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		t.ID, t.TenantID, t.SessionID, t.ActorID,
		textOrNil(t.ExecutionActorID), textOrNil(t.ParentTurnID), textOrNil(t.OrchestrationID),
		string(t.Status), textOrNil(t.ClientMsgID), replyRaw, t.CreatedAt, timeOrNil(t.FinishedAt),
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
		INSERT INTO messages (id, tenant_id, session_id, turn_id, execution_actor_id, role, parts_json, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		msg.ID, msg.TenantID, msg.SessionID, textOrNil(msg.TurnID), msg.ExecutionActorID, string(msg.Role), parts, msg.CreatedAt,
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
		SELECT `+turnColumns+`
		FROM turns
		WHERE tenant_id=$1 AND session_id=$2 AND status IN ('queued','running','waiting_approval')
		ORDER BY created_at DESC LIMIT 1`, tenantID, sessionID))
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

func (p *Postgres) ActiveTurnForActor(ctx context.Context, tenantID, actorID string) (contracts.Turn, error) {
	t, err := scanTurn(p.pool.QueryRow(ctx, `
		SELECT `+turnColumns+`
		FROM turns t
		WHERE t.tenant_id=$1
		  AND t.status IN ('queued','running','waiting_approval')
		  AND (
		      t.execution_actor_id=$2
		      OR (
		          (t.execution_actor_id IS NULL OR t.execution_actor_id='')
		          AND (
		              SELECT a.id FROM actors a
		              WHERE a.tenant_id = t.tenant_id AND a.session_id = t.session_id
		              ORDER BY a.is_primary DESC, a.created_at ASC, a.id ASC
		              LIMIT 1
		          ) = $2
		      )
		  )
		ORDER BY t.created_at DESC, t.id DESC
		LIMIT 1`, tenantID, actorID))
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

func (p *Postgres) ListActiveTurns(ctx context.Context, tenantID, sessionID string) ([]contracts.Turn, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT `+turnColumns+`
		FROM turns
		WHERE tenant_id=$1 AND session_id=$2 AND status IN ('queued','running','waiting_approval')
		ORDER BY created_at ASC, id ASC`, tenantID, sessionID)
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
		SELECT `+sessionColumns+`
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
		SELECT `+turnColumns+`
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

const (
	orchestrationColumns     = `id, tenant_id, session_id, parent_actor_id, created_by, status, title, COALESCE(metadata_json, '{}'::jsonb), created_at, updated_at, finished_at`
	orchestrationTaskColumns = `id, orchestration_id, tenant_id, name, role, actor_id, session_id, workspace_id, turn_id, status, output, error, created_at, updated_at, finished_at`
)

func scanOrchestration(row scanner) (contracts.ActorOrchestration, error) {
	var o contracts.ActorOrchestration
	var sessionID, parentActorID pgtype.Text
	var status string
	var metaRaw []byte
	var finishedAt pgtype.Timestamptz
	if err := row.Scan(
		&o.ID, &o.TenantID, &sessionID, &parentActorID, &o.CreatedBy,
		&status, &o.Title, &metaRaw, &o.CreatedAt, &o.UpdatedAt, &finishedAt,
	); err != nil {
		return o, err
	}
	o.Status = contracts.OrchestrationStatus(status)
	if sessionID.Valid {
		o.SessionID = sessionID.String
	}
	if parentActorID.Valid {
		o.ParentActorID = parentActorID.String
	}
	o.Metadata = scanJSONMetadata(metaRaw)
	if finishedAt.Valid {
		v := finishedAt.Time
		o.FinishedAt = &v
	}
	return o, nil
}

func scanOrchestrationTask(row scanner) (contracts.OrchestrationTask, error) {
	var t contracts.OrchestrationTask
	var actorID, sessionID, workspaceID, turnID pgtype.Text
	var status string
	var finishedAt pgtype.Timestamptz
	if err := row.Scan(
		&t.ID, &t.OrchestrationID, &t.TenantID, &t.Name, &t.Role,
		&actorID, &sessionID, &workspaceID, &turnID,
		&status, &t.Output, &t.Error, &t.CreatedAt, &t.UpdatedAt, &finishedAt,
	); err != nil {
		return t, err
	}
	t.Status = contracts.TurnStatus(status)
	if actorID.Valid {
		t.ActorID = actorID.String
	}
	if sessionID.Valid {
		t.SessionID = sessionID.String
	}
	if workspaceID.Valid {
		t.WorkspaceID = workspaceID.String
	}
	if turnID.Valid {
		t.TurnID = turnID.String
	}
	if finishedAt.Valid {
		v := finishedAt.Time
		t.FinishedAt = &v
	}
	return t, nil
}

func (p *Postgres) CreateOrchestration(ctx context.Context, o contracts.ActorOrchestration, tasks []contracts.OrchestrationTask) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	now := time.Now().UTC()
	if o.ID == "" {
		o.ID = "orch_" + NewID()[:16]
	}
	if o.Status == "" {
		o.Status = contracts.OrchestrationRunning
	}
	if o.CreatedAt.IsZero() {
		o.CreatedAt = now
	}
	if o.UpdatedAt.IsZero() {
		o.UpdatedAt = o.CreatedAt
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO actor_orchestrations (id, tenant_id, session_id, parent_actor_id, created_by, status, title, metadata_json, created_at, updated_at, finished_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		o.ID, o.TenantID, textOrNil(o.SessionID), textOrNil(o.ParentActorID),
		o.CreatedBy, string(o.Status), o.Title, jsonbOrEmpty(o.Metadata),
		o.CreatedAt, o.UpdatedAt, timeOrNil(o.FinishedAt),
	); err != nil {
		if isUniqueViolation(err) {
			return ErrConflict
		}
		return err
	}

	for _, t := range tasks {
		if t.ID == "" {
			t.ID = "otask_" + NewID()[:16]
		}
		if t.TenantID == "" {
			t.TenantID = o.TenantID
		}
		t.OrchestrationID = o.ID
		if t.Status == "" {
			t.Status = contracts.TurnQueued
		}
		if t.CreatedAt.IsZero() {
			t.CreatedAt = now
		}
		if t.UpdatedAt.IsZero() {
			t.UpdatedAt = t.CreatedAt
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO actor_orchestration_tasks (id, orchestration_id, tenant_id, name, role, actor_id, session_id, workspace_id, turn_id, status, output, error, created_at, updated_at, finished_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
			t.ID, t.OrchestrationID, t.TenantID, t.Name, t.Role,
			textOrNil(t.ActorID), textOrNil(t.SessionID), textOrNil(t.WorkspaceID), textOrNil(t.TurnID),
			string(t.Status), t.Output, t.Error, t.CreatedAt, t.UpdatedAt, timeOrNil(t.FinishedAt),
		); err != nil {
			if isUniqueViolation(err) {
				return ErrConflict
			}
			return err
		}
	}

	return tx.Commit(ctx)
}

func (p *Postgres) GetOrchestration(ctx context.Context, tenantID, orchID string) (contracts.ActorOrchestration, error) {
	o, err := scanOrchestration(p.pool.QueryRow(ctx, `
		SELECT `+orchestrationColumns+` FROM actor_orchestrations
		WHERE tenant_id=$1 AND id=$2`, tenantID, orchID))
	if errors.Is(err, pgx.ErrNoRows) {
		return o, ErrNotFound
	}
	if err != nil {
		return o, err
	}
	rows, err := p.pool.Query(ctx, `
		SELECT `+orchestrationTaskColumns+` FROM actor_orchestration_tasks
		WHERE tenant_id=$1 AND orchestration_id=$2
		ORDER BY created_at ASC, id ASC`, tenantID, orchID)
	if err != nil {
		return o, err
	}
	defer rows.Close()
	for rows.Next() {
		t, err := scanOrchestrationTask(rows)
		if err != nil {
			return o, err
		}
		o.Tasks = append(o.Tasks, t)
	}
	return o, rows.Err()
}

func (p *Postgres) ListOrchestrations(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.ActorOrchestration, error) {
	if limit <= 0 {
		limit = 100
	}
	query := `SELECT ` + orchestrationColumns + ` FROM actor_orchestrations WHERE tenant_id=$1`
	args := []any{tenantID}
	if sessionID != "" {
		args = append(args, sessionID)
		query += fmt.Sprintf(` AND session_id=$%d`, len(args))
	}
	args = append(args, limit)
	query += fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT $%d`, len(args))

	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.ActorOrchestration
	var ids []string
	byID := map[string]int{}
	for rows.Next() {
		o, err := scanOrchestration(rows)
		if err != nil {
			return nil, err
		}
		byID[o.ID] = len(out)
		ids = append(ids, o.ID)
		out = append(out, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()

	if len(ids) == 0 {
		return out, nil
	}
	trows, err := p.pool.Query(ctx, `
		SELECT `+orchestrationTaskColumns+` FROM actor_orchestration_tasks
		WHERE tenant_id=$1 AND orchestration_id = ANY($2)
		ORDER BY created_at ASC, id ASC`, tenantID, ids)
	if err != nil {
		return nil, err
	}
	defer trows.Close()
	for trows.Next() {
		t, err := scanOrchestrationTask(trows)
		if err != nil {
			return nil, err
		}
		if idx, ok := byID[t.OrchestrationID]; ok {
			out[idx].Tasks = append(out[idx].Tasks, t)
		}
	}
	return out, trows.Err()
}

func (p *Postgres) UpdateOrchestrationStatus(ctx context.Context, tenantID, orchID string, status contracts.OrchestrationStatus, finishedAt *time.Time) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actor_orchestrations
		SET status=$3, finished_at=$4, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, orchID, string(status), timeOrNil(finishedAt))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

func (p *Postgres) UpdateOrchestrationTask(ctx context.Context, tenantID, taskID string, status contracts.TurnStatus, output, errMsg string, finishedAt *time.Time) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE actor_orchestration_tasks
		SET status=$3, output=$4, error=$5, finished_at=$6, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		tenantID, taskID, string(status), output, errMsg, timeOrNil(finishedAt))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

var (
	_ Store = (*Memory)(nil)
	_ Store = (*Postgres)(nil)
)
