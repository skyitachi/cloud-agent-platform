package directory

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"gateway/contracts"
	"gateway/store"
)

type Postgres struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Postgres { return &Postgres{pool: pool} }

func (p *Postgres) GetUser(ctx context.Context, userID string) (contracts.User, error) {
	var u contracts.User
	var email, name pgtype.Text
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, email, display_name, created_at
		FROM users WHERE id=$1`, userID,
	).Scan(&u.ID, &u.TenantID, &email, &name, &u.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return u, store.ErrNotFound
	}
	if err != nil {
		return u, err
	}
	if email.Valid {
		u.Email = email.String
	}
	if name.Valid {
		u.DisplayName = name.String
	}
	return u, nil
}

func (p *Postgres) GetTenant(ctx context.Context, tenantID string) (contracts.Tenant, error) {
	var t contracts.Tenant
	err := p.pool.QueryRow(ctx, `
		SELECT id, name, created_at FROM tenants WHERE id=$1`, tenantID,
	).Scan(&t.ID, &t.Name, &t.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, store.ErrNotFound
	}
	return t, err
}

func (p *Postgres) ListTenantsForUser(ctx context.Context, userID string) ([]contracts.Tenant, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT t.id, t.name, t.created_at
		FROM tenants t
		JOIN tenant_members m ON m.tenant_id = t.id
		WHERE m.user_id=$1
		ORDER BY t.name`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Tenant
	for rows.Next() {
		var t contracts.Tenant
		if err := rows.Scan(&t.ID, &t.Name, &t.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (p *Postgres) ListMembers(ctx context.Context, tenantID string) ([]contracts.Member, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT m.tenant_id, m.user_id, m.role, u.email, u.display_name, m.created_at
		FROM tenant_members m
		JOIN users u ON u.id = m.user_id
		WHERE m.tenant_id=$1
		ORDER BY m.created_at`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Member
	for rows.Next() {
		var m contracts.Member
		var email, name pgtype.Text
		if err := rows.Scan(&m.TenantID, &m.UserID, &m.Role, &email, &name, &m.CreatedAt); err != nil {
			return nil, err
		}
		if email.Valid {
			m.Email = email.String
		}
		if name.Valid {
			m.DisplayName = name.String
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (p *Postgres) GetMembership(ctx context.Context, tenantID, userID string) (string, error) {
	var role string
	err := p.pool.QueryRow(ctx, `
		SELECT role FROM tenant_members WHERE tenant_id=$1 AND user_id=$2`,
		tenantID, userID).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", store.ErrNotFound
	}
	return role, err
}

func (p *Postgres) EnsureUser(ctx context.Context, tenantID, email, displayName string) (contracts.User, error) {
	var u contracts.User
	var e, n pgtype.Text
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, email, display_name, created_at
		FROM users WHERE tenant_id=$1 AND email=$2 LIMIT 1`, tenantID, email,
	).Scan(&u.ID, &u.TenantID, &e, &n, &u.CreatedAt)
	if err == nil {
		if e.Valid {
			u.Email = e.String
		}
		if n.Valid {
			u.DisplayName = n.String
		}
		return u, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return u, err
	}

	id := "usr_" + store.NewID()[:16]
	now := time.Now().UTC()
	_, err = p.pool.Exec(ctx, `
		INSERT INTO users (id, tenant_id, email, display_name, created_at)
		VALUES ($1,$2,$3,$4,$5)`, id, tenantID, email, displayName, now)
	if err != nil {
		return contracts.User{}, err
	}
	return contracts.User{ID: id, TenantID: tenantID, Email: email, DisplayName: displayName, CreatedAt: now}, nil
}

func (p *Postgres) AddMember(ctx context.Context, tenantID, userID, role string) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO tenant_members (tenant_id, user_id, role)
		VALUES ($1,$2,$3)
		ON CONFLICT (tenant_id, user_id) DO UPDATE SET role=EXCLUDED.role`,
		tenantID, userID, role)
	return err
}

func (p *Postgres) UpdateMemberRole(ctx context.Context, tenantID, userID, role string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE tenant_members SET role=$3 WHERE tenant_id=$1 AND user_id=$2`,
		tenantID, userID, role)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func (p *Postgres) RemoveMember(ctx context.Context, tenantID, userID string) error {
	tag, err := p.pool.Exec(ctx, `
		DELETE FROM tenant_members WHERE tenant_id=$1 AND user_id=$2`,
		tenantID, userID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func scanAgent(row interface{ Scan(dest ...any) error }) (contracts.Agent, error) {
	var a contracts.Agent
	var model, systemPrompt, goldenSnapshotID pgtype.Text
	var policyRaw, sandboxConfigRaw []byte
	if err := row.Scan(&a.ID, &a.TenantID, &a.Name, &a.HarnessType, &model,
		&systemPrompt, &policyRaw, &a.RuntimeClass, &a.DefaultFidelity,
		&sandboxConfigRaw, &goldenSnapshotID, &a.CreatedAt, &a.UpdatedAt); err != nil {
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
	if len(sandboxConfigRaw) > 0 {
		_ = json.Unmarshal(sandboxConfigRaw, &a.SandboxConfig)
	}
	if goldenSnapshotID.Valid {
		a.GoldenSnapshotID = goldenSnapshotID.String
	}
	return a, nil
}

func (p *Postgres) ListAgents(ctx context.Context, tenantID string) ([]contracts.Agent, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, name, harness_type, model, system_prompt,
		       COALESCE(policy_json, '{}'::jsonb), runtime_class, default_fidelity,
		       COALESCE(sandbox_config_json, '{}'::jsonb), golden_snapshot_id,
		       created_at, updated_at
		FROM agents WHERE tenant_id=$1 ORDER BY name`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.Agent
	for rows.Next() {
		a, err := scanAgent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (p *Postgres) GetAgent(ctx context.Context, tenantID, agentID string) (contracts.Agent, error) {
	a, err := scanAgent(p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, name, harness_type, model, system_prompt,
		       COALESCE(policy_json, '{}'::jsonb), runtime_class, default_fidelity,
		       COALESCE(sandbox_config_json, '{}'::jsonb), golden_snapshot_id,
		       created_at, updated_at
		FROM agents WHERE tenant_id=$1 AND id=$2`, tenantID, agentID))
	if errors.Is(err, pgx.ErrNoRows) {
		return a, store.ErrNotFound
	}
	return a, err
}

func (p *Postgres) CreateAgent(ctx context.Context, a contracts.Agent) error {
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	}
	if a.UpdatedAt.IsZero() {
		a.UpdatedAt = a.CreatedAt
	}
	policy, err := json.Marshal(a.Policy)
	if err != nil {
		return err
	}
	sandboxConfig, err := json.Marshal(a.SandboxConfig)
	if err != nil {
		return err
	}
	_, err = p.pool.Exec(ctx, `
		INSERT INTO agents (id, tenant_id, name, harness_type, model, system_prompt, policy_json, runtime_class, default_fidelity, sandbox_config_json, golden_snapshot_id, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		a.ID, a.TenantID, a.Name, a.HarnessType, textOrNilDir(a.Model),
		textOrNilDir(a.SystemPrompt), policy, a.RuntimeClass, a.DefaultFidelity,
		sandboxConfig, textOrNilDir(a.GoldenSnapshotID), a.CreatedAt, a.UpdatedAt)
	if err != nil {
		if pgErr, ok := err.(interface{ SQLState() string }); ok && pgErr.SQLState() == "23505" {
			return store.ErrConflict
		}
	}
	return err
}

func (p *Postgres) UpdateAgent(ctx context.Context, a contracts.Agent) error {
	policy, err := json.Marshal(a.Policy)
	if err != nil {
		return err
	}
	sandboxConfig, err := json.Marshal(a.SandboxConfig)
	if err != nil {
		return err
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE agents
		SET name=$3, harness_type=$4, model=$5, system_prompt=$6, policy_json=$7,
		    runtime_class=$8, default_fidelity=$9, sandbox_config_json=$10,
		    golden_snapshot_id=$11, updated_at=now()
		WHERE tenant_id=$1 AND id=$2`,
		a.TenantID, a.ID, a.Name, a.HarnessType, textOrNilDir(a.Model),
		textOrNilDir(a.SystemPrompt), policy, a.RuntimeClass, a.DefaultFidelity,
		sandboxConfig, textOrNilDir(a.GoldenSnapshotID))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func (p *Postgres) DeleteAgent(ctx context.Context, tenantID, agentID string) error {
	tag, err := p.pool.Exec(ctx, `DELETE FROM agents WHERE tenant_id=$1 AND id=$2`, tenantID, agentID)
	if err != nil {
		if pgErr, ok := err.(interface{ SQLState() string }); ok && pgErr.SQLState() == "23503" {
			return store.ErrConflict
		}
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func textOrNilDir(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func (p *Postgres) GetIdentityLink(ctx context.Context, provider, externalUID string) (contracts.IdentityLink, error) {
	var l contracts.IdentityLink
	err := p.pool.QueryRow(ctx, `
		SELECT tenant_id, user_id, provider, external_uid, created_at
		FROM identity_links WHERE provider=$1 AND external_uid=$2`,
		provider, externalUID,
	).Scan(&l.TenantID, &l.UserID, &l.Provider, &l.ExternalUID, &l.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, store.ErrNotFound
	}
	return l, err
}

func (p *Postgres) CreateIdentityLink(ctx context.Context, link contracts.IdentityLink) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO identity_links (tenant_id, user_id, provider, external_uid)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (provider, external_uid) DO UPDATE SET
			tenant_id=EXCLUDED.tenant_id, user_id=EXCLUDED.user_id`,
		link.TenantID, link.UserID, link.Provider, link.ExternalUID)
	return err
}

func (p *Postgres) CreateBindingCode(ctx context.Context, code, tenantID, userID, provider string, expiresAt time.Time) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO identity_binding_codes (code, tenant_id, user_id, provider, expires_at)
		VALUES ($1,$2,$3,$4,$5)`, code, tenantID, userID, provider, expiresAt)
	return err
}

func (p *Postgres) ConsumeBindingCode(ctx context.Context, code, provider string) (contracts.IdentityLink, error) {
	var l contracts.IdentityLink
	err := p.pool.QueryRow(ctx, `
		UPDATE identity_binding_codes
		SET used_at = now()
		WHERE code=$1 AND provider=$2 AND used_at IS NULL AND expires_at > now()
		RETURNING tenant_id, user_id, provider`,
		code, provider,
	).Scan(&l.TenantID, &l.UserID, &l.Provider)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, store.ErrNotFound
	}
	return l, err
}

func (p *Postgres) GetChannelBinding(ctx context.Context, provider, channelID, threadID string) (contracts.ChannelBinding, error) {
	var b contracts.ChannelBinding
	err := p.pool.QueryRow(ctx, `
		SELECT tenant_id, provider, channel_id, thread_id, session_id, created_at
		FROM channel_bindings
		WHERE provider=$1 AND channel_id=$2 AND thread_id=$3`,
		provider, channelID, threadID,
	).Scan(&b.TenantID, &b.Provider, &b.ChannelID, &b.ThreadID, &b.SessionID, &b.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return b, store.ErrNotFound
	}
	return b, err
}

func (p *Postgres) CreateChannelBinding(ctx context.Context, b contracts.ChannelBinding) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO channel_bindings (tenant_id, provider, channel_id, thread_id, session_id)
		VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (provider, channel_id, thread_id) DO NOTHING`,
		b.TenantID, b.Provider, b.ChannelID, b.ThreadID, b.SessionID)
	return err
}

func (p *Postgres) SetChannelBinding(ctx context.Context, b contracts.ChannelBinding) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO channel_bindings (tenant_id, provider, channel_id, thread_id, session_id)
		VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (provider, channel_id, thread_id) DO UPDATE SET
			tenant_id=EXCLUDED.tenant_id, session_id=EXCLUDED.session_id`,
		b.TenantID, b.Provider, b.ChannelID, b.ThreadID, b.SessionID)
	return err
}

func (p *Postgres) CreateWorkspaceBindingCode(ctx context.Context, code, tenantID, workspaceID, userID, provider string, expiresAt time.Time) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO workspace_binding_codes (code, tenant_id, workspace_id, user_id, provider, expires_at)
		VALUES ($1,$2,$3,$4,$5,$6)`,
		code, tenantID, workspaceID, userID, provider, expiresAt)
	return err
}

func (p *Postgres) ConsumeWorkspaceBindingCode(ctx context.Context, code, provider string) (contracts.WorkspaceBindingCode, error) {
	var b contracts.WorkspaceBindingCode
	err := p.pool.QueryRow(ctx, `
		UPDATE workspace_binding_codes
		SET used_at = now()
		WHERE code=$1 AND provider=$2 AND used_at IS NULL AND expires_at > now()
		RETURNING code, tenant_id, workspace_id, user_id, provider, expires_at, used_at`,
		code, provider,
	).Scan(&b.Code, &b.TenantID, &b.WorkspaceID, &b.UserID, &b.Provider, &b.ExpiresAt, &b.UsedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return b, store.ErrNotFound
	}
	return b, err
}

func (p *Postgres) GetChannelWorkspaceBinding(ctx context.Context, provider, channelID, threadID string) (contracts.ChannelWorkspaceBinding, error) {
	var b contracts.ChannelWorkspaceBinding
	err := p.pool.QueryRow(ctx, `
		SELECT tenant_id, provider, channel_id, thread_id, workspace_id, bound_by, updated_at
		FROM channel_workspace_bindings
		WHERE provider=$1 AND channel_id=$2 AND thread_id=$3`,
		provider, channelID, threadID,
	).Scan(&b.TenantID, &b.Provider, &b.ChannelID, &b.ThreadID, &b.WorkspaceID, &b.BoundBy, &b.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return b, store.ErrNotFound
	}
	return b, err
}

func (p *Postgres) SetChannelWorkspaceBinding(ctx context.Context, b contracts.ChannelWorkspaceBinding) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO channel_workspace_bindings
			(tenant_id, provider, channel_id, thread_id, workspace_id, bound_by, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,now())
		ON CONFLICT (provider, channel_id, thread_id) DO UPDATE SET
			tenant_id=EXCLUDED.tenant_id,
			workspace_id=EXCLUDED.workspace_id,
			bound_by=EXCLUDED.bound_by,
			updated_at=now()`,
		b.TenantID, b.Provider, b.ChannelID, b.ThreadID, b.WorkspaceID, b.BoundBy)
	return err
}

func (p *Postgres) DeleteChannelWorkspaceBinding(ctx context.Context, provider, channelID, threadID string) error {
	_, err := p.pool.Exec(ctx, `
		DELETE FROM channel_workspace_bindings
		WHERE provider=$1 AND channel_id=$2 AND thread_id=$3`,
		provider, channelID, threadID)
	return err
}

func (p *Postgres) GetSessionMemberRole(ctx context.Context, tenantID, sessionID, userID string) (string, error) {
	var role string
	err := p.pool.QueryRow(ctx, `
		SELECT role FROM session_members
		WHERE tenant_id=$1 AND session_id=$2 AND user_id=$3`,
		tenantID, sessionID, userID).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", store.ErrNotFound
	}
	return role, err
}

func (p *Postgres) ListSessionMembers(ctx context.Context, tenantID, sessionID string) ([]contracts.SessionMember, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT sm.tenant_id, sm.session_id, sm.user_id, sm.role,
		       u.email, u.display_name, sm.created_at
		FROM session_members sm
		JOIN users u ON u.id = sm.user_id
		WHERE sm.tenant_id=$1 AND sm.session_id=$2
		ORDER BY (sm.role = 'owner') DESC, sm.created_at`,
		tenantID, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.SessionMember
	for rows.Next() {
		var m contracts.SessionMember
		var email, name pgtype.Text
		if err := rows.Scan(&m.TenantID, &m.SessionID, &m.UserID, &m.Role,
			&email, &name, &m.CreatedAt); err != nil {
			return nil, err
		}
		if email.Valid {
			m.Email = email.String
		}
		if name.Valid {
			m.DisplayName = name.String
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (p *Postgres) UpsertSessionMember(ctx context.Context, m contracts.SessionMember) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO session_members (tenant_id, session_id, user_id, role)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (session_id, user_id) DO UPDATE SET
			role=EXCLUDED.role`,
		m.TenantID, m.SessionID, m.UserID, m.Role)
	return err
}

func (p *Postgres) RemoveSessionMember(ctx context.Context, tenantID, sessionID, userID string) error {
	tag, err := p.pool.Exec(ctx, `
		DELETE FROM session_members
		WHERE tenant_id=$1 AND session_id=$2 AND user_id=$3`,
		tenantID, sessionID, userID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func (p *Postgres) CreateUserAPIKey(ctx context.Context, key contracts.UserAPIKey, keyHash string) error {
	if key.CreatedAt.IsZero() {
		key.CreatedAt = time.Now().UTC()
	}
	_, err := p.pool.Exec(ctx, `
		INSERT INTO user_api_keys (id, tenant_id, user_id, name, key_prefix, key_hash, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		key.ID, key.TenantID, key.UserID, key.Name, key.KeyPrefix, keyHash, key.CreatedAt)
	return err
}

func (p *Postgres) ListUserAPIKeys(ctx context.Context, tenantID, userID string) ([]contracts.UserAPIKey, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, tenant_id, user_id, name, key_prefix, created_at, last_used_at, revoked_at
		FROM user_api_keys
		WHERE tenant_id=$1 AND user_id=$2 AND revoked_at IS NULL
		ORDER BY created_at DESC`, tenantID, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []contracts.UserAPIKey
	for rows.Next() {
		var k contracts.UserAPIKey
		var lastUsed pgtype.Timestamptz
		if err := rows.Scan(&k.ID, &k.TenantID, &k.UserID, &k.Name, &k.KeyPrefix,
			&k.CreatedAt, &lastUsed, &k.RevokedAt); err != nil {
			return nil, err
		}
		if lastUsed.Valid {
			t := lastUsed.Time
			k.LastUsedAt = &t
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

func (p *Postgres) RevokeUserAPIKey(ctx context.Context, tenantID, userID, keyID string) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE user_api_keys SET revoked_at=now()
		WHERE id=$1 AND tenant_id=$2 AND user_id=$3 AND revoked_at IS NULL`,
		keyID, tenantID, userID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func (p *Postgres) LookupUserAPIKey(ctx context.Context, keyHash string) (contracts.UserAPIKey, error) {
	var k contracts.UserAPIKey
	err := p.pool.QueryRow(ctx, `
		SELECT id, tenant_id, user_id, name, key_prefix, created_at, revoked_at
		FROM user_api_keys
		WHERE key_hash=$1 AND revoked_at IS NULL`, keyHash,
	).Scan(&k.ID, &k.TenantID, &k.UserID, &k.Name, &k.KeyPrefix, &k.CreatedAt, &k.RevokedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return k, store.ErrNotFound
	}
	return k, err
}

func (p *Postgres) TouchUserAPIKey(ctx context.Context, keyID string) error {
	_, err := p.pool.Exec(ctx, `
		UPDATE user_api_keys SET last_used_at=now() WHERE id=$1`, keyID)
	return err
}

func (p *Postgres) DeleteWorkspaceBindings(ctx context.Context, workspaceID string) error {
	if _, err := p.pool.Exec(ctx, `DELETE FROM channel_workspace_bindings WHERE workspace_id=$1`, workspaceID); err != nil {
		return err
	}
	_, err := p.pool.Exec(ctx, `DELETE FROM workspace_binding_codes WHERE workspace_id=$1`, workspaceID)
	return err
}

func (p *Postgres) DeleteSessionMembers(ctx context.Context, tenantID, sessionID string) error {
	_, err := p.pool.Exec(ctx, `
		DELETE FROM session_members WHERE tenant_id=$1 AND session_id=$2`, tenantID, sessionID)
	return err
}
