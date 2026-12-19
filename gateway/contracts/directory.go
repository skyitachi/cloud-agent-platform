package contracts

import "time"

// Tenant is the organization/workspace boundary.
type Tenant struct {
	ID        string    `json:"tenant_id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// User is a platform identity. TenantID is the user's home tenant.
type User struct {
	ID          string    `json:"user_id"`
	TenantID    string    `json:"tenant_id"`
	Email       string    `json:"email,omitempty"`
	DisplayName string    `json:"display_name,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// Member is a user's membership in a tenant.
type Member struct {
	TenantID    string    `json:"tenant_id"`
	UserID      string    `json:"user_id"`
	Role        string    `json:"role"` // owner | admin | member | viewer
	Email       string    `json:"email,omitempty"`
	DisplayName string    `json:"display_name,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// Agent is an agent configuration visible to the tenant.
type Agent struct {
	ID               string        `json:"agent_id"`
	TenantID         string        `json:"tenant_id"`
	Name             string        `json:"name"`
	HarnessType      string        `json:"harness_type"`
	Model            string        `json:"model,omitempty"`
	SystemPrompt     string        `json:"system_prompt,omitempty"`
	Policy           Policy        `json:"policy,omitempty"`
	RuntimeClass     string        `json:"runtime_class,omitempty"`
	DefaultFidelity  string        `json:"default_fidelity,omitempty"`
	SandboxConfig    SandboxConfig `json:"sandbox_config,omitempty"`
	GoldenSnapshotID string        `json:"golden_snapshot_id,omitempty"`
	CreatedAt        time.Time     `json:"created_at"`
	UpdatedAt        time.Time     `json:"updated_at"`
}

// IdentityLink maps an external channel identity to a platform user.
type IdentityLink struct {
	TenantID    string    `json:"tenant_id"`
	UserID      string    `json:"user_id"`
	Provider    string    `json:"provider"`
	ExternalUID string    `json:"external_uid"`
	CreatedAt   time.Time `json:"created_at"`
}

// ChannelBinding maps a channel conversation to a platform session.
type ChannelBinding struct {
	TenantID  string    `json:"tenant_id"`
	Provider  string    `json:"provider"`
	ChannelID string    `json:"channel_id"`
	ThreadID  string    `json:"thread_id"`
	SessionID string    `json:"session_id"`
	CreatedAt time.Time `json:"created_at"`
}

// SessionMember is a user's role on one shared session.
type SessionMember struct {
	TenantID    string    `json:"tenant_id"`
	SessionID   string    `json:"session_id"`
	UserID      string    `json:"user_id"`
	Role        string    `json:"role"` // owner | editor | viewer
	Email       string    `json:"email,omitempty"`
	DisplayName string    `json:"display_name,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// UserAPIKey is a personal API key for a platform user. Only the hash and a
// display prefix are stored; the raw key is returned once at creation.
type UserAPIKey struct {
	ID         string     `json:"id"`
	TenantID   string     `json:"tenant_id"`
	UserID     string     `json:"user_id"`
	Name       string     `json:"name,omitempty"`
	KeyPrefix  string     `json:"key_prefix"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
}
