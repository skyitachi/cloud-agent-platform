package contracts

import "time"

// Workspace is a tenant-scoped persistent directory shared by sessions.
type Workspace struct {
	ID                string    `json:"workspace_id"`
	TenantID          string    `json:"tenant_id"`
	OwnerID           string    `json:"owner_id"`
	Name              string    `json:"name"`
	Slug              string    `json:"slug"`
	Status            string    `json:"status"` // active | archived | deleted
	CurrentVersion    int64     `json:"current_version"`
	CurrentSnapshotID string    `json:"current_snapshot_id,omitempty"`
	QuotaBytes        int64     `json:"quota_bytes"`
	UsedBytes         int64     `json:"used_bytes"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// WorkspaceSnapshot is one immutable manifest version of a workspace.
type WorkspaceSnapshot struct {
	ID           string    `json:"id"`
	TenantID     string    `json:"tenant_id"`
	WorkspaceID  string    `json:"workspace_id"`
	Version      int64     `json:"version"`
	ManifestURI  string    `json:"manifest_uri"`
	SizeBytes    int64     `json:"size_bytes"`
	FileCount    int       `json:"file_count"`
	FencingToken int64     `json:"fencing_token"`
	TurnID       string    `json:"turn_id,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// WorkspaceLease serializes writers per workspace. A single writer prevents
// two sandbox Pods from dehydrating over each other.
type WorkspaceLease struct {
	WorkspaceID  string    `json:"workspace_id"`
	TenantID     string    `json:"tenant_id"`
	HolderID     string    `json:"holder_id"`
	SessionID    string    `json:"session_id,omitempty"`
	TurnID       string    `json:"turn_id,omitempty"`
	FencingToken int64     `json:"fencing_token"`
	ExpiresAt    time.Time `json:"expires_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// WorkspaceVersionCommit advances a workspace pointer without a turn (for
// example an explicit user upload through the Web UI).
type WorkspaceVersionCommit struct {
	TenantID        string
	WorkspaceID     string
	ExpectedVersion int64
	ManifestURI     string
	SizeBytes       int64
	FileCount       int
	FencingToken    int64
}

// ChannelWorkspaceBinding maps a channel conversation to a workspace.
type ChannelWorkspaceBinding struct {
	TenantID    string    `json:"tenant_id"`
	Provider    string    `json:"provider"`
	ChannelID   string    `json:"channel_id"`
	ThreadID    string    `json:"thread_id"`
	WorkspaceID string    `json:"workspace_id"`
	BoundBy     string    `json:"bound_by"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// WorkspaceBindingCode is a one-time code generated in the Web UI and sent to
// an external channel bot to bind that chat to a workspace.
type WorkspaceBindingCode struct {
	Code        string     `json:"code"`
	TenantID    string     `json:"tenant_id"`
	WorkspaceID string     `json:"workspace_id"`
	UserID      string     `json:"user_id"`
	Provider    string     `json:"provider"`
	ExpiresAt   time.Time  `json:"expires_at"`
	UsedAt      *time.Time `json:"used_at,omitempty"`
}
