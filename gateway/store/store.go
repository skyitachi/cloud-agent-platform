// Package store is the authoritative persistence layer for sessions, turns,
// messages, events, snapshots, and Pod leases. PostgreSQL is the P0
// implementation; Memory is used by tests and local development.
package store

import (
	"context"
	"errors"
	"time"

	"gateway/contracts"
)

var (
	ErrNotFound = errors.New("store: not found")
	ErrConflict = errors.New("store: version conflict")
)

// Snapshot is one immutable workspace or harness-checkpoint version.
type Snapshot struct {
	ID           string
	TenantID     string
	SessionID    string
	Kind         string // workspace | checkpoint
	HarnessType  string
	Version      int64
	S3URI        string
	LeaseID      string
	FencingToken int64
	CreatedAt    time.Time
}

// SessionVersion is the atomic pointer to the active snapshots and message
// head. It only advances after both snapshots are durably uploaded.
type SessionVersion struct {
	SessionID            string
	TenantID             string
	WorkspaceSnapshotID  string
	CheckpointSnapshotID string
	HeadMessageID        string
	WorkspaceVersion     int64
	CheckpointVersion    int64
	NativeID             string
	NativeHarness        string
	UpdatedAt            time.Time
}

// Lease maps a session to its active Sandbox Pod. In P0 fencing_token is
// recorded but not enforced; P2 makes it authoritative.
type Lease struct {
	SessionID    string
	TenantID     string
	ClaimName    string
	PodFQDN      string
	LeaseID      string
	FencingToken int64
	ExpiresAt    time.Time
	UpdatedAt    time.Time
}

// TurnCommit is the single transaction that makes a turn durable: messages,
// events, snapshots, and version pointers advance together.
type TurnCommit struct {
	TenantID   string
	SessionID  string
	TurnID     string
	Status     contracts.TurnStatus
	FinishedAt *time.Time

	Messages []contracts.Message
	Events   []contracts.Event

	// Legacy session-scoped workspace snapshot (pre-workspace-entity data).
	WorkspaceSnapshot *Snapshot
	// CheckpointSnapshot is /agent-home, still session-scoped.
	CheckpointSnapshot *Snapshot
	HeadMessageID      string

	ExpectedWorkspaceVersion  int64
	ExpectedCheckpointVersion int64

	// Harness-native resume state reported by the turn's terminal event.
	NativeID      string
	NativeHarness string

	// Usage is recorded atomically with a completed turn.
	Usage   *contracts.UsageRecord
	AgentID string
	Model   string

	// New workspace-entity commit path. When WorkspaceID is set, the
	// transaction advances workspaces.current_version atomically instead of
	// the legacy session_versions.workspace_* pointer.
	WorkspaceID           string
	WorkspaceManifestURI  string
	WorkspaceSizeBytes    int64
	WorkspaceFileCount    int
	WorkspaceFencingToken int64
}

// Store is the persistence contract used by the control plane.
type Store interface {
	Ping(ctx context.Context) error
	CreateSession(ctx context.Context, s contracts.Session) error
	LookupSessionTenant(ctx context.Context, sessionID string) (string, error)
	GetSession(ctx context.Context, tenantID, sessionID string) (contracts.Session, error)
	ListSessions(ctx context.Context, tenantID string, limit int) ([]contracts.Session, error)
	UpdateSessionStatus(ctx context.Context, tenantID, sessionID string, status contracts.SessionStatus) error

	CreateTurn(ctx context.Context, t contracts.Turn) error
	GetTurn(ctx context.Context, tenantID, turnID string) (contracts.Turn, error)
	UpdateTurnStatus(ctx context.Context, tenantID, turnID string, status contracts.TurnStatus, finishedAt *time.Time) error
	// MarkTurnRunning atomically moves a queued turn to running. It returns
	// false when the turn was already canceled/finished and must not run.
	MarkTurnRunning(ctx context.Context, tenantID, turnID string) (bool, error)
	ActiveTurn(ctx context.Context, tenantID, sessionID string) (contracts.Turn, error)
	ListQueuedTurns(ctx context.Context, limit int) ([]contracts.Turn, error)

	// SubmitTurn atomically creates a queued turn, its user message, and its
	// first event, assigning the event seq under a per-session lock.
	SubmitTurn(ctx context.Context, t contracts.Turn, msg contracts.Message, ev contracts.Event) (contracts.Event, error)
	// AppendSessionEvent assigns the next seq and appends one event.
	AppendSessionEvent(ctx context.Context, ev contracts.Event) (contracts.Event, error)

	AppendMessage(ctx context.Context, m contracts.Message) error
	ListMessages(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.Message, error)

	AppendEvent(ctx context.Context, e contracts.Event) error
	ListEvents(ctx context.Context, tenantID, sessionID string, afterSeq int64, limit int) ([]contracts.Event, error)

	CreateSnapshot(ctx context.Context, s Snapshot) error
	GetSnapshot(ctx context.Context, tenantID, snapshotID string) (Snapshot, error)
	CommitTurn(ctx context.Context, c TurnCommit) error
	GetSessionVersion(ctx context.Context, tenantID, sessionID string) (SessionVersion, error)

	UpsertLease(ctx context.Context, l Lease) error
	GetLease(ctx context.Context, sessionID string) (Lease, error)
	DeleteLease(ctx context.Context, sessionID string) error
	ListExpiredLeases(ctx context.Context, now time.Time) ([]Lease, error)

	// Workspaces and persistent workspace snapshots.
	CreateWorkspace(ctx context.Context, w contracts.Workspace) error
	GetWorkspace(ctx context.Context, tenantID, workspaceID string) (contracts.Workspace, error)
	GetWorkspaceBySlug(ctx context.Context, tenantID, slug string) (contracts.Workspace, error)
	ListWorkspaces(ctx context.Context, tenantID string) ([]contracts.Workspace, error)
	UpdateWorkspaceName(ctx context.Context, tenantID, workspaceID, name string) error
	DeleteWorkspace(ctx context.Context, tenantID, workspaceID string) error
	EnsureDefaultWorkspace(ctx context.Context, tenantID, ownerID string) (contracts.Workspace, error)
	SetSessionWorkspace(ctx context.Context, tenantID, sessionID, workspaceID string) error

	GetWorkspaceSnapshot(ctx context.Context, tenantID, snapshotID string) (contracts.WorkspaceSnapshot, error)
	ListWorkspaceSnapshots(ctx context.Context, tenantID, workspaceID string, limit int) ([]contracts.WorkspaceSnapshot, error)
	ListAllWorkspaces(ctx context.Context) ([]contracts.Workspace, error)
	PruneWorkspaceSnapshots(ctx context.Context, tenantID, workspaceID string, keep int) ([]contracts.WorkspaceSnapshot, error)
	CommitWorkspaceVersion(ctx context.Context, c contracts.WorkspaceVersionCommit) error

	AcquireWorkspaceLease(ctx context.Context, l contracts.WorkspaceLease) (contracts.WorkspaceLease, error)
	RenewWorkspaceLease(ctx context.Context, workspaceID string, fencingToken int64, expiresAt time.Time) error
	ReleaseWorkspaceLease(ctx context.Context, workspaceID string, fencingToken int64) error
	GetWorkspaceLease(ctx context.Context, workspaceID string) (contracts.WorkspaceLease, error)
	// ValidateWorkspaceWrite checks expected version and active fencing lease
	// before writing a manifest object.
	ValidateWorkspaceWrite(ctx context.Context, tenantID, workspaceID string, expectedVersion, fencingToken int64) error

	// RecoverStaleState clears in-flight turn/lease state left behind by a
	// previous gateway process (P0 single-replica deployments).
	RecoverStaleState(ctx context.Context) (int, error)
	// AcquireLeaderLock tries a cluster-wide advisory lock (PostgreSQL). The
	// returned release function must be called when the leader work stops.
	AcquireLeaderLock(ctx context.Context, name string) (release func(), acquired bool, err error)

	// Session/workspace lifecycle and erasure.
	ArchiveSession(ctx context.Context, tenantID, sessionID string) error
	DeleteSession(ctx context.Context, tenantID, sessionID string) ([]string, error)
	ListSessionsByWorkspace(ctx context.Context, tenantID, workspaceID string) ([]contracts.Session, error)
	ListDeletedWorkspacesBefore(ctx context.Context, before time.Time) ([]contracts.Workspace, error)
	// PurgeWorkspace hard-deletes a workspace row and its snapshots after all
	// sessions bound to it have been removed; it returns manifest URIs to delete.
	PurgeWorkspace(ctx context.Context, tenantID, workspaceID string) ([]string, error)

	// Agents.
	GetAgent(ctx context.Context, tenantID, agentID string) (contracts.Agent, error)

	// Skills.
	CreateSkill(ctx context.Context, skill contracts.Skill, version contracts.SkillVersion) error
	GetSkill(ctx context.Context, tenantID, skillID string) (contracts.Skill, error)
	ListSkills(ctx context.Context, tenantID string) ([]contracts.Skill, error)
	GetSkillVersion(ctx context.Context, tenantID, skillID string, version int64) (contracts.SkillVersion, error)
	AddSkillVersion(ctx context.Context, tenantID, skillID, description string, version contracts.SkillVersion) (contracts.Skill, error)
	DeleteSkill(ctx context.Context, tenantID, skillID string) error

	// Session fork / usage / audit.
	ForkSession(ctx context.Context, in contracts.ForkSessionInput) (contracts.Session, error)
	ListUsage(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.UsageRecord, error)
	UsageTotals(ctx context.Context, tenantID string) (contracts.UsageTotals, error)
	UsageTotalsSince(ctx context.Context, tenantID string, since time.Time) (contracts.UsageTotals, error)
	AppendAudit(ctx context.Context, e contracts.AuditEntry) error
	ListAudit(ctx context.Context, tenantID string, limit int) ([]contracts.AuditEntry, error)
}

func key(tenantID, sessionID string) string { return tenantID + "/" + sessionID }
