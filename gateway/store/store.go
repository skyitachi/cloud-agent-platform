// Package store is the authoritative persistence layer for sessions, turns,
// messages, events, snapshots, and Pod leases. PostgreSQL is the P0
// implementation; Memory is used by tests and local development.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"gateway/contracts"
)

var (
	ErrNotFound = errors.New("store: not found")
	ErrConflict = errors.New("store: version conflict")
)

// Worker status values.
const (
	WorkerStatusActive   = "active"
	WorkerStatusDraining = "draining"
	WorkerStatusReleased = "released"
)

// Worker is a claimed warm-pool Sandbox Pod hosting an actor. Rows are kept
// after release for audit; only status=active rows participate in assignment.
type Worker struct {
	ID                       string
	TenantID                 string
	Pool                     string
	ClaimName                string
	SandboxName              string
	PodName                  string
	PodFQDN                  string
	LeaseID                  string
	Status                   string
	ActorID                  string
	FencingToken             int64
	RuntimeClass             string
	RuntimeVersion           string
	RuntimeMode              string
	NodeName                 string
	RuntimeSandboxID         string
	HydratedWorkspaceVersion int64
	AssignedAt               *time.Time
	ClaimExpiresAt           *time.Time
	ExpiresAt                *time.Time
	ReleasedAt               *time.Time
	CreatedAt                time.Time
	UpdatedAt                time.Time
}

// ActorSnapshot is one immutable multi-fidelity actor snapshot (rootfs or
// memory). It indexes objects stored in RustFS/S3; the manifest itself is
// fetched from ManifestURI.
type ActorSnapshot struct {
	ID                         string
	TenantID                   string
	ActorID                    string
	SessionID                  string
	ParentSnapshotID           string
	Fidelity                   string
	Status                     string
	RuntimeClass               string
	RuntimeVersion             string
	Arch                       string
	ImageDigest                string
	BuildTag                   string
	SandboxConfigHash          string
	WorkspaceID                string
	WorkspaceVersionAtCapture  int64
	CheckpointVersionAtCapture int64
	ManifestURI                string
	SizeBytes                  int64
	CreatedAt                  time.Time
	UpdatedAt                  time.Time
}

// GoldenSnapshot is an immutable pre-baked snapshot for an Agent template.
type GoldenSnapshot struct {
	ID                string
	TenantID          string
	AgentID           string
	Fidelity          string
	Status            string
	RuntimeClass      string
	RuntimeVersion    string
	Arch              string
	ImageDigest       string
	BuildTag          string
	SandboxConfigHash string
	ManifestURI       string
	SizeBytes         int64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// Snapshot status values.
const (
	SnapshotStatusCreating    = "creating"
	SnapshotStatusReady       = "ready"
	SnapshotStatusInvalidated = "invalidated"
	SnapshotStatusDeleted     = "deleted"
)

// Worker runtime mode values.
const (
	RuntimeModeNative = "native"
	RuntimeModeHolder = "holder"
)

// Snapshot is one immutable workspace or harness-checkpoint version.
type Snapshot struct {
	ID           string
	TenantID     string
	SessionID    string
	ActorID      string
	Kind         string // workspace | checkpoint
	Fidelity     string // volumes | rootfs | memory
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
	TenantID         string
	SessionID        string
	TurnID           string
	ExecutionActorID string
	Status           contracts.TurnStatus
	FinishedAt       *time.Time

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

	// Outbox deliveries enqueued atomically in the same transaction as the turn commit.
	Outbox []contracts.OutboxDelivery
}

// ActorFilter narrows ListActors queries within a tenant.
type ActorFilter struct {
	SessionID      string
	StandaloneOnly bool
	Status         contracts.ActorStatus
	Role           string
	Limit          int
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
	ActiveTurnForActor(ctx context.Context, tenantID, actorID string) (contracts.Turn, error)
	ListActiveTurns(ctx context.Context, tenantID, sessionID string) ([]contracts.Turn, error)
	ListQueuedTurns(ctx context.Context, limit int) ([]contracts.Turn, error)

	// SubmitTurn atomically creates a queued turn, its user message, and its
	// first event, assigning the event seq under a per-session lock.
	SubmitTurn(ctx context.Context, t contracts.Turn, msg contracts.Message, ev contracts.Event) (contracts.Event, error)
	// AppendSessionEvent assigns the next seq and appends one event.
	AppendSessionEvent(ctx context.Context, ev contracts.Event) (contracts.Event, error)

	AppendMessage(ctx context.Context, m contracts.Message) error
	ListMessages(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.Message, error)
	ListMessagesByTurn(ctx context.Context, tenantID, sessionID, turnID string) ([]contracts.Message, error)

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

	// Actor / worker lifecycle (actor abstraction).
	CreateActor(ctx context.Context, a contracts.Actor) error
	GetActor(ctx context.Context, tenantID, actorID string) (contracts.Actor, error)
	GetActorBySession(ctx context.Context, tenantID, sessionID string) (contracts.Actor, error)
	ListActors(ctx context.Context, tenantID string, f ActorFilter) ([]contracts.Actor, error)
	ListActorsBySession(ctx context.Context, tenantID, sessionID string) ([]contracts.Actor, error)
	UpdateActorMetadata(ctx context.Context, tenantID, actorID, name, role string, metadata json.RawMessage) error
	DeleteActor(ctx context.Context, tenantID, actorID string) error
	UpdateActorState(ctx context.Context, tenantID, actorID string, status contracts.ActorStatus, workerID, workspaceID string, idleSince, suspendedAt *time.Time) error
	// CASBeginResume atomically moves an actor to resuming. When expectWorkerID
	// is non-empty it only succeeds from running+idle (warm reuse); otherwise
	// it only succeeds from suspended/failed (fresh resume).
	CASBeginResume(ctx context.Context, tenantID, actorID, expectWorkerID string) (bool, error)
	// CASBeginSuspend atomically moves an actor to suspending. When
	// expectIdleSince is non-nil it only succeeds from running with that exact
	// idle_since (idle reaper); otherwise from running/resuming with matching
	// worker (or any worker when expectWorkerID is empty).
	CASBeginSuspend(ctx context.Context, tenantID, actorID, expectWorkerID string, expectIdleSince *time.Time) (bool, error)
	MarkActorIdle(ctx context.Context, tenantID, actorID, workerID, workspaceID string, idleSince time.Time) error
	MarkActorSuspended(ctx context.Context, tenantID, actorID string) error
	MarkActorFailed(ctx context.Context, tenantID, actorID string) error
	ListIdleActors(ctx context.Context, before time.Time) ([]contracts.Actor, error)
	// ListStaleActors returns actors stuck in resuming/suspending since before.
	ListStaleActors(ctx context.Context, before time.Time) ([]contracts.Actor, error)
	// ListStaleActorsByStatus returns actors in status whose updated_at is
	// before the cutoff (used for stale resuming/suspending recovery).
	ListStaleActorsByStatus(ctx context.Context, status contracts.ActorStatus, before time.Time) ([]contracts.Actor, error)
	// BackfillLegacyActorRuntimeClass migrates actors created before 0012
	// (runtime_class='runc' by column default) to the platform default class.
	BackfillLegacyActorRuntimeClass(ctx context.Context, runtimeClass string) (int64, error)
	// UpdateActorRuntime pins a new runtime class/fidelity/config on one actor.
	// When invalidateSnapshot is true it clears last_snapshot_id/fidelity and
	// marks the superseded snapshot invalidated.
	UpdateActorRuntime(ctx context.Context, tenantID, actorID, runtimeClass, fidelity string, cfg contracts.SandboxConfig, invalidateSnapshot bool) error

	// Multi-fidelity actor snapshots and golden template snapshots.
	CreateActorSnapshot(ctx context.Context, s ActorSnapshot) error
	GetActorSnapshot(ctx context.Context, tenantID, snapshotID string) (ActorSnapshot, error)
	UpdateActorSnapshotStatus(ctx context.Context, tenantID, snapshotID, status, manifestURI string, sizeBytes int64) error
	ListActorSnapshots(ctx context.Context, tenantID, actorID string, limit int) ([]ActorSnapshot, error)
	ListPrunableActorSnapshots(ctx context.Context, keepPerActor int, staleBefore time.Time) ([]ActorSnapshot, error)
	ListCreatingActorSnapshots(ctx context.Context, before time.Time) ([]ActorSnapshot, error)
	ListAllActorSnapshots(ctx context.Context) ([]ActorSnapshot, error)
	MarkActorSuspendedWithSnapshot(ctx context.Context, tenantID, actorID, snapshotID, fidelity string, wsVersion int64) error
	CreateGoldenSnapshot(ctx context.Context, g GoldenSnapshot) error
	GetGoldenSnapshot(ctx context.Context, tenantID, goldenID string) (GoldenSnapshot, error)
	UpdateGoldenSnapshotStatus(ctx context.Context, tenantID, goldenID, status, manifestURI string, sizeBytes int64) error
	SetAgentGoldenSnapshot(ctx context.Context, tenantID, agentID, goldenID string) error

	CreateWorker(ctx context.Context, w Worker) error
	GetWorker(ctx context.Context, tenantID, workerID string) (Worker, error)
	GetActiveWorkerForActor(ctx context.Context, tenantID, actorID string) (Worker, error)
	UpdateWorker(ctx context.Context, tenantID, workerID string, sandboxName, podName, podFQDN string, claimExpiresAt *time.Time, assignedAt *time.Time) error
	UpdateWorkerLease(ctx context.Context, tenantID, workerID string, expiresAt time.Time, fencingToken int64) error
	UpdateWorkerHydratedWorkspace(ctx context.Context, tenantID, workerID string, wsVersion int64) error
	ReleaseWorker(ctx context.Context, tenantID, workerID string) error
	ListExpiredWorkers(ctx context.Context, now time.Time) ([]Worker, error)

	// Multi-actor orchestrations.
	CreateOrchestration(ctx context.Context, o contracts.ActorOrchestration, tasks []contracts.OrchestrationTask) error
	GetOrchestration(ctx context.Context, tenantID, orchID string) (contracts.ActorOrchestration, error)
	ListOrchestrations(ctx context.Context, tenantID, sessionID string, limit int) ([]contracts.ActorOrchestration, error)
	UpdateOrchestrationStatus(ctx context.Context, tenantID, orchID string, status contracts.OrchestrationStatus, finishedAt *time.Time) error
	UpdateOrchestrationTask(ctx context.Context, tenantID, taskID string, status contracts.TurnStatus, output, errMsg string, finishedAt *time.Time) error

	// Transactional outbox for durable, idempotent external side effects.
	EnqueueOutbox(ctx context.Context, d contracts.OutboxDelivery) (contracts.OutboxDelivery, error)
	GetOutbox(ctx context.Context, tenantID, id string) (contracts.OutboxDelivery, error)
	ClaimDueOutbox(ctx context.Context, channel string, now time.Time, lease time.Duration, limit int) ([]contracts.OutboxDelivery, error)
	ClaimOutboxByID(ctx context.Context, id string, now time.Time, lease time.Duration) (contracts.OutboxDelivery, bool, error)
	MarkOutboxSent(ctx context.Context, id string, result json.RawMessage, sentAt time.Time) error
	MarkOutboxRetry(ctx context.Context, id string, nextAttemptAt time.Time, lastErr string, permanent bool) error
	MarkOutboxNeedsHuman(ctx context.Context, id string, lastErr string) error
	ReplayOutbox(ctx context.Context, tenantID, id string) (contracts.OutboxDelivery, error)
	ListOutbox(ctx context.Context, tenantID string, status contracts.OutboxStatus, limit int) ([]contracts.OutboxDelivery, error)
	ListOutboxByTurn(ctx context.Context, tenantID, turnID string) ([]contracts.OutboxDelivery, error)

	// Durable human-in-the-loop approvals for suspend/resume turn gating.
	CreateApproval(ctx context.Context, a contracts.Approval) (contracts.Approval, error)
	GetApproval(ctx context.Context, tenantID, id string) (contracts.Approval, error)
	ListApprovals(ctx context.Context, tenantID string, filter contracts.ApprovalFilter) ([]contracts.Approval, error)
	DecideApproval(ctx context.Context, tenantID, id string, decision contracts.ApprovalStatus, decidedBy, note string, now time.Time) (contracts.Approval, error)
	SetApprovalOutbox(ctx context.Context, tenantID, id, deliveryID string) error
	SetApprovalResumeTurn(ctx context.Context, tenantID, id, resumeTurnID string) error
	ListApprovalsByResumeTurn(ctx context.Context, tenantID, resumeTurnID string) ([]contracts.Approval, error)
	CancelPendingApprovalsForTurn(ctx context.Context, tenantID, turnID, reason string) ([]contracts.Approval, error)
}

// prunableActorSnapshots computes GC candidates shared by the Postgres and
// memory stores. protected holds snapshot IDs referenced by actors.last_snapshot_id;
// parent_snapshot_id references are added here. At most keepPerActor newest
// ready snapshots per actor are kept (by created_at DESC, id DESC). Snapshots
// older than staleBefore are eligible; a zero staleBefore means no time filter.
func prunableActorSnapshots(all []ActorSnapshot, protected map[string]bool, keepPerActor int, staleBefore time.Time) []ActorSnapshot {
	prot := map[string]bool{}
	for id, v := range protected {
		if v {
			prot[id] = true
		}
	}
	for _, s := range all {
		if s.ParentSnapshotID != "" {
			prot[s.ParentSnapshotID] = true
		}
	}
	if keepPerActor < 0 {
		keepPerActor = 0
	}
	readyByActor := map[string][]ActorSnapshot{}
	for _, s := range all {
		if s.Status == SnapshotStatusReady {
			readyByActor[s.ActorID] = append(readyByActor[s.ActorID], s)
		}
	}
	kept := map[string]bool{}
	for _, list := range readyByActor {
		sort.Slice(list, func(i, j int) bool {
			if !list[i].CreatedAt.Equal(list[j].CreatedAt) {
				return list[i].CreatedAt.After(list[j].CreatedAt)
			}
			return list[i].ID > list[j].ID
		})
		for i := 0; i < len(list) && i < keepPerActor; i++ {
			kept[list[i].ID] = true
		}
	}
	var out []ActorSnapshot
	for _, s := range all {
		if s.Status == SnapshotStatusDeleted || prot[s.ID] || kept[s.ID] {
			continue
		}
		switch s.Status {
		case SnapshotStatusReady, SnapshotStatusCreating, SnapshotStatusInvalidated:
		default:
			continue
		}
		if !staleBefore.IsZero() && !s.CreatedAt.Before(staleBefore) && !s.UpdatedAt.Before(staleBefore) {
			continue
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func key(tenantID, sessionID string) string { return tenantID + "/" + sessionID }
