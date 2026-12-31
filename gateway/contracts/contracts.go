// Package contracts defines the platform's canonical, harness-agnostic data
// model: sessions, turns, messages, events, the runtime turn request, and the
// HarnessAdapter boundary. It deliberately contains no SDK-specific types.
package contracts

import (
	"context"
	"encoding/json"
	"time"
)

// Session status.
type SessionStatus string

const (
	SessionCreated    SessionStatus = "created"
	SessionActive     SessionStatus = "active"
	SessionIdle       SessionStatus = "idle"
	SessionHibernated SessionStatus = "hibernated"
	SessionArchived   SessionStatus = "archived"
)

// Session kinds.
const (
	SessionKindChat       = "chat"
	SessionKindStandalone = "standalone"
)

// ActorStatus is the lifecycle state of an execution actor.
type ActorStatus string

const (
	ActorSuspended  ActorStatus = "suspended"
	ActorResuming   ActorStatus = "resuming"
	ActorRunning    ActorStatus = "running"
	ActorSuspending ActorStatus = "suspending"
	ActorFailed     ActorStatus = "failed"
)

// Snapshot fidelity. P0 implements rootfs (workspace CAS + /agent-home
// checkpoint); volumes/memory are reserved for a gVisor/microVM runtime.
const (
	FidelityVolumes = "volumes"
	FidelityRootfs  = "rootfs"
	FidelityMemory  = "memory"
)

// Actor is a durable execution identity. A session may own one primary actor
// plus zero or more worker actors, and standalone (sessionless) actors have an
// empty SessionID. Each actor owns its worker assignment, lifecycle state
// machine, and /agent-home checkpoint. The /workspace body lives in the shared
// workspace store and is re-synchronized on every resume (rootfs fidelity).
type Actor struct {
	ID                   string          `json:"actor_id"`
	TenantID             string          `json:"tenant_id"`
	SessionID            string          `json:"session_id,omitempty"`
	AgentID              string          `json:"agent_id"`
	WorkspaceID          string          `json:"workspace_id,omitempty"`
	Name                 string          `json:"name,omitempty"`
	Role                 string          `json:"role,omitempty"`
	IsPrimary            bool            `json:"is_primary,omitempty"`
	ParentActorID        string          `json:"parent_actor_id,omitempty"`
	Status               ActorStatus     `json:"status"`
	Fidelity             string          `json:"fidelity"`
	RuntimeClass         string          `json:"runtime_class"`
	RuntimeConfig        SandboxConfig   `json:"runtime_config,omitempty"`
	LastSnapshotID       string          `json:"last_snapshot_id,omitempty"`
	LastSnapshotFidelity string          `json:"last_snapshot_fidelity,omitempty"`
	LastWorkspaceVersion int64           `json:"last_workspace_version,omitempty"`
	CheckpointSnapshotID string          `json:"checkpoint_snapshot_id,omitempty"`
	CheckpointVersion    int64           `json:"checkpoint_version,omitempty"`
	NativeID             string          `json:"native_id,omitempty"`
	NativeHarness        string          `json:"native_harness,omitempty"`
	Metadata             json.RawMessage `json:"metadata,omitempty"`
	WorkerID             string          `json:"worker_id,omitempty"`
	FencingToken         int64           `json:"fencing_token,omitempty"`
	IdleSince            *time.Time      `json:"idle_since,omitempty"`
	SuspendedAt          *time.Time      `json:"suspended_at,omitempty"`
	CreatedAt            time.Time       `json:"created_at"`
	UpdatedAt            time.Time       `json:"updated_at"`
}

// Turn status. A turn only ever moves forward.
type TurnStatus string

const (
	TurnQueued          TurnStatus = "queued"
	TurnRunning         TurnStatus = "running"
	TurnWaitingApproval TurnStatus = "waiting_approval"
	TurnDone            TurnStatus = "done"
	TurnFailed          TurnStatus = "failed"
	TurnCanceled        TurnStatus = "canceled"
)

// Message roles.
type Role string

const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
	RoleSystem    Role = "system"
)

// Canonical message part types.
type PartType string

const (
	PartText       PartType = "text"
	PartReasoning  PartType = "reasoning"
	PartToolCall   PartType = "tool_call"
	PartToolResult PartType = "tool_result"
	PartFile       PartType = "file"
)

// Session is the long-lived logical conversation. It survives Pods.
type Session struct {
	ID           string        `json:"session_id"`
	TenantID     string        `json:"tenant_id"`
	AgentID      string        `json:"agent_id"`
	OwnerID      string        `json:"owner_id"`
	Status       SessionStatus `json:"status"`
	Kind         string        `json:"kind,omitempty"` // "" or "chat" (normal), "standalone" (backing session for standalone actor runs)
	Title        string        `json:"title,omitempty"`
	WorkspaceRef string        `json:"workspace_ref,omitempty"`
	WorkspaceID  string        `json:"workspace_id,omitempty"`
	CreatedAt    time.Time     `json:"created_at"`
	UpdatedAt    time.Time     `json:"updated_at"`
}

// Turn is one user input plus the agent's execution against it.
type Turn struct {
	ID        string `json:"turn_id"`
	TenantID  string `json:"tenant_id"`
	SessionID string `json:"session_id"`
	// ActorID is the principal (user) that submitted the turn. Execution
	// actors are the durable agents in the actors table.
	ActorID          string     `json:"actor_id"`
	ExecutionActorID string     `json:"execution_actor_id,omitempty"`
	ParentTurnID     string     `json:"parent_turn_id,omitempty"`
	OrchestrationID  string     `json:"orchestration_id,omitempty"`
	Status           TurnStatus   `json:"status"`
	ClientMsgID      string       `json:"client_msg_id,omitempty"`
	ReplyTarget      *ReplyTarget `json:"reply_target,omitempty"`
	CreatedAt        time.Time    `json:"created_at"`
	FinishedAt       *time.Time   `json:"finished_at,omitempty"`
}

// Part is one piece of a canonical message.
type Part struct {
	Type        PartType        `json:"type"`
	Text        string          `json:"text,omitempty"`
	Summary     string          `json:"summary,omitempty"`
	CallID      string          `json:"call_id,omitempty"`
	Name        string          `json:"name,omitempty"`
	Args        json.RawMessage `json:"args,omitempty"`
	Status      string          `json:"status,omitempty"`
	Output      string          `json:"output,omitempty"`
	ArtifactURI string          `json:"artifact_uri,omitempty"`
	Mime        string          `json:"mime,omitempty"`
}

// Message is a canonical, harness-agnostic message.
type Message struct {
	ID               string    `json:"message_id"`
	TenantID         string    `json:"tenant_id,omitempty"`
	SessionID        string    `json:"session_id"`
	TurnID           string    `json:"turn_id,omitempty"`
	ExecutionActorID string    `json:"execution_actor_id,omitempty"`
	Role             Role      `json:"role"`
	Parts            []Part    `json:"parts"`
	CreatedAt        time.Time `json:"created_at"`
}

// Event is one canonical event in a session's stream.
type Event struct {
	Seq       int64           `json:"seq"`
	TenantID  string          `json:"tenant_id,omitempty"`
	SessionID string          `json:"session_id"`
	TurnID    string          `json:"turn_id,omitempty"`
	Kind      string          `json:"kind"`
	Data      json.RawMessage `json:"data,omitempty"`
	At        time.Time       `json:"at"`
}

// Event kinds emitted by the runtime.
const (
	EventTurnQueued      = "turn.queued"
	EventTurnStarted     = "turn.started"
	EventAssistantText   = "assistant.text.delta"
	EventAssistantReason = "assistant.reasoning.delta"
	EventToolStarted     = "tool.started"
	EventToolOutput      = "tool.output.delta"
	EventToolCompleted   = "tool.completed"
	EventTurnCompleted       = "turn.completed"
	EventTurnWaitingApproval = "turn.waiting_approval"
	EventTurnFailed          = "turn.failed"
	EventTurnCanceled        = "turn.canceled"

	// Human-in-the-loop approval lifecycle events.
	EventApprovalRequired = "approval.required"
	EventApprovalApproved = "approval.approved"
	EventApprovalRejected = "approval.rejected"
	EventApprovalCanceled = "approval.canceled"
	EventApprovalExpired  = "approval.expired"

	// Actor lifecycle events (emitted by the control plane, not the runtime).
	EventActorCreated          = "actor.created"
	EventActorResuming         = "actor.resuming"
	EventActorResumed          = "actor.resumed"
	EventActorSuspending       = "actor.suspending"
	EventActorSuspended        = "actor.suspended"
	EventActorFailed           = "actor.failed"
	EventActorCheckpointing    = "actor.checkpointing"
	EventActorCheckpointed     = "actor.checkpointed"
	EventActorCheckpointFailed = "actor.checkpoint_failed"
	EventActorRestoreFallback  = "actor.restore_fallback"
	EventActorGoldenBaked      = "actor.golden_baked"
	EventActorForked           = "actor.forked"
	EventActorDeleted          = "actor.deleted"

	// Multi-actor orchestration lifecycle events.
	EventOrchestrationStarted  = "orchestration.started"
	EventOrchestrationDone     = "orchestration.completed"
	EventOrchestrationCanceled = "orchestration.canceled"
)

// SkillSpec is the platform's standard skill package as seen by a runtime.
type SkillSpec struct {
	Name           string   `json:"name"`
	Description    string   `json:"description,omitempty"`
	InstructionsMD string   `json:"instructions_md,omitempty"`
	Files          []string `json:"files,omitempty"`
	Version        string   `json:"version,omitempty"`
}

// Policy is the platform-owned tool policy for a turn.
type Policy struct {
	AllowedTools     []string `json:"allowed_tools,omitempty"`
	ApprovalRequired []string `json:"approval_required,omitempty"`
}

// ResumeState carries the opaque native checkpoint for the same harness.
type ResumeState struct {
	HarnessType   string `json:"harness_type"`
	CheckpointRef string `json:"checkpoint_ref,omitempty"`
	NativeID      string `json:"native_id,omitempty"`
	HeadMessageID string `json:"head_message_id,omitempty"`
}

// LLMBinding tells the runtime where to send model calls and which
// short-lived token to present. The real provider key never enters the sandbox.
type LLMBinding struct {
	BaseURL string `json:"base_url"`
	Token   string `json:"token"`
	Model   string `json:"model,omitempty"`
}

// TurnRequest is the JSON body of POST /v1/turns on the pod runtime.
type TurnRequest struct {
	SessionID    string       `json:"session_id"`
	TurnID       string       `json:"turn_id"`
	HarnessType  string       `json:"harness_type,omitempty"`
	Input        Message      `json:"input"`
	History      []Message    `json:"history,omitempty"`
	Skills       []SkillSpec  `json:"skills,omitempty"`
	Policy       Policy       `json:"policy"`
	Workspace    string       `json:"workspace"`
	AgentHome    string       `json:"agent_home"`
	SystemPrompt string       `json:"system_prompt,omitempty"`
	Resume       *ResumeState    `json:"resume,omitempty"`
	LLM          *LLMBinding     `json:"llm,omitempty"`
	Effects       *EffectsBinding `json:"effects,omitempty"`
	ApprovedCalls []ApprovedCall  `json:"approved_calls,omitempty"`
	Model        string          `json:"model,omitempty"`
	MaxTurns     int             `json:"max_turns,omitempty"`
}

// Usage is the token accounting for a turn.
type Usage struct {
	InputTokens      int64 `json:"input_tokens"`
	OutputTokens     int64 `json:"output_tokens"`
	CacheReadTokens  int64 `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int64 `json:"cache_write_tokens,omitempty"`
}

// TurnResult is the final outcome of a turn.
type TurnResult struct {
	ExitCode int    `json:"exit_code"`
	Usage    Usage  `json:"usage"`
	Error    string `json:"error,omitempty"`
}

// HarnessAdapter is the only boundary the platform uses to run a turn.
// Implementations wrap one SDK (Claude Agent SDK, OpenAI Agents SDK, ...).
type HarnessAdapter interface {
	Name() string
	RunTurn(ctx context.Context, req TurnRequest, emit func(Event)) (TurnResult, error)
}

// ---- API request/response shapes (control plane) ----

type CreateSessionRequest struct {
	AgentID      string `json:"agent_id"`
	Title        string `json:"title,omitempty"`
	WorkspaceID  string `json:"workspace_id,omitempty"`
	RuntimeClass string `json:"runtime_class,omitempty"`
	Fidelity     string `json:"fidelity,omitempty"`
}

type CreateSessionResponse struct {
	SessionID    string        `json:"session_id"`
	Status       SessionStatus `json:"status"`
	WorkspaceID  string        `json:"workspace_id,omitempty"`
	ActorID      string        `json:"actor_id,omitempty"`
	RuntimeClass string        `json:"runtime_class,omitempty"`
	Fidelity     string        `json:"fidelity,omitempty"`
}

type SubmitTurnRequest struct {
	ClientMsgID string  `json:"client_msg_id"`
	Message     Message `json:"message"`
	ActorID     string  `json:"actor_id,omitempty"` // optional target execution actor ID; empty = session's primary actor
}

type SubmitTurnResponse struct {
	TurnID  string     `json:"turn_id"`
	Status  TurnStatus `json:"status"`
	ActorID string     `json:"actor_id,omitempty"` // resolved execution actor ID
}
