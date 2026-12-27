package contracts

import (
	"encoding/json"
	"time"
)

// OrchestrationStatus is the lifecycle state of a multi-actor orchestration.
type OrchestrationStatus string

const (
	OrchestrationRunning       OrchestrationStatus = "running"
	OrchestrationCompleted     OrchestrationStatus = "completed"
	OrchestrationPartialFailed OrchestrationStatus = "partial_failed"
	OrchestrationFailed        OrchestrationStatus = "failed"
	OrchestrationCanceled      OrchestrationStatus = "canceled"
)

// ActorOrchestration tracks a fan-out / multi-actor run coordinating one or
// more actor tasks.
type ActorOrchestration struct {
	ID            string              `json:"orchestration_id"`
	TenantID      string              `json:"tenant_id"`
	SessionID     string              `json:"session_id,omitempty"`
	ParentActorID string              `json:"parent_actor_id,omitempty"`
	CreatedBy     string              `json:"created_by"`
	Status        OrchestrationStatus `json:"status"`
	Title         string              `json:"title,omitempty"`
	Metadata      json.RawMessage     `json:"metadata,omitempty"`
	Tasks         []OrchestrationTask `json:"tasks,omitempty"`
	CreatedAt     time.Time           `json:"created_at"`
	UpdatedAt     time.Time           `json:"updated_at"`
	FinishedAt    *time.Time          `json:"finished_at,omitempty"`
}

// OrchestrationTask is one execution unit inside an ActorOrchestration.
type OrchestrationTask struct {
	ID              string     `json:"task_id"`
	OrchestrationID string     `json:"orchestration_id"`
	TenantID        string     `json:"tenant_id"`
	Name            string     `json:"name,omitempty"`
	Role            string     `json:"role,omitempty"`
	ActorID         string     `json:"actor_id"`
	SessionID       string     `json:"session_id"`
	WorkspaceID     string     `json:"workspace_id,omitempty"`
	TurnID          string     `json:"turn_id"`
	Status          TurnStatus `json:"status"`
	Output          string     `json:"output,omitempty"`
	Error           string     `json:"error,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
}

// CreateActorRequest creates either a session-attached actor or a standalone
// (sessionless) actor when SessionID is empty.
type CreateActorRequest struct {
	SessionID         string          `json:"session_id,omitempty"`
	AgentID           string          `json:"agent_id"`
	Name              string          `json:"name,omitempty"`
	Role              string          `json:"role,omitempty"`
	WorkspaceID       string          `json:"workspace_id,omitempty"`
	ForkWorkspace     bool            `json:"fork_workspace,omitempty"`
	SourceWorkspaceID string          `json:"source_workspace_id,omitempty"`
	ParentActorID     string          `json:"parent_actor_id,omitempty"`
	RuntimeClass      string          `json:"runtime_class,omitempty"`
	Fidelity          string          `json:"fidelity,omitempty"`
	SandboxConfig     *SandboxConfig  `json:"sandbox_config,omitempty"`
	Metadata          json.RawMessage `json:"metadata,omitempty"`
}

// ForkActorRequest creates a new actor derived from an existing actor.
type ForkActorRequest struct {
	// SessionID is optional; if empty, keeps the source actor's session unless
	// Standalone is true.
	SessionID     string          `json:"session_id,omitempty"`
	Standalone    bool            `json:"standalone,omitempty"`
	Name          string          `json:"name,omitempty"`
	Role          string          `json:"role,omitempty"`
	WorkspaceID   string          `json:"workspace_id,omitempty"`
	ForkWorkspace *bool           `json:"fork_workspace,omitempty"` // nil defaults to true when source has a workspace
	RuntimeClass  string          `json:"runtime_class,omitempty"`
	Fidelity      string          `json:"fidelity,omitempty"`
	Metadata      json.RawMessage `json:"metadata,omitempty"`
}

// OrchestrationTaskSpec describes one task to fan out inside a
// CreateOrchestrationRequest.
type OrchestrationTaskSpec struct {
	Name          string  `json:"name,omitempty"`
	Role          string  `json:"role,omitempty"`
	ActorID       string  `json:"actor_id,omitempty"` // reuse existing actor
	AgentID       string  `json:"agent_id,omitempty"`
	SourceActorID string  `json:"source_actor_id,omitempty"` // fork from existing actor
	WorkspaceID   string  `json:"workspace_id,omitempty"`
	ForkWorkspace bool    `json:"fork_workspace,omitempty"`
	RuntimeClass  string  `json:"runtime_class,omitempty"`
	Fidelity      string  `json:"fidelity,omitempty"`
	Message       Message `json:"message,omitempty"`
	Prompt        string  `json:"prompt,omitempty"` // convenience shorthand converted to a single text Part when Message.Parts is empty
	ClientMsgID   string  `json:"client_msg_id,omitempty"`
}

// CreateOrchestrationRequest launches a fan-out multi-actor orchestration.
type CreateOrchestrationRequest struct {
	SessionID      string                  `json:"session_id,omitempty"`
	ParentActorID  string                  `json:"parent_actor_id,omitempty"`
	Title          string                  `json:"title,omitempty"`
	Metadata       json.RawMessage         `json:"metadata,omitempty"`
	Tasks          []OrchestrationTaskSpec `json:"tasks"`
	Wait           bool                    `json:"wait,omitempty"`
	TimeoutSeconds int                     `json:"timeout_seconds,omitempty"`
}

// Auto-turn modes returned by POST /v1/sessions/{id}/auto-turns.
const (
	AutoTurnModeSingle        = "single"
	AutoTurnModeOrchestration = "orchestration"
)

// AutoTurnRequest lets the control plane decide whether to run one normal
// turn or fan out to multiple actors based on the message content.
type AutoTurnRequest struct {
	ClientMsgID string  `json:"client_msg_id"`
	Message     Message `json:"message"`
}

// AutoTurnResponse is returned by the auto-turn endpoint. Single-turn
// responses carry the usual turn fields; orchestration responses carry the
// created orchestration and its tasks.
type AutoTurnResponse struct {
	Mode          string              `json:"mode"`
	Reason        string              `json:"reason,omitempty"`
	TurnID        string              `json:"turn_id,omitempty"`
	ActorID       string              `json:"actor_id,omitempty"`
	Status        TurnStatus          `json:"status,omitempty"`
	Seq           int64               `json:"seq,omitempty"`
	Orchestration *ActorOrchestration `json:"orchestration,omitempty"`
}
