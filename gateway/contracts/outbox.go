package contracts

import (
	"encoding/json"
	"time"
)

// OutboxStatus tracks the delivery state machine for any external side effect.
// Before invoking a remote API, a claimed delivery transitions to "unknown"
// (never "failed") with a retry lease so a crash mid-request recovers according
// to UnknownPolicy rather than silently dropping or duplicating without a key.
type OutboxStatus string

const (
	OutboxPending    OutboxStatus = "pending"
	OutboxUnknown    OutboxStatus = "unknown"
	OutboxSent       OutboxStatus = "sent"
	OutboxNeedsHuman OutboxStatus = "needs_human"
	OutboxFailed     OutboxStatus = "failed"
)

// UnknownPolicy governs recovery when a side effect's outcome is unknown after
// a timeout or crash (the three exits of outbox recovery):
//   - retry_same_key: remote deduplicates by idempotency key; retry with the same key.
//   - reconcile_then_retry: remote has no idempotency key, so query remote state first.
//   - ask_human: remote supports neither; halt in needs_human for manual resolution.
type UnknownPolicy string

const (
	UnknownRetrySameKey       UnknownPolicy = "retry_same_key"
	UnknownReconcileThenRetry UnknownPolicy = "reconcile_then_retry"
	UnknownAskHuman           UnknownPolicy = "ask_human"
)

// ReplyTarget records where a turn's terminal result should be delivered when
// the turn finishes asynchronously (e.g., replying to a Feishu message even
// after a gateway restart or leader failover).
type ReplyTarget struct {
	Channel   string `json:"channel"`
	Operation string `json:"operation"`
	ChatID    string `json:"chat_id,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	ThreadID  string `json:"thread_id,omitempty"`
}

// EffectsBinding gives the sandbox runtime a short-lived per-turn token to
// invoke control-plane side-effect tools (via MCP or HTTP) without ever
// holding external credentials inside the container.
type EffectsBinding struct {
	BaseURL      string `json:"base_url"`
	MCPURL       string `json:"mcp_url"`
	ApprovalsURL string `json:"approvals_url,omitempty"`
	Token        string `json:"token"`
}

// OutboxDelivery is one durable, idempotent external side effect (channel
// message, webhook call, MCP write tool, or approved proposal execution).
type OutboxDelivery struct {
	ID             string          `json:"delivery_id"`
	TenantID       string          `json:"tenant_id"`
	SessionID      string          `json:"session_id,omitempty"`
	TurnID         string          `json:"turn_id,omitempty"`
	Channel        string          `json:"channel"`
	IdempotencyKey string          `json:"idempotency_key"`
	Operation      string          `json:"operation"`
	UnknownPolicy  UnknownPolicy   `json:"unknown_policy,omitempty"`
	Payload        json.RawMessage `json:"payload"`
	Result         json.RawMessage `json:"result,omitempty"`
	Status         OutboxStatus    `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	LastError      string          `json:"last_error,omitempty"`
	NextAttemptAt  time.Time       `json:"next_attempt_at"`
	SentAt         *time.Time      `json:"sent_at,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}
