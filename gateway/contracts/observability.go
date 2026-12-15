package contracts

import "time"

// UsageRecord is one turn's token accounting entry.
type UsageRecord struct {
	ID               string    `json:"id"`
	TenantID         string    `json:"tenant_id"`
	SessionID        string    `json:"session_id"`
	TurnID           string    `json:"turn_id"`
	AgentID          string    `json:"agent_id,omitempty"`
	Model            string    `json:"model,omitempty"`
	InputTokens      int64     `json:"input_tokens"`
	OutputTokens     int64     `json:"output_tokens"`
	CacheReadTokens  int64     `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int64     `json:"cache_write_tokens,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// UsageTotals aggregates usage records.
type UsageTotals struct {
	Records          int64 `json:"records"`
	InputTokens      int64 `json:"input_tokens"`
	OutputTokens     int64 `json:"output_tokens"`
	CacheReadTokens  int64 `json:"cache_read_tokens"`
	CacheWriteTokens int64 `json:"cache_write_tokens"`
}

// AuditEntry records a control-plane mutation.
type AuditEntry struct {
	ID        string    `json:"id"`
	TenantID  string    `json:"tenant_id"`
	ActorID   string    `json:"actor_id"`
	Action    string    `json:"action"`
	Target    string    `json:"target,omitempty"`
	Detail    string    `json:"detail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// ForkSessionInput describes the history copy for POST /v1/sessions/{id}/fork.
type ForkSessionInput struct {
	TenantID        string
	SourceSessionID string
	NewSessionID    string
	NewTitle        string
	OwnerID         string
	WorkspaceID     string
}
