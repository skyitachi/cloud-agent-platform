package contracts

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"time"
)

// ApprovalStatus tracks the durable lifecycle of a human-in-the-loop approval
// request. A pending approval suspends the turn (releasing compute/sandbox)
// until approved, rejected, canceled, or expired.
type ApprovalStatus string

const (
	ApprovalPending  ApprovalStatus = "pending"
	ApprovalApproved ApprovalStatus = "approved"
	ApprovalRejected ApprovalStatus = "rejected"
	ApprovalExpired  ApprovalStatus = "expired"
	ApprovalCanceled ApprovalStatus = "canceled"
)

// ApprovalKind distinguishes control-plane side-effect tools (executed directly
// by the control plane via Outbox on approval) from sandbox-local tools (granted
// a single-use execution token on the resumed turn).
type ApprovalKind string

const (
	ApprovalKindTool   ApprovalKind = "tool"
	ApprovalKindEffect ApprovalKind = "effect"
)

// Approval is a durable human-in-the-loop decision gate created when an agent
// attempts an action matched by Agent.Policy.ApprovalRequired.
type Approval struct {
	ID               string          `json:"approval_id"`
	TenantID         string          `json:"tenant_id"`
	SessionID        string          `json:"session_id"`
	TurnID           string          `json:"turn_id"`
	ExecutionActorID string          `json:"execution_actor_id,omitempty"`
	ToolUseID        string          `json:"tool_use_id,omitempty"`
	ToolName         string          `json:"tool_name"`
	ToolInput        json.RawMessage `json:"tool_input"`
	Rule             string          `json:"rule,omitempty"`
	Kind             ApprovalKind    `json:"kind"`
	Reason           string          `json:"reason,omitempty"`
	Status           ApprovalStatus  `json:"status"`
	DecidedBy        string          `json:"decided_by,omitempty"`
	DecisionNote     string          `json:"decision_note,omitempty"`
	OutboxDeliveryID string          `json:"outbox_delivery_id,omitempty"`
	ResumeTurnID     string          `json:"resume_turn_id,omitempty"`
	ExpiresAt        *time.Time      `json:"expires_at,omitempty"`
	DecidedAt        *time.Time      `json:"decided_at,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
	UpdatedAt        time.Time       `json:"updated_at"`
}

// ApprovedCall is a single-use execution grant attached by the control plane to
// a resumed TurnRequest for an approved sandbox-local tool (Kind == "tool").
type ApprovedCall struct {
	ApprovalID string          `json:"approval_id"`
	ToolName   string          `json:"tool_name"`
	ToolInput  json.RawMessage `json:"tool_input,omitempty"`
	InputHash  string          `json:"input_hash"`
	Rule       string          `json:"rule,omitempty"`
}

// ApprovalFilter narrows ListApprovals queries within a tenant.
type ApprovalFilter struct {
	SessionID string
	TurnID    string
	Status    ApprovalStatus
	Limit     int
}

// HashToolInput produces a deterministic SHA-256 hex digest over canonicalized
// JSON (object keys sorted recursively, no extraneous whitespace) so Go control
// plane and Node harness agree on exact tool-input matching.
func HashToolInput(raw json.RawMessage) string {
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	}
	canon, err := canonicalJSON(v)
	if err != nil {
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:])
}

func canonicalJSON(v any) ([]byte, error) {
	switch x := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := []byte{'{'}
		for i, k := range keys {
			if i > 0 {
				out = append(out, ',')
			}
			kb, err := json.Marshal(k)
			if err != nil {
				return nil, err
			}
			vb, err := canonicalJSON(x[k])
			if err != nil {
				return nil, err
			}
			out = append(out, kb...)
			out = append(out, ':')
			out = append(out, vb...)
		}
		out = append(out, '}')
		return out, nil
	case []any:
		out := []byte{'['}
		for i, elem := range x {
			if i > 0 {
				out = append(out, ',')
			}
			eb, err := canonicalJSON(elem)
			if err != nil {
				return nil, err
			}
			out = append(out, eb...)
		}
		out = append(out, ']')
		return out, nil
	default:
		return json.Marshal(v)
	}
}
