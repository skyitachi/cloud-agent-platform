package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"gateway/contracts"
)

func TestMemoryApprovalLifecycleAndHashParity(t *testing.T) {
	ctx := context.Background()
	st := NewMemory()

	// Canonical JSON hash must be key-order independent.
	h1 := contracts.HashToolInput(json.RawMessage(`{"b":2,"a":1,"nested":{"y":true,"x":"hi"}}`))
	h2 := contracts.HashToolInput(json.RawMessage(`{ "a": 1, "nested": { "x": "hi", "y": true }, "b": 2 }`))
	if h1 != h2 {
		t.Fatalf("HashToolInput mismatch: %s vs %s", h1, h2)
	}

	// Idempotent creation on (turn_id, tool_use_id).
	a1, err := st.CreateApproval(ctx, contracts.Approval{
		TenantID:  "t1",
		SessionID: "sess_1",
		TurnID:    "turn_1",
		ToolUseID: "toolu_1",
		ToolName:  "Bash",
		ToolInput: json.RawMessage(`{"command":"git push origin main"}`),
		Rule:      "Bash(git push)",
		Kind:      contracts.ApprovalKindTool,
	})
	if err != nil {
		t.Fatal(err)
	}
	a1Dup, err := st.CreateApproval(ctx, contracts.Approval{
		TenantID:  "t1",
		SessionID: "sess_1",
		TurnID:    "turn_1",
		ToolUseID: "toolu_1",
		ToolName:  "Bash",
		ToolInput: json.RawMessage(`{"command":"git push origin main"}`),
		Rule:      "Bash(git push)",
		Kind:      contracts.ApprovalKindTool,
	})
	if err != nil {
		t.Fatal(err)
	}
	if a1Dup.ID != a1.ID {
		t.Fatalf("duplicate create returned new ID %s, want %s", a1Dup.ID, a1.ID)
	}

	// Decide pending -> approved succeeds once; second decision returns ErrConflict.
	decided, err := st.DecideApproval(ctx, "t1", a1.ID, contracts.ApprovalApproved, "u1", "looks good", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if decided.Status != contracts.ApprovalApproved || decided.DecidedBy != "u1" {
		t.Fatalf("unexpected decided approval: %+v", decided)
	}
	if _, err := st.DecideApproval(ctx, "t1", a1.ID, contracts.ApprovalRejected, "u2", "too late", time.Now().UTC()); !errors.Is(err, ErrConflict) {
		t.Fatalf("second decision err = %v, want ErrConflict", err)
	}

	// Expired approval transitions to expired and returns ErrConflict.
	past := time.Now().UTC().Add(-time.Minute)
	exp, err := st.CreateApproval(ctx, contracts.Approval{
		TenantID:  "t1",
		SessionID: "sess_1",
		TurnID:    "turn_2",
		ToolUseID: "toolu_exp",
		ToolName:  "webhook_post",
		Kind:      contracts.ApprovalKindEffect,
		ExpiresAt: &past,
	})
	if err != nil {
		t.Fatal(err)
	}
	gotExp, err := st.DecideApproval(ctx, "t1", exp.ID, contracts.ApprovalApproved, "u1", "", time.Now().UTC())
	if !errors.Is(err, ErrConflict) || gotExp.Status != contracts.ApprovalExpired {
		t.Fatalf("expired decide got (%s, %v), want (expired, ErrConflict)", gotExp.Status, err)
	}

	// CancelPendingApprovalsForTurn cancels pending rows only.
	p2, err := st.CreateApproval(ctx, contracts.Approval{
		TenantID:  "t1",
		SessionID: "sess_1",
		TurnID:    "turn_3",
		ToolUseID: "toolu_3",
		ToolName:  "Bash",
		Kind:      contracts.ApprovalKindTool,
	})
	if err != nil {
		t.Fatal(err)
	}
	canceled, err := st.CancelPendingApprovalsForTurn(ctx, "t1", "turn_3", "interrupted")
	if err != nil {
		t.Fatal(err)
	}
	if len(canceled) != 1 || canceled[0].ID != p2.ID || canceled[0].Status != contracts.ApprovalCanceled {
		t.Fatalf("unexpected canceled list: %+v", canceled)
	}
}
