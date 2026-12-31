package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"gateway/contracts"
)

func TestOutboxLifecycleAndIdempotency(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()

	now := time.Now().UTC()
	payload := json.RawMessage(`{"message_id":"om_1","text":"hello"}`)
	d1, err := m.EnqueueOutbox(ctx, contracts.OutboxDelivery{
		TenantID:       "t1",
		SessionID:      "s1",
		TurnID:         "turn_1",
		Channel:        "feishu",
		IdempotencyKey: "turn:turn_1:reply",
		Operation:      "feishu.reply",
		Payload:        payload,
		MaxAttempts:    3,
		NextAttemptAt:  now,
	})
	if err != nil {
		t.Fatalf("EnqueueOutbox: %v", err)
	}
	if d1.Status != contracts.OutboxPending || d1.Attempts != 0 {
		t.Fatalf("initial delivery = %+v", d1)
	}

	// Idempotent duplicate enqueue returns the existing row.
	d2, err := m.EnqueueOutbox(ctx, contracts.OutboxDelivery{
		TenantID:       "t1",
		SessionID:      "s1",
		TurnID:         "turn_1",
		Channel:        "feishu",
		IdempotencyKey: "turn:turn_1:reply",
		Operation:      "feishu.reply",
		Payload:        json.RawMessage(`{"message_id":"om_1","text":"different"}`),
	})
	if err != nil {
		t.Fatalf("duplicate EnqueueOutbox: %v", err)
	}
	if d2.ID != d1.ID {
		t.Fatalf("duplicate enqueue created new id %s != %s", d2.ID, d1.ID)
	}

	// Claim transitions pending -> unknown with a lease before network I/O.
	claimed, err := m.ClaimDueOutbox(ctx, "feishu", now, 30*time.Second, 10)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimDueOutbox = %d, %v", len(claimed), err)
	}
	if claimed[0].Status != contracts.OutboxUnknown || claimed[0].Attempts != 1 {
		t.Fatalf("claimed = %+v, want unknown/attempts=1", claimed[0])
	}

	// Cannot re-claim while lease is active.
	again, err := m.ClaimDueOutbox(ctx, "feishu", now.Add(10*time.Second), 30*time.Second, 10)
	if err != nil || len(again) != 0 {
		t.Fatalf("ClaimDueOutbox during lease = %d, %v; want 0", len(again), err)
	}

	// Simulated crash mid-send: lease expires -> row is re-claimed with same ID/key.
	reclaimed, err := m.ClaimDueOutbox(ctx, "feishu", now.Add(31*time.Second), 30*time.Second, 10)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].Attempts != 2 {
		t.Fatalf("reclaim after lease expiry = %+v, %v", reclaimed, err)
	}

	// Mark sent with cached result.
	sentAt := now.Add(32 * time.Second)
	if err := m.MarkOutboxSent(ctx, d1.ID, json.RawMessage(`{"ok":true}`), sentAt); err != nil {
		t.Fatalf("MarkOutboxSent: %v", err)
	}
	list, err := m.ListOutboxByTurn(ctx, "t1", "turn_1")
	if err != nil || len(list) != 1 || list[0].Status != contracts.OutboxSent || list[0].SentAt == nil || string(list[0].Result) != `{"ok":true}` {
		t.Fatalf("ListOutboxByTurn = %+v, %v", list, err)
	}
}

func TestCommitTurnEnqueuesOutboxAtomically(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()

	if err := m.CreateSession(ctx, contracts.Session{
		ID: "s1", TenantID: "t1", AgentID: "a1", OwnerID: "u1", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateTurn(ctx, contracts.Turn{
		ID: "turn_1", TenantID: "t1", SessionID: "s1", ActorID: "u1", Status: contracts.TurnRunning, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CommitTurn(ctx, TurnCommit{
		TenantID:  "t1",
		SessionID: "s1",
		TurnID:    "turn_1",
		Status:    contracts.TurnDone,
		Outbox: []contracts.OutboxDelivery{{
			Channel:        "feishu",
			IdempotencyKey: "turn:turn_1:reply",
			Operation:      "feishu.reply",
			Payload:        json.RawMessage(`{"message_id":"om_9","text":"done"}`),
		}},
	}); err != nil {
		t.Fatalf("CommitTurn: %v", err)
	}

	list, err := m.ListOutboxByTurn(ctx, "t1", "turn_1")
	if err != nil || len(list) != 1 || list[0].Status != contracts.OutboxPending {
		t.Fatalf("ListOutboxByTurn = %+v, %v", list, err)
	}
}
