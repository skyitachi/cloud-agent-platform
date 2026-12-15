package broker

import (
	"context"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/store"
)

func TestStoreBrokerCrossReplicaPolling(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	now := time.Now().UTC()
	if err := st.CreateSession(ctx, contracts.Session{
		ID: "sess_b", TenantID: "tenant_b", AgentID: "a1", OwnerID: "u1",
		Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	// Simulate two gateway replicas sharing PostgreSQL.
	replicaA := NewStore(st, 20*time.Millisecond)
	replicaB := NewStore(st, 20*time.Millisecond)

	ch, cancel, err := replicaB.Subscribe(ctx, "sess_b", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	// Replica A's manager persists an event to PostgreSQL and notifies its own
	// local hub (which replica B cannot see).
	ev, err := st.AppendSessionEvent(ctx, contracts.Event{
		TenantID: "tenant_b", SessionID: "sess_b", TurnID: "turn_1",
		Kind: contracts.EventAssistantText, Data: []byte(`{"text":"from-a"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = replicaA.Publish(ctx, "sess_b", ev)

	select {
	case got := <-ch:
		if got.Seq != ev.Seq || got.Kind != contracts.EventAssistantText {
			t.Fatalf("event = %+v, want seq %d", got, ev.Seq)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replica B did not receive cross-replica event")
	}

	// Local publish fast-path also works and is deduped by seq.
	ev2, err := st.AppendSessionEvent(ctx, contracts.Event{
		TenantID: "tenant_b", SessionID: "sess_b", TurnID: "turn_1",
		Kind: contracts.EventTurnCompleted, Data: []byte(`{"result":"ok"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = replicaB.Publish(ctx, "sess_b", ev2)
	select {
	case got := <-ch:
		if got.Seq != ev2.Seq || got.Kind != contracts.EventTurnCompleted {
			t.Fatalf("event2 = %+v, want seq %d", got, ev2.Seq)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("local event not delivered")
	}
	select {
	case extra := <-ch:
		t.Fatalf("duplicate/unexpected event: %+v", extra)
	case <-time.After(80 * time.Millisecond):
	}
}
