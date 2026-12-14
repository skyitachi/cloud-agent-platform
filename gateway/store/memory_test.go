package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"gateway/contracts"
)

func seedSessionTurn(t *testing.T, s Store) (contracts.Session, contracts.Turn) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()

	session := contracts.Session{
		ID: "sess_1", TenantID: "tenant_1", AgentID: "agent_1", OwnerID: "user_1",
		Status: contracts.SessionActive, Title: "test", CreatedAt: now, UpdatedAt: now,
	}
	if err := s.CreateSession(ctx, session); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	turn := contracts.Turn{
		ID: "turn_1", TenantID: "tenant_1", SessionID: "sess_1",
		ActorID: "user_1", Status: contracts.TurnRunning, ClientMsgID: "c1", CreatedAt: now,
	}
	if err := s.CreateTurn(ctx, turn); err != nil {
		t.Fatalf("CreateTurn: %v", err)
	}
	return session, turn
}

func TestMemoryCommitTurn(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	seedSessionTurn(t, m)

	userMsg := contracts.Message{
		ID: "msg_user", TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1",
		Role:  contracts.RoleUser,
		Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello"}},
	}
	assistantMsg := contracts.Message{
		ID: "msg_assistant", TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1",
		Role:  contracts.RoleAssistant,
		Parts: []contracts.Part{{Type: contracts.PartText, Text: "hi"}},
	}

	err := m.CommitTurn(ctx, TurnCommit{
		TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1",
		Status:   contracts.TurnDone,
		Messages: []contracts.Message{userMsg, assistantMsg},
		Events: []contracts.Event{
			{Seq: 1, TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1", Kind: contracts.EventTurnStarted},
			{Seq: 2, TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1", Kind: contracts.EventTurnCompleted},
		},
		WorkspaceSnapshot:  &Snapshot{TenantID: "tenant_1", SessionID: "sess_1", Kind: "workspace", S3URI: "s3://b/w/1.tar.zst"},
		CheckpointSnapshot: &Snapshot{TenantID: "tenant_1", SessionID: "sess_1", Kind: "checkpoint", HarnessType: "claude-agent-sdk", S3URI: "s3://b/c/1.tar.zst"},
	})
	if err != nil {
		t.Fatalf("CommitTurn: %v", err)
	}

	v, err := m.GetSessionVersion(ctx, "tenant_1", "sess_1")
	if err != nil {
		t.Fatalf("GetSessionVersion: %v", err)
	}
	if v.WorkspaceVersion != 1 || v.CheckpointVersion != 1 {
		t.Fatalf("versions = %d/%d, want 1/1", v.WorkspaceVersion, v.CheckpointVersion)
	}
	if v.HeadMessageID != "msg_assistant" {
		t.Fatalf("head = %q, want msg_assistant", v.HeadMessageID)
	}

	msgs, err := m.ListMessages(ctx, "tenant_1", "sess_1", 10)
	if err != nil || len(msgs) != 2 {
		t.Fatalf("ListMessages = %d, %v; want 2", len(msgs), err)
	}
	events, err := m.ListEvents(ctx, "tenant_1", "sess_1", 0, 10)
	if err != nil || len(events) != 2 {
		t.Fatalf("ListEvents = %d, %v; want 2", len(events), err)
	}
	turn, err := m.GetTurn(ctx, "tenant_1", "turn_1")
	if err != nil || turn.Status != contracts.TurnDone {
		t.Fatalf("turn status = %q, %v; want done", turn.Status, err)
	}
}

func TestMemoryCommitConflict(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	seedSessionTurn(t, m)

	commit := TurnCommit{
		TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1",
		Status:             contracts.TurnDone,
		WorkspaceSnapshot:  &Snapshot{TenantID: "tenant_1", SessionID: "sess_1", Kind: "workspace", S3URI: "s3://b/w/1.tar.zst"},
		CheckpointSnapshot: &Snapshot{TenantID: "tenant_1", SessionID: "sess_1", Kind: "checkpoint", S3URI: "s3://b/c/1.tar.zst"},
	}
	if err := m.CommitTurn(ctx, commit); err != nil {
		t.Fatalf("first CommitTurn: %v", err)
	}

	// Same expected versions are now stale.
	if err := m.CommitTurn(ctx, commit); !errors.Is(err, ErrConflict) {
		t.Fatalf("second CommitTurn = %v, want ErrConflict", err)
	}
}

func TestMemoryLease(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()
	lease := Lease{
		SessionID: "sess_1", TenantID: "tenant_1", ClaimName: "sess-sess_1",
		PodFQDN: "sandbox-1.default.svc", LeaseID: "lease_1", ExpiresAt: now.Add(-time.Minute),
	}
	if err := m.UpsertLease(ctx, lease); err != nil {
		t.Fatalf("UpsertLease: %v", err)
	}
	got, err := m.GetLease(ctx, "sess_1")
	if err != nil || got.ClaimName != lease.ClaimName {
		t.Fatalf("GetLease = %+v, %v", got, err)
	}
	expired, err := m.ListExpiredLeases(ctx, now)
	if err != nil || len(expired) != 1 {
		t.Fatalf("ListExpiredLeases = %d, %v; want 1", len(expired), err)
	}
	if err := m.DeleteLease(ctx, "sess_1"); err != nil {
		t.Fatalf("DeleteLease: %v", err)
	}
	if _, err := m.GetLease(ctx, "sess_1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetLease after delete = %v, want ErrNotFound", err)
	}
}

func TestMemoryNativeResumeState(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	seedSessionTurn(t, m)
	commit := TurnCommit{
		TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1",
		Status:        contracts.TurnDone,
		NativeID:      "native-123",
		NativeHarness: "claude-agent-sdk",
	}
	if err := m.CommitTurn(ctx, commit); err != nil {
		t.Fatalf("CommitTurn: %v", err)
	}
	v, err := m.GetSessionVersion(ctx, "tenant_1", "sess_1")
	if err != nil {
		t.Fatal(err)
	}
	if v.NativeID != "native-123" || v.NativeHarness != "claude-agent-sdk" {
		t.Fatalf("native state = %+v", v)
	}
}
