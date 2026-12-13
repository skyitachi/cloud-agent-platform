package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"gateway/contracts"
)

// TestPostgresCommitTurn is an integration test. It is skipped unless
// DATABASE_URL points at a database with 0001_init.sql applied.
func TestPostgresCommitTurn(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()

	p, err := NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatalf("NewPostgres: %v", err)
	}
	defer p.Close()

	seed, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("seed pool: %v", err)
	}
	defer seed.Close()

	tenantID := "t_" + NewID()[:8]
	userID := "u_" + NewID()[:8]
	agentID := "a_" + NewID()[:8]
	sessionID := "s_" + NewID()[:8]
	turnID := "turn_" + NewID()[:8]

	if _, err := seed.Exec(ctx, `INSERT INTO tenants (id, name) VALUES ($1, $2)`, tenantID, "test tenant"); err != nil {
		t.Fatalf("seed tenant: %v", err)
	}
	if _, err := seed.Exec(ctx, `INSERT INTO users (id, tenant_id, email) VALUES ($1, $2, $3)`, userID, tenantID, "test@example.com"); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	if _, err := seed.Exec(ctx, `INSERT INTO agents (id, tenant_id, name, harness_type) VALUES ($1, $2, $3, $4)`, agentID, tenantID, "test agent", "claude-agent-sdk"); err != nil {
		t.Fatalf("seed agent: %v", err)
	}
	t.Cleanup(func() {
		_, _ = seed.Exec(context.Background(), `DELETE FROM tenants WHERE id=$1`, tenantID)
	})

	now := time.Now().UTC()
	if err := p.CreateSession(ctx, contracts.Session{
		ID: sessionID, TenantID: tenantID, AgentID: agentID, OwnerID: userID,
		Status: contracts.SessionActive, Title: "integration", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := p.CreateTurn(ctx, contracts.Turn{
		ID: turnID, TenantID: tenantID, SessionID: sessionID, ActorID: userID,
		Status: contracts.TurnRunning, ClientMsgID: "c1", CreatedAt: now,
	}); err != nil {
		t.Fatalf("CreateTurn: %v", err)
	}

	userMsg := contracts.Message{
		ID: "m_" + NewID()[:8], TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Role: contracts.RoleUser, Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello"}},
	}
	assistantMsg := contracts.Message{
		ID: "m_" + NewID()[:8], TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Role: contracts.RoleAssistant, Parts: []contracts.Part{{Type: contracts.PartText, Text: "hi"}},
	}

	if err := p.CommitTurn(ctx, TurnCommit{
		TenantID: tenantID, SessionID: sessionID, TurnID: turnID, Status: contracts.TurnDone,
		Messages: []contracts.Message{userMsg, assistantMsg},
		Events: []contracts.Event{
			{Seq: 1, TenantID: tenantID, SessionID: sessionID, TurnID: turnID, Kind: contracts.EventTurnStarted},
			{Seq: 2, TenantID: tenantID, SessionID: sessionID, TurnID: turnID, Kind: contracts.EventTurnCompleted},
		},
		WorkspaceSnapshot: &Snapshot{
			TenantID: tenantID, SessionID: sessionID, Kind: "workspace",
			S3URI: "s3://test/workspace/1.tar.zst", LeaseID: "lease_1",
		},
		CheckpointSnapshot: &Snapshot{
			TenantID: tenantID, SessionID: sessionID, Kind: "checkpoint",
			HarnessType: "claude-agent-sdk", S3URI: "s3://test/checkpoint/1.tar.zst", LeaseID: "lease_1",
		},
	}); err != nil {
		t.Fatalf("CommitTurn: %v", err)
	}

	v, err := p.GetSessionVersion(ctx, tenantID, sessionID)
	if err != nil {
		t.Fatalf("GetSessionVersion: %v", err)
	}
	if v.WorkspaceVersion != 1 || v.CheckpointVersion != 1 {
		t.Fatalf("versions = %d/%d, want 1/1", v.WorkspaceVersion, v.CheckpointVersion)
	}
	if v.HeadMessageID != assistantMsg.ID {
		t.Fatalf("head = %q, want %q", v.HeadMessageID, assistantMsg.ID)
	}

	msgs, err := p.ListMessages(ctx, tenantID, sessionID, 10)
	if err != nil || len(msgs) != 2 {
		t.Fatalf("ListMessages = %d, %v; want 2", len(msgs), err)
	}
	events, err := p.ListEvents(ctx, tenantID, sessionID, 0, 10)
	if err != nil || len(events) != 2 {
		t.Fatalf("ListEvents = %d, %v; want 2", len(events), err)
	}
	turn, err := p.GetTurn(ctx, tenantID, turnID)
	if err != nil || turn.Status != contracts.TurnDone {
		t.Fatalf("turn = %+v, %v; want done", turn, err)
	}
}
