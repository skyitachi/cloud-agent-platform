package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"gateway/contracts"
)

func TestMultiActorPerSessionAndPrimaryConstraint(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	base := time.Now().UTC().Add(-time.Minute)

	// Create a worker first (earlier timestamp), then a primary actor for the same session.
	w1 := contracts.Actor{
		ID: "act_w1", TenantID: "t1", SessionID: "s1", AgentID: "a1",
		Name: "reviewer", ParentActorID: "", Metadata: json.RawMessage(`{"tier":"worker"}`),
		CreatedAt: base, UpdatedAt: base,
	}
	if err := m.CreateActor(ctx, w1); err != nil {
		t.Fatalf("CreateActor w1: %v", err)
	}
	gotW1, err := m.GetActor(ctx, "t1", "act_w1")
	if err != nil {
		t.Fatalf("GetActor w1: %v", err)
	}
	if gotW1.Role != "worker" {
		t.Fatalf("w1 default role = %q, want worker", gotW1.Role)
	}

	primary := contracts.Actor{
		ID: "act_prim", TenantID: "t1", SessionID: "s1", AgentID: "a1",
		Name: "main", IsPrimary: true, Metadata: json.RawMessage(`{"tier":"primary"}`),
		CreatedAt: base.Add(10 * time.Second), UpdatedAt: base.Add(10 * time.Second),
	}
	if err := m.CreateActor(ctx, primary); err != nil {
		t.Fatalf("CreateActor primary: %v", err)
	}
	gotPrim, err := m.GetActor(ctx, "t1", "act_prim")
	if err != nil {
		t.Fatalf("GetActor primary: %v", err)
	}
	if gotPrim.Role != "primary" || !gotPrim.IsPrimary {
		t.Fatalf("primary actor = %+v, want role=primary is_primary=true", gotPrim)
	}

	// Second primary actor for the same session must conflict.
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_prim2", TenantID: "t1", SessionID: "s1", AgentID: "a1", IsPrimary: true,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("second primary actor err = %v, want ErrConflict", err)
	}

	// Additional non-primary workers in the same session succeed.
	w2 := contracts.Actor{
		ID: "act_w2", TenantID: "t1", SessionID: "s1", AgentID: "a1",
		Name: "tester", Role: "qa", ParentActorID: "act_prim",
		CreatedAt: base.Add(20 * time.Second), UpdatedAt: base.Add(20 * time.Second),
	}
	if err := m.CreateActor(ctx, w2); err != nil {
		t.Fatalf("CreateActor w2: %v", err)
	}

	// GetActorBySession prefers IsPrimary even though w1 was created earlier.
	bySess, err := m.GetActorBySession(ctx, "t1", "s1")
	if err != nil || bySess.ID != "act_prim" {
		t.Fatalf("GetActorBySession = %+v, %v; want act_prim", bySess, err)
	}

	// ListActorsBySession returns primary first, then workers by created_at ASC, id ASC.
	list, err := m.ListActorsBySession(ctx, "t1", "s1")
	if err != nil {
		t.Fatalf("ListActorsBySession: %v", err)
	}
	if len(list) != 3 || list[0].ID != "act_prim" || list[1].ID != "act_w1" || list[2].ID != "act_w2" {
		t.Fatalf("ListActorsBySession order = %+v, want [act_prim, act_w1, act_w2]", list)
	}

	// Session with no is_primary actor falls back to earliest actor.
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_legacy_2", TenantID: "t1", SessionID: "s_legacy", AgentID: "a1",
		CreatedAt: base.Add(5 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_legacy_1", TenantID: "t1", SessionID: "s_legacy", AgentID: "a1",
		CreatedAt: base,
	}); err != nil {
		t.Fatal(err)
	}
	legacyPrimary, err := m.GetActorBySession(ctx, "t1", "s_legacy")
	if err != nil || legacyPrimary.ID != "act_legacy_1" {
		t.Fatalf("legacy GetActorBySession = %+v, %v; want act_legacy_1", legacyPrimary, err)
	}
}

func TestStandaloneActorCRUDAndFiltering(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	base := time.Now().UTC().Add(-time.Minute)

	// Multiple standalone actors in the same tenant (SessionID == "") are allowed.
	sa1 := contracts.Actor{
		ID: "act_sa1", TenantID: "t1", AgentID: "a1", Name: "cron-1", Role: "batch",
		Status: contracts.ActorSuspended, Metadata: json.RawMessage(`{"env":"prod"}`),
		CreatedAt: base, UpdatedAt: base,
	}
	sa2 := contracts.Actor{
		ID: "act_sa2", TenantID: "t1", AgentID: "a1", Name: "cron-2", Role: "research",
		ParentActorID: "act_sa1", Status: contracts.ActorRunning,
		CreatedAt: base.Add(time.Second), UpdatedAt: base.Add(time.Second),
	}
	sessActor := contracts.Actor{
		ID: "act_sess", TenantID: "t1", SessionID: "s1", AgentID: "a1", Name: "primary",
		IsPrimary: true, Status: contracts.ActorRunning,
		CreatedAt: base.Add(2 * time.Second), UpdatedAt: base.Add(2 * time.Second),
	}
	otherTenant := contracts.Actor{
		ID: "act_other", TenantID: "t2", AgentID: "a1", Name: "other",
		CreatedAt: base.Add(3 * time.Second), UpdatedAt: base.Add(3 * time.Second),
	}
	for _, a := range []contracts.Actor{sa1, sa2, sessActor, otherTenant} {
		if err := m.CreateActor(ctx, a); err != nil {
			t.Fatalf("CreateActor %s: %v", a.ID, err)
		}
	}

	// Empty sessionID must not match standalone actors.
	if _, err := m.GetActorBySession(ctx, "t1", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetActorBySession('') = %v, want ErrNotFound", err)
	}

	// StandaloneOnly filter.
	standalone, err := m.ListActors(ctx, "t1", ActorFilter{StandaloneOnly: true})
	if err != nil || len(standalone) != 2 || standalone[0].ID != "act_sa2" || standalone[1].ID != "act_sa1" {
		t.Fatalf("ListActors(StandaloneOnly) = %+v, %v", standalone, err)
	}

	// SessionID filter.
	bySession, err := m.ListActors(ctx, "t1", ActorFilter{SessionID: "s1"})
	if err != nil || len(bySession) != 1 || bySession[0].ID != "act_sess" {
		t.Fatalf("ListActors(SessionID) = %+v, %v", bySession, err)
	}

	// Role and Status filters.
	byRole, err := m.ListActors(ctx, "t1", ActorFilter{Role: "research"})
	if err != nil || len(byRole) != 1 || byRole[0].ID != "act_sa2" {
		t.Fatalf("ListActors(Role) = %+v, %v", byRole, err)
	}
	byStatus, err := m.ListActors(ctx, "t1", ActorFilter{Status: contracts.ActorRunning})
	if err != nil || len(byStatus) != 2 {
		t.Fatalf("ListActors(Status=running) = %+v, %v; want 2", byStatus, err)
	}
	limited, err := m.ListActors(ctx, "t1", ActorFilter{Limit: 1})
	if err != nil || len(limited) != 1 || limited[0].ID != "act_sess" {
		t.Fatalf("ListActors(Limit=1) = %+v, %v", limited, err)
	}

	// UpdateActorMetadata: full update then partial update.
	if err := m.UpdateActorMetadata(ctx, "t1", "act_sa1", "cron-renamed", "indexer", json.RawMessage(`{"v":2}`)); err != nil {
		t.Fatalf("UpdateActorMetadata: %v", err)
	}
	got, _ := m.GetActor(ctx, "t1", "act_sa1")
	if got.Name != "cron-renamed" || got.Role != "indexer" || string(got.Metadata) != `{"v":2}` {
		t.Fatalf("actor after UpdateActorMetadata = %+v", got)
	}
	if err := m.UpdateActorMetadata(ctx, "t1", "act_sa1", "cron-v2", "", nil); err != nil {
		t.Fatalf("partial UpdateActorMetadata: %v", err)
	}
	got, _ = m.GetActor(ctx, "t1", "act_sa1")
	if got.Name != "cron-v2" || got.Role != "indexer" || string(got.Metadata) != `{"v":2}` {
		t.Fatalf("actor after partial UpdateActorMetadata = %+v", got)
	}
	if err := m.UpdateActorMetadata(ctx, "t1", "missing", "x", "", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateActorMetadata missing = %v, want ErrNotFound", err)
	}

	// Attach snapshot & worker to act_sa1, then delete act_sa1.
	if err := m.CreateActorSnapshot(ctx, ActorSnapshot{
		ID: "as_1", TenantID: "t1", ActorID: "act_sa1", Fidelity: contracts.FidelityRootfs, RuntimeClass: contracts.RuntimeClassGVisor,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateWorker(ctx, Worker{
		ID: "wrk_sa1", TenantID: "t1", Pool: "p", ClaimName: "c", LeaseID: "l", ActorID: "act_sa1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.DeleteActor(ctx, "t1", "act_sa1"); err != nil {
		t.Fatalf("DeleteActor: %v", err)
	}
	if _, err := m.GetActor(ctx, "t1", "act_sa1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetActor after delete = %v, want ErrNotFound", err)
	}
	if err := m.DeleteActor(ctx, "t1", "act_sa1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second DeleteActor = %v, want ErrNotFound", err)
	}
	if _, err := m.GetActorSnapshot(ctx, "t1", "as_1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("actor snapshot should cascade delete, got %v", err)
	}
	child, _ := m.GetActor(ctx, "t1", "act_sa2")
	if child.ParentActorID != "" {
		t.Fatalf("child.ParentActorID = %q, want empty after parent delete", child.ParentActorID)
	}
	wrk, _ := m.GetWorker(ctx, "t1", "wrk_sa1")
	if wrk.ActorID != "" {
		t.Fatalf("wrk.ActorID = %q, want empty after actor delete", wrk.ActorID)
	}
}

func TestActiveTurnForActorIsolationAndLegacyFallback(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()

	if err := m.CreateSession(ctx, contracts.Session{
		ID: "s1", TenantID: "t1", AgentID: "a1", OwnerID: "u1", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_prim", TenantID: "t1", SessionID: "s1", AgentID: "a1", IsPrimary: true, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_w1", TenantID: "t1", SessionID: "s1", AgentID: "a1", CreatedAt: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}

	// Submit a turn targeted at primary actor and another targeted at worker actor.
	if _, err := m.SubmitTurn(ctx, contracts.Turn{
		ID: "turn_prim", TenantID: "t1", SessionID: "s1", ActorID: "u1",
		ExecutionActorID: "act_prim", Status: contracts.TurnQueued, ClientMsgID: "c_prim", CreatedAt: now,
	}, contracts.Message{
		ID: "msg_prim", Role: contracts.RoleUser, Parts: []contracts.Part{{Type: contracts.PartText, Text: "primary prompt"}},
	}, contracts.Event{Kind: contracts.EventTurnQueued}); err != nil {
		t.Fatalf("SubmitTurn primary: %v", err)
	}

	if _, err := m.SubmitTurn(ctx, contracts.Turn{
		ID: "turn_w1", TenantID: "t1", SessionID: "s1", ActorID: "u1",
		ExecutionActorID: "act_w1", ParentTurnID: "turn_prim", OrchestrationID: "orch_1",
		Status: contracts.TurnRunning, ClientMsgID: "c_w1", CreatedAt: now.Add(time.Second),
	}, contracts.Message{
		ID: "msg_w1", Role: contracts.RoleUser, Parts: []contracts.Part{{Type: contracts.PartText, Text: "worker prompt"}},
	}, contracts.Event{Kind: contracts.EventTurnQueued}); err != nil {
		t.Fatalf("SubmitTurn worker: %v", err)
	}

	// Each actor sees only its own active turn.
	atPrim, err := m.ActiveTurnForActor(ctx, "t1", "act_prim")
	if err != nil || atPrim.ID != "turn_prim" || atPrim.ExecutionActorID != "act_prim" {
		t.Fatalf("ActiveTurnForActor(primary) = %+v, %v", atPrim, err)
	}
	atW1, err := m.ActiveTurnForActor(ctx, "t1", "act_w1")
	if err != nil || atW1.ID != "turn_w1" || atW1.ParentTurnID != "turn_prim" || atW1.OrchestrationID != "orch_1" {
		t.Fatalf("ActiveTurnForActor(worker) = %+v, %v", atW1, err)
	}

	// ListActiveTurns returns both active turns for the session.
	activeList, err := m.ListActiveTurns(ctx, "t1", "s1")
	if err != nil || len(activeList) != 2 || activeList[0].ID != "turn_prim" || activeList[1].ID != "turn_w1" {
		t.Fatalf("ListActiveTurns = %+v, %v", activeList, err)
	}

	// ListMessagesByTurn isolates messages per turn and preserves ExecutionActorID.
	w1Msgs, err := m.ListMessagesByTurn(ctx, "t1", "s1", "turn_w1")
	if err != nil || len(w1Msgs) != 1 || w1Msgs[0].ID != "msg_w1" || w1Msgs[0].ExecutionActorID != "act_w1" {
		t.Fatalf("ListMessagesByTurn(turn_w1) = %+v, %v", w1Msgs, err)
	}

	// Finishing primary turn leaves worker turn active, and clears primary.
	doneAt := now.Add(2 * time.Second)
	if err := m.UpdateTurnStatus(ctx, "t1", "turn_prim", contracts.TurnDone, &doneAt); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ActiveTurnForActor(ctx, "t1", "act_prim"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ActiveTurnForActor(primary) after done = %v, want ErrNotFound", err)
	}
	if got, err := m.ActiveTurnForActor(ctx, "t1", "act_w1"); err != nil || got.ID != "turn_w1" {
		t.Fatalf("ActiveTurnForActor(worker) should remain active: %+v, %v", got, err)
	}

	// Finish worker turn, then test legacy turn (empty ExecutionActorID) matching ONLY primary actor.
	if err := m.UpdateTurnStatus(ctx, "t1", "turn_w1", contracts.TurnDone, &doneAt); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateTurn(ctx, contracts.Turn{
		ID: "turn_legacy", TenantID: "t1", SessionID: "s1", ActorID: "u1",
		Status: contracts.TurnRunning, CreatedAt: now.Add(3 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	gotLegacy, err := m.ActiveTurnForActor(ctx, "t1", "act_prim")
	if err != nil || gotLegacy.ID != "turn_legacy" {
		t.Fatalf("legacy ActiveTurnForActor(primary) = %+v, %v; want turn_legacy", gotLegacy, err)
	}
	if _, err := m.ActiveTurnForActor(ctx, "t1", "act_w1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("legacy ActiveTurnForActor(worker) = %v, want ErrNotFound", err)
	}
}

func TestConcurrentCommitTurnMultiActor(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()

	if err := m.CreateSession(ctx, contracts.Session{
		ID: "s1", TenantID: "t1", AgentID: "a1", OwnerID: "u1", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_prim", TenantID: "t1", SessionID: "s1", AgentID: "a1", IsPrimary: true, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_w1", TenantID: "t1", SessionID: "s1", AgentID: "a1", CreatedAt: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateActor(ctx, contracts.Actor{
		ID: "act_w2", TenantID: "t1", SessionID: "s1", AgentID: "a1", CreatedAt: now.Add(2 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}

	actors := []string{"act_prim", "act_w1", "act_w2"}
	for _, aid := range actors {
		if err := m.CreateTurn(ctx, contracts.Turn{
			ID: "turn_" + aid + "_1", TenantID: "t1", SessionID: "s1", ActorID: "u1",
			ExecutionActorID: aid, Status: contracts.TurnRunning, CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Commit concurrently for primary + 2 workers in the SAME session; all must succeed.
	var wg sync.WaitGroup
	errs := make([]error, len(actors))
	for i, aid := range actors {
		wg.Add(1)
		go func(idx int, actorID string) {
			defer wg.Done()
			errs[idx] = m.CommitTurn(ctx, TurnCommit{
				TenantID:                  "t1",
				SessionID:                 "s1",
				TurnID:                    "turn_" + actorID + "_1",
				ExecutionActorID:          actorID,
				Status:                    contracts.TurnDone,
				ExpectedCheckpointVersion: 0,
				Messages: []contracts.Message{{
					ID: "msg_" + actorID + "_1", TenantID: "t1", SessionID: "s1", TurnID: "turn_" + actorID + "_1",
					Role: contracts.RoleAssistant, Parts: []contracts.Part{{Type: contracts.PartText, Text: "ok from " + actorID}},
				}},
				CheckpointSnapshot: &Snapshot{
					ID: "cp_" + actorID + "_1", TenantID: "t1", SessionID: "s1", Kind: "checkpoint",
					HarnessType: "claude-agent-sdk", S3URI: fmt.Sprintf("s3://bucket/%s/cp1.tar.zst", actorID),
				},
				NativeID:      "native_" + actorID + "_1",
				NativeHarness: "claude-agent-sdk",
			})
		}(i, aid)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent CommitTurn(%s) failed: %v", actors[i], err)
		}
	}

	// Verify each actor advanced its own checkpoint pointer and native state independently.
	for _, aid := range actors {
		a, err := m.GetActor(ctx, "t1", aid)
		if err != nil {
			t.Fatalf("GetActor(%s): %v", aid, err)
		}
		if a.CheckpointVersion != 1 || a.CheckpointSnapshotID != "cp_"+aid+"_1" ||
			a.NativeID != "native_"+aid+"_1" || a.NativeHarness != "claude-agent-sdk" {
			t.Fatalf("actor %s after commit = %+v", aid, a)
		}
	}

	// session_versions reflects the primary actor's checkpoint and native state.
	sv, err := m.GetSessionVersion(ctx, "t1", "s1")
	if err != nil {
		t.Fatalf("GetSessionVersion: %v", err)
	}
	if sv.CheckpointVersion != 1 || sv.CheckpointSnapshotID != "cp_act_prim_1" || sv.NativeID != "native_act_prim_1" {
		t.Fatalf("session_versions = %+v, want primary actor checkpoint/native state", sv)
	}

	// Stale ExpectedCheckpointVersion on worker returns ErrConflict.
	if err := m.CreateTurn(ctx, contracts.Turn{
		ID: "turn_w1_2", TenantID: "t1", SessionID: "s1", ActorID: "u1",
		ExecutionActorID: "act_w1", Status: contracts.TurnRunning, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CommitTurn(ctx, TurnCommit{
		TenantID: "t1", SessionID: "s1", TurnID: "turn_w1_2", ExecutionActorID: "act_w1",
		ExpectedCheckpointVersion: 0, // stale: act_w1 is at version 1
		CheckpointSnapshot: &Snapshot{
			ID: "cp_w1_stale", TenantID: "t1", SessionID: "s1", Kind: "checkpoint", S3URI: "s3://bucket/stale",
		},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale CommitTurn on worker = %v, want ErrConflict", err)
	}

	// Native-only commit (CheckpointSnapshot == nil) updates NativeID/NativeHarness on actor cleanly.
	if err := m.CommitTurn(ctx, TurnCommit{
		TenantID: "t1", SessionID: "s1", TurnID: "turn_w1_2", ExecutionActorID: "act_w1",
		Status:        contracts.TurnDone,
		NativeID:      "native_w1_2",
		NativeHarness: "codex",
	}); err != nil {
		t.Fatalf("native-only CommitTurn on worker: %v", err)
	}
	w1, _ := m.GetActor(ctx, "t1", "act_w1")
	if w1.CheckpointVersion != 1 || w1.NativeID != "native_w1_2" || w1.NativeHarness != "codex" {
		t.Fatalf("worker after native-only commit = %+v", w1)
	}
	// Primary session_versions must remain unchanged by worker native-only commit.
	sv2, _ := m.GetSessionVersion(ctx, "t1", "s1")
	if sv2.NativeID != "native_act_prim_1" {
		t.Fatalf("session_versions native_id clobbered by worker: %+v", sv2)
	}
}

func TestListSessionsHidesStandalone(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()

	if err := m.CreateSession(ctx, contracts.Session{
		ID: "s_chat_default", TenantID: "t1", AgentID: "a1", OwnerID: "u1",
		Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateSession(ctx, contracts.Session{
		ID: "s_chat_explicit", TenantID: "t1", AgentID: "a1", OwnerID: "u1",
		Status: contracts.SessionActive, Kind: contracts.SessionKindChat, CreatedAt: now, UpdatedAt: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateSession(ctx, contracts.Session{
		ID: "s_standalone", TenantID: "t1", AgentID: "a1", OwnerID: "u1",
		Status: contracts.SessionActive, Kind: contracts.SessionKindStandalone, CreatedAt: now, UpdatedAt: now.Add(2 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}

	list, err := m.ListSessions(ctx, "t1", 10)
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("ListSessions len = %d, want 2 (standalone hidden): %+v", len(list), list)
	}
	for _, s := range list {
		if s.ID == "s_standalone" {
			t.Fatalf("ListSessions leaked standalone session: %+v", s)
		}
	}

	// GetSession still retrieves standalone backing sessions.
	got, err := m.GetSession(ctx, "t1", "s_standalone")
	if err != nil || got.Kind != contracts.SessionKindStandalone {
		t.Fatalf("GetSession(standalone) = %+v, %v", got, err)
	}
}

func TestOrchestrationAndTaskCRUD(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()

	orch := contracts.ActorOrchestration{
		ID:            "orch_1",
		TenantID:      "t1",
		SessionID:     "s1",
		ParentActorID: "act_prim",
		CreatedBy:     "u1",
		Status:        contracts.OrchestrationRunning,
		Title:         "parallel audit",
		Metadata:      json.RawMessage(`{"mode":"fanout"}`),
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	tasks := []contracts.OrchestrationTask{
		{
			ID: "otask_1", Name: "security", Role: "reviewer", ActorID: "act_w1",
			SessionID: "s1", WorkspaceID: "ws_1", TurnID: "turn_1", Status: contracts.TurnQueued,
			CreatedAt: now, UpdatedAt: now,
		},
		{
			ID: "otask_2", Name: "perf", Role: "profiler", ActorID: "act_w2",
			SessionID: "s1", WorkspaceID: "ws_2", TurnID: "turn_2", Status: contracts.TurnQueued,
			CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(time.Second),
		},
	}

	if err := m.CreateOrchestration(ctx, orch, tasks); err != nil {
		t.Fatalf("CreateOrchestration: %v", err)
	}
	if err := m.CreateOrchestration(ctx, orch, tasks); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate CreateOrchestration = %v, want ErrConflict", err)
	}

	// Add a second orchestration on a different session to test ListOrchestrations filtering.
	if err := m.CreateOrchestration(ctx, contracts.ActorOrchestration{
		ID: "orch_2", TenantID: "t1", SessionID: "s2", CreatedBy: "u1", Title: "other session",
		CreatedAt: now.Add(2 * time.Second), UpdatedAt: now.Add(2 * time.Second),
	}, nil); err != nil {
		t.Fatal(err)
	}

	got, err := m.GetOrchestration(ctx, "t1", "orch_1")
	if err != nil {
		t.Fatalf("GetOrchestration: %v", err)
	}
	if got.ID != "orch_1" || got.Title != "parallel audit" || string(got.Metadata) != `{"mode":"fanout"}` || len(got.Tasks) != 2 {
		t.Fatalf("GetOrchestration = %+v", got)
	}
	if got.Tasks[0].ID != "otask_1" || got.Tasks[1].ID != "otask_2" || got.Tasks[0].OrchestrationID != "orch_1" {
		t.Fatalf("GetOrchestration tasks = %+v", got.Tasks)
	}

	allOrchs, err := m.ListOrchestrations(ctx, "t1", "", 10)
	if err != nil || len(allOrchs) != 2 || allOrchs[0].ID != "orch_2" || allOrchs[1].ID != "orch_1" {
		t.Fatalf("ListOrchestrations(all) = %+v, %v", allOrchs, err)
	}
	sessOrchs, err := m.ListOrchestrations(ctx, "t1", "s1", 10)
	if err != nil || len(sessOrchs) != 1 || sessOrchs[0].ID != "orch_1" || len(sessOrchs[0].Tasks) != 2 {
		t.Fatalf("ListOrchestrations(s1) = %+v, %v", sessOrchs, err)
	}

	// Update tasks and orchestration status.
	fin := now.Add(5 * time.Second)
	if err := m.UpdateOrchestrationTask(ctx, "t1", "otask_1", contracts.TurnDone, "all clear", "", &fin); err != nil {
		t.Fatalf("UpdateOrchestrationTask 1: %v", err)
	}
	if err := m.UpdateOrchestrationTask(ctx, "t1", "otask_2", contracts.TurnFailed, "", "timeout", &fin); err != nil {
		t.Fatalf("UpdateOrchestrationTask 2: %v", err)
	}
	if err := m.UpdateOrchestrationTask(ctx, "t1", "missing", contracts.TurnDone, "", "", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateOrchestrationTask missing = %v, want ErrNotFound", err)
	}
	if err := m.UpdateOrchestrationStatus(ctx, "t1", "orch_1", contracts.OrchestrationPartialFailed, &fin); err != nil {
		t.Fatalf("UpdateOrchestrationStatus: %v", err)
	}
	if err := m.UpdateOrchestrationStatus(ctx, "t1", "missing", contracts.OrchestrationCanceled, &fin); !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateOrchestrationStatus missing = %v, want ErrNotFound", err)
	}

	updated, err := m.GetOrchestration(ctx, "t1", "orch_1")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Status != contracts.OrchestrationPartialFailed || updated.FinishedAt == nil {
		t.Fatalf("updated orchestration = %+v", updated)
	}
	if updated.Tasks[0].Status != contracts.TurnDone || updated.Tasks[0].Output != "all clear" {
		t.Fatalf("updated task 1 = %+v", updated.Tasks[0])
	}
	if updated.Tasks[1].Status != contracts.TurnFailed || updated.Tasks[1].Error != "timeout" {
		t.Fatalf("updated task 2 = %+v", updated.Tasks[1])
	}
}

func TestMultiActorContractsJSONRoundTrip(t *testing.T) {
	// Standalone actor omits empty session_id in JSON.
	sa := contracts.Actor{
		ID: "act_1", TenantID: "t1", AgentID: "a1", Name: "solo", Role: "worker",
		Status: contracts.ActorSuspended, Fidelity: contracts.FidelityRootfs, RuntimeClass: contracts.RuntimeClassGVisor,
		CheckpointVersion: 2, NativeID: "nat_1", NativeHarness: "claude-agent-sdk",
		Metadata: json.RawMessage(`{"k":"v"}`),
	}
	raw, err := json.Marshal(sa)
	if err != nil {
		t.Fatalf("marshal actor: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if _, hasSess := m["session_id"]; hasSess {
		t.Fatalf("standalone actor JSON unexpectedly included session_id: %s", string(raw))
	}

	// Orchestration request round-trip.
	forkWS := true
	forkReq := contracts.ForkActorRequest{
		Standalone: true, Name: "forked", ForkWorkspace: &forkWS, Metadata: json.RawMessage(`{"src":true}`),
	}
	b, err := json.Marshal(forkReq)
	if err != nil {
		t.Fatal(err)
	}
	var forkOut contracts.ForkActorRequest
	if err := json.Unmarshal(b, &forkOut); err != nil {
		t.Fatal(err)
	}
	if !forkOut.Standalone || forkOut.ForkWorkspace == nil || !*forkOut.ForkWorkspace || forkOut.Name != "forked" {
		t.Fatalf("ForkActorRequest roundtrip = %+v", forkOut)
	}
}
