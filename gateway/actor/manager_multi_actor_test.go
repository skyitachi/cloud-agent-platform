package actor

import (
	"context"
	"sync"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/runtime"
	"gateway/store"
)

func TestResumeActorForTurnConcurrentDistinctActorsSameSession(t *testing.T) {
	env := newActorTestEnv(t, nil)
	ctx := context.Background()
	now := time.Now().UTC()
	const (
		tenantID  = "tenant_t"
		sessionID = "sess_multi"
	)
	if err := env.st.CreateSession(ctx, contracts.Session{
		ID: sessionID, TenantID: tenantID, AgentID: "agent_1", OwnerID: "user_t",
		Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	mkActor := func(id string, primary bool, workspaceID string) contracts.Actor {
		a := contracts.Actor{
			ID: id, TenantID: tenantID, SessionID: sessionID, AgentID: "agent_1",
			WorkspaceID: workspaceID, IsPrimary: primary,
			Status: contracts.ActorSuspended, Fidelity: contracts.FidelityRootfs,
			RuntimeClass: contracts.RuntimeClassGVisor, CreatedAt: now, UpdatedAt: now,
		}
		if err := env.st.CreateActor(ctx, a); err != nil {
			t.Fatalf("create actor %s: %v", id, err)
		}
		return a
	}
	a1 := mkActor("act_primary", true, "ws_1")
	a2 := mkActor("act_worker", false, "ws_2")
	sess := contracts.Session{ID: sessionID, TenantID: tenantID, AgentID: "agent_1"}

	start := make(chan struct{})
	type result struct {
		res ResumeResult
		err error
	}
	results := make([]result, 2)
	var wg sync.WaitGroup
	for i, spec := range []struct {
		actorID     string
		turnID      string
		workspaceID string
	}{
		{a1.ID, "turn_a", "ws_1"},
		{a2.ID, "turn_b", "ws_2"},
	} {
		wg.Add(1)
		go func(i int, actorID, turnID, workspaceID string) {
			defer wg.Done()
			<-start
			res, err := env.mgr.ResumeActorForTurn(ctx, sess, actorID, turnID, workspaceID)
			results[i] = result{res: res, err: err}
		}(i, spec.actorID, spec.turnID, spec.workspaceID)
	}
	close(start)
	wg.Wait()

	for i, r := range results {
		if r.err != nil {
			t.Fatalf("resume %d failed: %v", i, r.err)
		}
		if r.res.Actor.ID == "" || r.res.Worker.ID == "" {
			t.Fatalf("resume %d returned empty actor/worker: %+v", i, r.res)
		}
	}
	if results[0].res.Actor.ID != a1.ID || results[1].res.Actor.ID != a2.ID {
		t.Fatalf("actors not routed independently: %+v %+v", results[0].res.Actor, results[1].res.Actor)
	}
	if results[0].res.Worker.ID == results[1].res.Worker.ID {
		t.Fatalf("distinct actors shared a worker: %s", results[0].res.Worker.ID)
	}
	cur1, err := env.st.GetActor(ctx, tenantID, a1.ID)
	if err != nil || cur1.Status != contracts.ActorRunning {
		t.Fatalf("actor1 after resume = %+v err=%v", cur1, err)
	}
	cur2, err := env.st.GetActor(ctx, tenantID, a2.ID)
	if err != nil || cur2.Status != contracts.ActorRunning {
		t.Fatalf("actor2 after resume = %+v err=%v", cur2, err)
	}
	if cur1.WorkerID == cur2.WorkerID {
		t.Fatalf("actor workers collided: %s", cur1.WorkerID)
	}
	if got := len(eventsOfKind(t, env.st, tenantID, sessionID, contracts.EventActorResumed)); got != 2 {
		t.Fatalf("actor.resumed events = %d, want 2", got)
	}
	if got := len(eventsOfKind(t, env.st, tenantID, sessionID, contracts.EventActorResuming)); got != 2 {
		t.Fatalf("actor.resuming events = %d, want 2", got)
	}
}

func TestResumeActorForTurnStandaloneLifecycle(t *testing.T) {
	env := newActorTestEnv(t, func(c *Config) {
		c.IdleTTL = 30 * time.Millisecond
	})
	ctx := context.Background()
	now := time.Now().UTC()
	const (
		tenantID     = "tenant_t"
		backingSess  = "sess_standalone_backing"
		actorID      = "act_standalone"
		workspaceID  = "ws_standalone"
		backingAgent = "agent_1"
	)
	if err := env.st.CreateSession(ctx, contracts.Session{
		ID: backingSess, TenantID: tenantID, AgentID: backingAgent, OwnerID: "user_t",
		Kind: contracts.SessionKindStandalone, Status: contracts.SessionActive,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	a := contracts.Actor{
		ID: actorID, TenantID: tenantID, SessionID: "", AgentID: backingAgent,
		WorkspaceID: workspaceID, Status: contracts.ActorSuspended,
		Fidelity: contracts.FidelityRootfs, RuntimeClass: contracts.RuntimeClassGVisor,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := env.st.CreateActor(ctx, a); err != nil {
		t.Fatal(err)
	}
	backing := contracts.Session{ID: backingSess, TenantID: tenantID, AgentID: backingAgent, Kind: contracts.SessionKindStandalone}

	// 1) Fresh resume of a standalone actor on its backing session.
	res1, err := env.mgr.ResumeActorForTurn(ctx, backing, actorID, "turn_s1", workspaceID)
	if err != nil {
		t.Fatalf("standalone fresh resume: %v", err)
	}
	if res1.Actor.SessionID != "" || res1.Reused || res1.Worker.ID == "" {
		t.Fatalf("standalone fresh resume result = %+v", res1)
	}
	if got := len(eventsOfKind(t, env.st, tenantID, backingSess, contracts.EventActorResumed)); got != 1 {
		t.Fatalf("backing session actor.resumed events = %d, want 1", got)
	}

	// 2) Immediate suspend (IdleTTL>0 with committed turn keeps warm, so use
	// AfterTurn with committed=false to force suspend).
	env.mgr.AfterTurn(ctx, res1.Actor, res1.Worker, nil, false, 0, 0)
	cur, err := env.st.GetActor(ctx, tenantID, actorID)
	if err != nil || cur.Status != contracts.ActorSuspended || cur.WorkerID != "" {
		t.Fatalf("standalone actor after suspend = %+v err=%v", cur, err)
	}

	// 3) Re-resume after suspend.
	res2, err := env.mgr.ResumeActorForTurn(ctx, backing, actorID, "turn_s2", workspaceID)
	if err != nil {
		t.Fatalf("standalone re-resume: %v", err)
	}
	if res2.Worker.ID == "" {
		t.Fatalf("standalone re-resume returned no worker: %+v", res2)
	}

	// 4) Warm reuse: mark actor idle with a reusable active warm worker.
	idleSince := time.Now().UTC()
	if err := env.st.ReleaseWorker(ctx, tenantID, res2.Worker.ID); err != nil {
		t.Fatal(err)
	}
	exp := time.Now().UTC().Add(time.Hour)
	claimExp := time.Now().UTC().Add(2 * time.Hour)
	warmWK := store.Worker{
		ID: "wrk_standalone_warm", TenantID: tenantID, Pool: "claude-sandbox-pool-gvisor",
		ClaimName: "claim_standalone_warm", Status: store.WorkerStatusActive,
		ActorID: actorID, RuntimeClass: contracts.RuntimeClassGVisor,
		RuntimeMode: store.RuntimeModeNative, ExpiresAt: &exp, ClaimExpiresAt: &claimExp,
	}
	if err := env.st.CreateWorker(ctx, warmWK); err != nil {
		t.Fatal(err)
	}
	if err := env.st.UpdateActorState(ctx, tenantID, actorID, contracts.ActorRunning, warmWK.ID, workspaceID, &idleSince, nil); err != nil {
		t.Fatal(err)
	}
	resWarm, err := env.mgr.ResumeActorForTurn(ctx, backing, actorID, "turn_s3", workspaceID)
	if err != nil {
		t.Fatalf("standalone warm resume: %v", err)
	}
	if !resWarm.Reused || resWarm.RestoredFidelity != "warm" || resWarm.Worker.ID != warmWK.ID {
		t.Fatalf("standalone warm resume = %+v", resWarm)
	}

	// 5) Idle TTL reap suspends the standalone actor without empty-session
	// event append failures; then re-resuming works again.
	env.mgr.AfterTurn(ctx, resWarm.Actor, resWarm.Worker, nil, true, 0, 0)
	time.Sleep(60 * time.Millisecond)
	env.mgr.Reap(ctx)
	cur, err = env.st.GetActor(ctx, tenantID, actorID)
	if err != nil || cur.Status != contracts.ActorSuspended || cur.WorkerID != "" {
		t.Fatalf("standalone actor after idle reap = %+v err=%v", cur, err)
	}
	res3, err := env.mgr.ResumeActorForTurn(ctx, backing, actorID, "turn_s4", workspaceID)
	if err != nil {
		t.Fatalf("standalone resume after reap: %v", err)
	}
	if res3.Worker.ID == "" || res3.Reused {
		t.Fatalf("standalone resume after reap = %+v", res3)
	}
	if got := len(eventsOfKind(t, env.st, tenantID, backingSess, contracts.EventActorResumed)); got < 3 {
		t.Fatalf("backing session actor.resumed events = %d, want >=3", got)
	}
}

func TestStandaloneActorSuspendUsesActorCheckpointVersion(t *testing.T) {
	env := newActorTestEnv(t, nil)
	ctx := context.Background()
	now := time.Now().UTC()
	const (
		tenantID    = "tenant_t"
		backingSess = "sess_standalone_cp"
		actorID     = "act_standalone_cp"
		workspaceID = "ws_standalone_cp"
	)
	if err := env.st.CreateSession(ctx, contracts.Session{
		ID: backingSess, TenantID: tenantID, AgentID: "agent_1", OwnerID: "user_t",
		Kind: contracts.SessionKindStandalone, Status: contracts.SessionActive,
		CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.st.CreateWorkspace(ctx, contracts.Workspace{
		ID: workspaceID, TenantID: tenantID, OwnerID: "user_t", Name: "standalone",
		Slug: "standalone-cp", Status: "active", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	a := contracts.Actor{
		ID: actorID, TenantID: tenantID, SessionID: "", AgentID: "agent_1",
		WorkspaceID: workspaceID, Status: contracts.ActorSuspended,
		Fidelity: contracts.FidelityMemory, RuntimeClass: contracts.RuntimeClassGVisor,
		CheckpointVersion: 4, CreatedAt: now, UpdatedAt: now,
	}
	if err := env.st.CreateActor(ctx, a); err != nil {
		t.Fatal(err)
	}
	backing := contracts.Session{ID: backingSess, TenantID: tenantID, AgentID: "agent_1", Kind: contracts.SessionKindStandalone}
	res, err := env.mgr.ResumeActorForTurn(ctx, backing, actorID, "turn_cp", workspaceID)
	if err != nil {
		t.Fatalf("resume standalone memory actor: %v", err)
	}
	// IdleTTL is 0 in the test env, so a committed turn suspends immediately
	// and checkpoints via the holder path.
	env.mgr.AfterTurn(ctx, res.Actor, res.Worker, nil, true, 0, 0)
	if len(env.ag.CheckpointCalls) != 1 {
		t.Fatalf("checkpoint calls = %d, want 1", len(env.ag.CheckpointCalls))
	}
	cp := env.ag.CheckpointCalls[0]
	if cp.SessionID != "" {
		t.Fatalf("standalone checkpoint request session = %q, want empty", cp.SessionID)
	}
	if cp.CheckpointVersionAtCapture != 4 {
		t.Fatalf("checkpoint version at capture = %d, want actor.CheckpointVersion=4", cp.CheckpointVersionAtCapture)
	}
	snap, err := env.st.GetActorSnapshot(ctx, tenantID, cp.SnapshotID)
	if err != nil {
		t.Fatalf("get actor snapshot: %v", err)
	}
	if snap.SessionID != "" || snap.CheckpointVersionAtCapture != 4 {
		t.Fatalf("standalone actor snapshot = %+v", snap)
	}
}

func TestResumeActorForTurnExpectedCPIsolation(t *testing.T) {
	t.Run("non_primary_ignores_session_version", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		ctx := context.Background()
		now := time.Now().UTC()
		const (
			tenantID  = "tenant_t"
			sessionID = "sess_cp_iso"
		)
		if err := env.st.CreateSession(ctx, contracts.Session{
			ID: sessionID, TenantID: tenantID, AgentID: "agent_1", OwnerID: "user_t",
			Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		seedSessionVersionCP(t, env, tenantID, sessionID, 3)

		cfg := contracts.SandboxConfig{MemoryLimitMB: 2048}
		a := contracts.Actor{
			ID: "act_spec_cp", TenantID: tenantID, SessionID: sessionID, AgentID: "agent_1",
			WorkspaceID: "ws_1", Status: contracts.ActorSuspended,
			Fidelity: contracts.FidelityMemory, RuntimeClass: contracts.RuntimeClassGVisor,
			RuntimeConfig: cfg, LastSnapshotID: "asnap_spec_cp", LastSnapshotFidelity: contracts.FidelityMemory,
			CheckpointVersion: 0, CreatedAt: now, UpdatedAt: now,
		}
		if err := env.st.CreateActor(ctx, a); err != nil {
			t.Fatal(err)
		}
		snap := store.ActorSnapshot{
			ID: "asnap_spec_cp", TenantID: tenantID, ActorID: a.ID, SessionID: sessionID,
			Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
			RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: runtime.GVisorPinnedRuntimeVersion,
			Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
			SandboxConfigHash:          runtime.SandboxConfigHash(cfg),
			CheckpointVersionAtCapture: 0,
			ManifestURI:                "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_spec_cp/asnap_spec_cp/manifest.json",
			SizeBytes:                  1024,
		}
		if err := env.st.CreateActorSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		sess := contracts.Session{ID: sessionID, TenantID: tenantID, AgentID: "agent_1"}
		res, err := env.mgr.ResumeActorForTurn(ctx, sess, a.ID, "turn_spec", "ws_1")
		if err != nil {
			t.Fatalf("resume non-primary actor: %v", err)
		}
		if res.RestoredFidelity != contracts.FidelityMemory {
			t.Fatalf("restored fidelity = %q, want memory (session_versions cp must not leak)", res.RestoredFidelity)
		}
		if len(env.ag.RestoreCalls) != 1 || len(env.ag.BootCalls) != 0 {
			t.Fatalf("restore calls = %d boot calls = %d", len(env.ag.RestoreCalls), len(env.ag.BootCalls))
		}
		if fbs := eventsOfKind(t, env.st, tenantID, sessionID, contracts.EventActorRestoreFallback); len(fbs) != 0 {
			t.Fatalf("unexpected fallback events: %+v", fbs)
		}
	})

	t.Run("primary_falls_back_to_session_version", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		ctx := context.Background()
		now := time.Now().UTC()
		const (
			tenantID  = "tenant_t"
			sessionID = "sess_cp_primary"
		)
		if err := env.st.CreateSession(ctx, contracts.Session{
			ID: sessionID, TenantID: tenantID, AgentID: "agent_1", OwnerID: "user_t",
			Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		seedSessionVersionCP(t, env, tenantID, sessionID, 3)

		cfg := contracts.SandboxConfig{MemoryLimitMB: 2048}
		a := contracts.Actor{
			ID: "act_primary_cp", TenantID: tenantID, SessionID: sessionID, AgentID: "agent_1",
			WorkspaceID: "ws_1", IsPrimary: true, Status: contracts.ActorSuspended,
			Fidelity: contracts.FidelityMemory, RuntimeClass: contracts.RuntimeClassGVisor,
			RuntimeConfig: cfg, LastSnapshotID: "asnap_primary_cp", LastSnapshotFidelity: contracts.FidelityMemory,
			CheckpointVersion: 0, CreatedAt: now, UpdatedAt: now,
		}
		if err := env.st.CreateActor(ctx, a); err != nil {
			t.Fatal(err)
		}
		snap := store.ActorSnapshot{
			ID: "asnap_primary_cp", TenantID: tenantID, ActorID: a.ID, SessionID: sessionID,
			Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
			RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: runtime.GVisorPinnedRuntimeVersion,
			Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
			SandboxConfigHash:          runtime.SandboxConfigHash(cfg),
			CheckpointVersionAtCapture: 3,
			ManifestURI:                "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_primary_cp/asnap_primary_cp/manifest.json",
			SizeBytes:                  1024,
		}
		if err := env.st.CreateActorSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		sess := contracts.Session{ID: sessionID, TenantID: tenantID, AgentID: "agent_1"}
		res, err := env.mgr.ResumeActorForTurn(ctx, sess, a.ID, "turn_primary", "ws_1")
		if err != nil {
			t.Fatalf("resume primary actor: %v", err)
		}
		if res.RestoredFidelity != contracts.FidelityMemory || len(env.ag.RestoreCalls) != 1 {
			t.Fatalf("primary resume = %+v restoreCalls=%d", res, len(env.ag.RestoreCalls))
		}
	})
}

func seedSessionVersionCP(t *testing.T, env *actorTestEnv, tenantID, sessionID string, cp int64) {
	t.Helper()
	ctx := context.Background()
	turnID := "turn_seed_" + sessionID
	if err := env.st.CreateTurn(ctx, contracts.Turn{
		ID: turnID, TenantID: tenantID, SessionID: sessionID,
		ActorID: "user_t", Status: contracts.TurnQueued,
	}); err != nil {
		t.Fatalf("create seed turn: %v", err)
	}
	if err := env.st.CommitTurn(ctx, store.TurnCommit{
		TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Status: contracts.TurnDone,
		CheckpointSnapshot: &store.Snapshot{
			TenantID: tenantID, SessionID: sessionID, Kind: "checkpoint",
			Fidelity: contracts.FidelityMemory, Version: cp, S3URI: "file://seed-cp-" + sessionID,
		},
		ExpectedCheckpointVersion: 0,
		ExpectedWorkspaceVersion:  0,
	}); err != nil {
		t.Fatalf("seed commit turn: %v", err)
	}
	ver, err := env.st.GetSessionVersion(ctx, tenantID, sessionID)
	if err != nil || ver.CheckpointVersion != cp {
		t.Fatalf("seeded session version = %+v err=%v, want cp=%d", ver, err, cp)
	}
}

func TestResumeForTurnLazyFallbackActorIsPrimary(t *testing.T) {
	env := newActorTestEnv(t, nil)
	ctx := context.Background()
	now := time.Now().UTC()
	sess := contracts.Session{
		ID: "sess_lazy", TenantID: "tenant_t", AgentID: "agent_1", OwnerID: "user_t",
		Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}
	if err := env.st.CreateSession(ctx, sess); err != nil {
		t.Fatal(err)
	}
	res, err := env.mgr.ResumeForTurn(ctx, sess, "turn_lazy", "ws_lazy")
	if err != nil {
		t.Fatalf("lazy resume: %v", err)
	}
	cur, err := env.st.GetActor(ctx, sess.TenantID, res.Actor.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.IsPrimary || cur.Name != "primary" || cur.Role != "primary" {
		t.Fatalf("lazy fallback actor = %+v, want primary identity", cur)
	}
	if cur.SessionID != sess.ID {
		t.Fatalf("lazy fallback session = %q, want %q", cur.SessionID, sess.ID)
	}
}
