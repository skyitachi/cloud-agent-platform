package actor

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	agentsandbox "sigs.k8s.io/agent-sandbox/clients/go/sandbox"

	"gateway/broker"
	"gateway/contracts"
	"gateway/runtime"
	"gateway/snapshot"
	"gateway/store"
)

type fakeSBClient struct {
	mu      sync.Mutex
	pools   []string
	deleted []string
	err     error
}

func (f *fakeSBClient) CreateSandbox(ctx context.Context, warmPoolName, namespace string, opts ...agentsandbox.CreateOption) (*agentsandbox.Sandbox, error) {
	f.mu.Lock()
	f.pools = append(f.pools, warmPoolName)
	err := f.err
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &agentsandbox.Sandbox{}, nil
}

func (f *fakeSBClient) DeleteSandbox(ctx context.Context, claimName, namespace string) error {
	f.mu.Lock()
	f.deleted = append(f.deleted, claimName)
	f.mu.Unlock()
	return nil
}

func holderPools() []runtime.PoolSpec {
	return []runtime.PoolSpec{
		{Name: "claude-sandbox-pool-gvisor", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: runtime.ModeNative},
		{Name: "claude-sandbox-pool-kata", RuntimeClass: contracts.RuntimeClassKataQemu, HarnessType: "*", Mode: runtime.ModeNative},
		{Name: "claude-sandbox-pool-holder", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: runtime.ModeHolder, SupportsMemorySnapshot: true},
	}
}

type actorTestEnv struct {
	st   *store.Memory
	br   *broker.Memory
	sb   *fakeSBClient
	ag   *runtime.FakeNodeAgentClient
	pr   *runtime.FakePodResolver
	snap *snapshot.Local
	mgr  *Manager
}

func newActorTestEnv(t *testing.T, cfgMod func(*Config)) *actorTestEnv {
	t.Helper()
	st := store.NewMemory()
	br := broker.NewMemory()
	sb := &fakeSBClient{}
	ag := &runtime.FakeNodeAgentClient{}
	pr := &runtime.FakePodResolver{Pods: map[string]runtime.PodInfo{}}
	snapStore, err := snapshot.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	reg, err := runtime.NewPoolRegistry(holderPools(), runtime.Options{
		Namespace: "default", DefaultRuntimeClass: "gvisor", DefaultFidelity: "memory",
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Namespace:             "default",
		Pool:                  "claude-sandbox-pool-gvisor",
		Pools:                 reg,
		DefaultRuntimeClass:   "gvisor",
		DefaultFidelity:       "memory",
		Harness:               "claude-agent-sdk",
		NodeAgent:             ag,
		Pods:                  pr,
		Snapshots:             snapStore,
		CheckpointTimeout:     2 * time.Second,
		RestoreTimeout:        2 * time.Second,
		SnapshotKeep:          1,
		SnapshotStaleTTL:      time.Hour,
		SnapshotMaxTotalBytes: 10 << 30,
	}
	if cfgMod != nil {
		cfgMod(&cfg)
	}
	mgr := New(sb, st, br, cfg)
	return &actorTestEnv{st: st, br: br, sb: sb, ag: ag, pr: pr, snap: snapStore, mgr: mgr}
}

func seedActor(t *testing.T, env *actorTestEnv, id, fidelity, runtimeClass string, cfgMod func(*contracts.Actor)) contracts.Actor {
	t.Helper()
	ctx := context.Background()
	sessID := "sess_" + id
	if err := env.st.CreateSession(ctx, contracts.Session{
		ID: sessID, TenantID: "tenant_t", AgentID: "agent_1", OwnerID: "user_t",
		Status: contracts.SessionActive, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	a := contracts.Actor{
		ID: id, TenantID: "tenant_t", SessionID: sessID, AgentID: "agent_1",
		WorkspaceID: "ws_1", Status: contracts.ActorSuspended,
		Fidelity: fidelity, RuntimeClass: runtimeClass,
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if cfgMod != nil {
		cfgMod(&a)
	}
	if err := env.st.CreateActor(ctx, a); err != nil {
		t.Fatal(err)
	}
	return a
}

func seedSessionVersion(t *testing.T, env *actorTestEnv, sessionID string, cp int64) {
	t.Helper()
	// Memory store creates session version implicitly on CommitTurn; for tests we
	// mainly need checkpoint version defaults (0 unless a turn committed).
	_ = cp
	_ = sessionID
}

func eventsOfKind(t *testing.T, st store.Store, tenantID, sessionID, kind string) []contracts.Event {
	t.Helper()
	evs, err := st.ListEvents(context.Background(), tenantID, sessionID, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	var out []contracts.Event
	for _, ev := range evs {
		if ev.Kind == kind {
			out = append(out, ev)
		}
	}
	return out
}

func eventJSONContains(ev contracts.Event, sub string) bool {
	return strings.Contains(string(ev.Data), sub)
}

func TestResumeMemoryFreshBootsOnHolder(t *testing.T) {
	env := newActorTestEnv(t, nil)
	a := seedActor(t, env, "act_boot", contracts.FidelityMemory, contracts.RuntimeClassGVisor, nil)
	res, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
	if err != nil {
		t.Fatalf("resume fresh memory: %v", err)
	}
	if res.RestoredFidelity != "memory" || res.Reused || !res.NeedsWorkspaceSync || !res.NeedsAgentHomeHydrate {
		t.Fatalf("unexpected resume result: %+v", res)
	}
	if len(env.ag.BootCalls) != 1 || len(env.ag.RestoreCalls) != 0 {
		t.Fatalf("boot calls=%d restore calls=%d", len(env.ag.BootCalls), len(env.ag.RestoreCalls))
	}
	if len(env.sb.pools) != 1 || env.sb.pools[0] != "claude-sandbox-pool-holder" {
		t.Fatalf("claimed pools = %v, want holder", env.sb.pools)
	}
	w, err := env.st.GetActiveWorkerForActor(context.Background(), "tenant_t", a.ID)
	if err != nil || w.RuntimeMode != store.RuntimeModeHolder || w.RuntimeSandboxID == "" || w.NodeName == "" {
		t.Fatalf("worker = %+v, %v", w, err)
	}
	cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
	if cur.Status != contracts.ActorRunning || cur.WorkerID != w.ID {
		t.Fatalf("actor after resume = %+v", cur)
	}
	evs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorResumed)
	if len(evs) != 1 || !eventJSONContains(evs[0], `"restored_fidelity":"memory"`) || !eventJSONContains(evs[0], `"reused":false`) {
		t.Fatalf("actor.resumed events = %+v", evs)
	}
}

func TestResumeMemoryRestoresSnapshotOnHolder(t *testing.T) {
	env := newActorTestEnv(t, nil)
	cfg := contracts.SandboxConfig{MemoryLimitMB: 2048}
	a := seedActor(t, env, "act_restore", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.RuntimeConfig = cfg
		a.LastSnapshotID = "asnap_1"
		a.LastSnapshotFidelity = contracts.FidelityMemory
	})
	snap := store.ActorSnapshot{
		ID: "asnap_1", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: runtime.GVisorPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
		SandboxConfigHash: runtime.SandboxConfigHash(cfg), CheckpointVersionAtCapture: 0,
		ManifestURI: "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_restore/asnap_1/manifest.json",
		SizeBytes:   2048, WorkspaceVersionAtCapture: 3,
	}
	if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	res, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
	if err != nil {
		t.Fatalf("resume memory restore: %v", err)
	}
	if res.RestoredFidelity != "memory" || res.NeedsWorkspaceSync != true || res.NeedsAgentHomeHydrate != false {
		t.Fatalf("resume result = %+v", res)
	}
	if len(env.ag.RestoreCalls) != 1 || len(env.ag.BootCalls) != 0 {
		t.Fatalf("restore calls=%d boot calls=%d", len(env.ag.RestoreCalls), len(env.ag.BootCalls))
	}
	req := env.ag.RestoreCalls[0]
	if req.ManifestURI != snap.ManifestURI || req.SnapshotID != snap.ID || req.Fidelity != contracts.FidelityMemory {
		t.Fatalf("restore request = %+v", req)
	}
	if env.sb.pools[0] != "claude-sandbox-pool-holder" {
		t.Fatalf("pools = %v", env.sb.pools)
	}
	w, err := env.st.GetActiveWorkerForActor(context.Background(), "tenant_t", a.ID)
	if err != nil || w.RuntimeMode != store.RuntimeModeHolder || w.HydratedWorkspaceVersion != 3 {
		t.Fatalf("worker = %+v err=%v", w, err)
	}
	evs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorResumed)
	if len(evs) != 1 || !eventJSONContains(evs[0], `"restored_fidelity":"memory"`) || !eventJSONContains(evs[0], `"cache_hit":false`) || !eventJSONContains(evs[0], `"reused":false`) {
		t.Fatalf("resumed event = %+v", evs)
	}
}

func TestMemoryFallbackChainRuntimeVersionMismatchToRootfs(t *testing.T) {
	env := newActorTestEnv(t, nil)
	a := seedActor(t, env, "act_fb_rootfs", contracts.FidelityMemory, contracts.RuntimeClassGVisor, nil)
	snap := store.ActorSnapshot{
		ID: "asnap_old", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: "runsc-release-20260101.0+spec=1.2.1+platform=systrap+rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp",
		Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
		SandboxConfigHash:         runtime.SandboxConfigHash(contracts.SandboxConfig{}),
		ManifestURI:               "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_fb_rootfs/asnap_old/manifest.json",
		WorkspaceVersionAtCapture: 2,
	}
	if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	if err := env.st.MarkActorSuspendedWithSnapshot(context.Background(), "tenant_t", a.ID, snap.ID, contracts.FidelityMemory, 2); err != nil {
		t.Fatal(err)
	}
	res, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
	if err != nil {
		t.Fatalf("fallback to rootfs: %v", err)
	}
	if res.RestoredFidelity != "rootfs" {
		t.Fatalf("restored fidelity = %q, want rootfs", res.RestoredFidelity)
	}
	if len(env.ag.RestoreCalls) != 0 {
		t.Fatalf("memory restore should not run on runtime_version mismatch")
	}
	if len(env.ag.ApplyRootfsDiffCalls) != 1 || env.ag.ApplyRootfsDiffCalls[0].ManifestURI != snap.ManifestURI {
		t.Fatalf("apply rootfs calls = %+v", env.ag.ApplyRootfsDiffCalls)
	}
	fbs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorRestoreFallback)
	if len(fbs) != 1 || !eventJSONContains(fbs[0], `"to":"rootfs"`) || !eventJSONContains(fbs[0], "runtime_version_mismatch") {
		t.Fatalf("fallback events = %+v", fbs)
	}
}

func TestMemoryFallbackCorruptSnapshotThenRootfsApplyFailsToVolumes(t *testing.T) {
	env := newActorTestEnv(t, nil)
	env.ag.RestoreErr = runtime.ErrCorruptSnapshot
	env.ag.ApplyRootfsDiffErr = errors.New("apply boom")
	a := seedActor(t, env, "act_fb_vol", contracts.FidelityMemory, contracts.RuntimeClassGVisor, nil)
	snap := store.ActorSnapshot{
		ID: "asnap_corrupt", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: runtime.GVisorPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
		SandboxConfigHash: runtime.SandboxConfigHash(contracts.SandboxConfig{}),
		ManifestURI:       "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_fb_vol/asnap_corrupt/manifest.json",
	}
	if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	if err := env.st.MarkActorSuspendedWithSnapshot(context.Background(), "tenant_t", a.ID, snap.ID, contracts.FidelityMemory, 0); err != nil {
		t.Fatal(err)
	}
	res, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
	if err != nil {
		t.Fatalf("fallback volumes: %v", err)
	}
	if res.RestoredFidelity != "volumes" {
		t.Fatalf("restored fidelity = %q, want volumes", res.RestoredFidelity)
	}
	if len(env.ag.RestoreCalls) != 1 || len(env.ag.ApplyRootfsDiffCalls) != 1 {
		t.Fatalf("restore=%d apply=%d", len(env.ag.RestoreCalls), len(env.ag.ApplyRootfsDiffCalls))
	}
	fbs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorRestoreFallback)
	if len(fbs) != 2 {
		t.Fatalf("expected memory->rootfs and rootfs->volumes fallback events, got %d: %+v", len(fbs), fbs)
	}
	if !eventJSONContains(fbs[0], "snapshot_corrupt") || !eventJSONContains(fbs[1], "rootfs_apply_failed") {
		t.Fatalf("fallback events = %+v", fbs)
	}
}

func TestAllowFallbackFalseFailsActor(t *testing.T) {
	env := newActorTestEnv(t, nil)
	no := false
	cfg := contracts.SandboxConfig{AllowFallback: &no}
	a := seedActor(t, env, "act_strict", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.RuntimeConfig = cfg
		a.LastSnapshotID = "asnap_bad"
	})
	snap := store.ActorSnapshot{
		ID: "asnap_bad", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: "runsc-old",
		Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
		SandboxConfigHash: runtime.SandboxConfigHash(cfg),
		ManifestURI:       "s3://bucket/x/manifest.json",
	}
	if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	_, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
	if err == nil || !strings.Contains(err.Error(), "runtime_version_mismatch") {
		t.Fatalf("expected strict failure, got %v", err)
	}
	cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
	if cur.Status != contracts.ActorFailed {
		t.Fatalf("actor status = %s, want failed", cur.Status)
	}
	if len(env.ag.RestoreCalls) != 0 || len(env.ag.ApplyRootfsDiffCalls) != 0 {
		t.Fatalf("strict mode must not fallback")
	}
	if len(eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorFailed)) != 1 {
		t.Fatal("missing actor.failed event")
	}
}

func TestAfterTurnUncommittedNeverCheckpoints(t *testing.T) {
	env := newActorTestEnv(t, nil)
	a := seedActor(t, env, "act_uncommitted", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.Status = contracts.ActorRunning
		a.WorkerID = "wrk_1"
		a.LastSnapshotID = "asnap_prev"
		a.LastSnapshotFidelity = contracts.FidelityMemory
	})
	wk := store.Worker{
		ID: "wrk_1", TenantID: "tenant_t", Pool: "claude-sandbox-pool-holder", ClaimName: "claim_1",
		Status: store.WorkerStatusActive, ActorID: a.ID, RuntimeClass: contracts.RuntimeClassGVisor,
		RuntimeMode: store.RuntimeModeHolder, NodeName: "test-node", RuntimeSandboxID: "rsb-1",
		ExpiresAt: timePtr(time.Now().Add(time.Minute)),
	}
	if err := env.st.CreateWorker(context.Background(), wk); err != nil {
		t.Fatal(err)
	}
	env.mgr.AfterTurn(context.Background(), a, wk, nil, false, 0, 0)
	if len(env.ag.CheckpointCalls) != 0 {
		t.Fatalf("uncommitted turn must not checkpoint: %d calls", len(env.ag.CheckpointCalls))
	}
	if len(env.ag.DestroyCalls) != 1 || env.ag.DestroyCalls[0] != "rsb-1" {
		t.Fatalf("destroy calls = %v", env.ag.DestroyCalls)
	}
	cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
	if cur.Status != contracts.ActorSuspended || cur.LastSnapshotID != "asnap_prev" {
		t.Fatalf("actor after uncommitted turn = %+v", cur)
	}
	if len(eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorCheckpointed)) != 0 {
		t.Fatal("uncommitted turn emitted checkpointed")
	}
}

func TestIdleCheckpointSuccessAndFailure(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		a := seedActor(t, env, "act_cp_ok", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
			a.Status = contracts.ActorRunning
			a.WorkerID = "wrk_cp"
		})
		wk := store.Worker{
			ID: "wrk_cp", TenantID: "tenant_t", Pool: "claude-sandbox-pool-holder", ClaimName: "claim_cp",
			Status: store.WorkerStatusActive, ActorID: a.ID, RuntimeClass: contracts.RuntimeClassGVisor,
			RuntimeMode: store.RuntimeModeHolder, NodeName: "test-node", RuntimeSandboxID: "rsb-cp",
			ExpiresAt: timePtr(time.Now().Add(time.Minute)),
		}
		if err := env.st.CreateWorker(context.Background(), wk); err != nil {
			t.Fatal(err)
		}
		env.mgr.AfterTurn(context.Background(), a, wk, nil, true, 5, 2)
		if len(env.ag.CheckpointCalls) != 1 {
			t.Fatalf("checkpoint calls = %d", len(env.ag.CheckpointCalls))
		}
		req := env.ag.CheckpointCalls[0]
		if req.WorkspaceVersionAtCapture != 5 || req.CheckpointVersionAtCapture != 2 || req.Fidelity != contracts.FidelityMemory {
			t.Fatalf("checkpoint request = %+v", req)
		}
		cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
		if cur.Status != contracts.ActorSuspended || cur.LastSnapshotID != req.SnapshotID || cur.LastSnapshotFidelity != contracts.FidelityMemory {
			t.Fatalf("actor after checkpoint = %+v", cur)
		}
		snap, err := env.st.GetActorSnapshot(context.Background(), "tenant_t", req.SnapshotID)
		if err != nil || snap.Status != store.SnapshotStatusReady || snap.CheckpointVersionAtCapture != 2 || snap.WorkspaceVersionAtCapture != 5 {
			t.Fatalf("snapshot = %+v err=%v", snap, err)
		}
		for _, kind := range []string{contracts.EventActorCheckpointing, contracts.EventActorCheckpointed, contracts.EventActorSuspended} {
			if len(eventsOfKind(t, env.st, "tenant_t", a.SessionID, kind)) != 1 {
				t.Fatalf("expected one %s event", kind)
			}
		}
	})

	t.Run("failure_keeps_previous_snapshot", func(t *testing.T) {
		env := newActorTestEnv(t, nil)
		env.ag.CheckpointErr = runtime.ErrTimeout
		a := seedActor(t, env, "act_cp_fail", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
			a.Status = contracts.ActorRunning
			a.WorkerID = "wrk_cpf"
			a.LastSnapshotID = "asnap_prev"
			a.LastSnapshotFidelity = contracts.FidelityMemory
		})
		wk := store.Worker{
			ID: "wrk_cpf", TenantID: "tenant_t", Pool: "claude-sandbox-pool-holder", ClaimName: "claim_cpf",
			Status: store.WorkerStatusActive, ActorID: a.ID, RuntimeClass: contracts.RuntimeClassGVisor,
			RuntimeMode: store.RuntimeModeHolder, NodeName: "test-node", RuntimeSandboxID: "rsb-cpf",
			ExpiresAt: timePtr(time.Now().Add(time.Minute)),
		}
		if err := env.st.CreateWorker(context.Background(), wk); err != nil {
			t.Fatal(err)
		}
		env.mgr.AfterTurn(context.Background(), a, wk, nil, true, 5, 3)
		cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
		if cur.Status != contracts.ActorSuspended || cur.LastSnapshotID != "asnap_prev" {
			t.Fatalf("failed checkpoint must leave previous snapshot pointer, got %+v", cur)
		}
		if len(eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorCheckpointFailed)) != 1 {
			t.Fatal("missing actor.checkpoint_failed event")
		}
		if len(eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorCheckpointed)) != 0 {
			t.Fatal("unexpected checkpointed event")
		}
	})
}

func TestReapIdleActorCheckpointsPerActorIdleTTL(t *testing.T) {
	env := newActorTestEnv(t, nil)
	ttlSec := 5
	cfg := contracts.SandboxConfig{IdleTTLSeconds: &ttlSec}
	a := seedActor(t, env, "act_idle", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.Status = contracts.ActorRunning
		a.WorkerID = "wrk_idle"
		a.IdleSince = timePtr(time.Now().Add(-10 * time.Second))
		a.RuntimeConfig = cfg
	})
	wk := store.Worker{
		ID: "wrk_idle", TenantID: "tenant_t", Pool: "claude-sandbox-pool-holder", ClaimName: "claim_idle",
		Status: store.WorkerStatusActive, ActorID: a.ID, RuntimeClass: contracts.RuntimeClassGVisor, RuntimeMode: store.RuntimeModeHolder,
		NodeName: "test-node", RuntimeSandboxID: "rsb-idle", ExpiresAt: timePtr(time.Now().Add(time.Minute)),
		ClaimExpiresAt: timePtr(time.Now().Add(time.Minute)),
	}
	if err := env.st.CreateWorker(context.Background(), wk); err != nil {
		t.Fatal(err)
	}
	env.mgr.Reap(context.Background())
	if len(env.ag.CheckpointCalls) != 1 {
		t.Fatalf("idle reap should checkpoint once, got %d", len(env.ag.CheckpointCalls))
	}
	cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
	if cur.Status != contracts.ActorSuspended || cur.LastSnapshotID == "" {
		t.Fatalf("actor after idle reap = %+v", cur)
	}
	evs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorCheckpointed)
	if len(evs) != 1 {
		t.Fatalf("checkpointed events = %d", len(evs))
	}
}

func TestReapRecoversStaleResumingActor(t *testing.T) {
	env := newActorTestEnv(t, nil)
	old := time.Now().Add(-3 * time.Minute)
	a := seedActor(t, env, "act_stale", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.Status = contracts.ActorResuming
		a.WorkerID = "wrk_stale"
		a.UpdatedAt = old
	})
	wk := store.Worker{
		ID: "wrk_stale", TenantID: "tenant_t", Pool: "claude-sandbox-pool-holder", ClaimName: "claim_stale",
		Status: store.WorkerStatusActive, ActorID: a.ID, RuntimeClass: contracts.RuntimeClassGVisor, RuntimeMode: store.RuntimeModeHolder,
		NodeName: "test-node", RuntimeSandboxID: "rsb-stale", ExpiresAt: timePtr(time.Now().Add(time.Minute)),
	}
	if err := env.st.CreateWorker(context.Background(), wk); err != nil {
		t.Fatal(err)
	}
	env.mgr.Reap(context.Background())
	cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
	if cur.Status != contracts.ActorSuspended || cur.WorkerID != "" {
		t.Fatalf("stale actor not recovered: %+v", cur)
	}
	if len(env.ag.DestroyCalls) != 1 || env.ag.DestroyCalls[0] != "rsb-stale" {
		t.Fatalf("destroy calls = %v", env.ag.DestroyCalls)
	}
	if len(eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorSuspended)) != 1 {
		t.Fatal("missing actor.suspended recovery event")
	}
}

func TestReapSnapshotsGCAndWatermark(t *testing.T) {
	env := newActorTestEnv(t, func(c *Config) {
		c.SnapshotKeep = 1
		c.SnapshotStaleTTL = time.Hour
		c.SnapshotMaxTotalBytes = 100 << 20
	})
	ctx := context.Background()
	old := time.Now().UTC().Add(-3 * time.Hour)
	a := seedActor(t, env, "act_gc", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.Status = contracts.ActorSuspended
		a.LastSnapshotID = "asnap_new"
	})
	mk := func(id, parent string, status string, created time.Time, size int64) store.ActorSnapshot {
		uri, err := env.snap.Put(ctx, "actor-snapshots/tenant_t/actors/"+a.ID+"/"+id+"/manifest.json", []byte("{}"))
		if err != nil {
			t.Fatal(err)
		}
		s := store.ActorSnapshot{
			ID: id, TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID, ParentSnapshotID: parent,
			Fidelity: contracts.FidelityMemory, Status: status, RuntimeClass: contracts.RuntimeClassGVisor,
			ManifestURI: uri, SizeBytes: size, CreatedAt: created, UpdatedAt: created,
		}
		if err := env.st.CreateActorSnapshot(ctx, s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	mk("asnap_old", "", store.SnapshotStatusReady, old, 100)
	mk("asnap_new", "", store.SnapshotStatusReady, old.Add(30*time.Minute), 100)
	asnapCreatingOld := mk("asnap_creating_old", "", store.SnapshotStatusCreating, time.Now().UTC().Add(-20*time.Minute), 0)
	freshCreating := mk("asnap_creating_fresh", "", store.SnapshotStatusCreating, time.Now().UTC().Add(-5*time.Minute), 0)
	ownURI := func(s store.ActorSnapshot) string {
		return strings.TrimPrefix(s.ManifestURI, "file://")
	}
	env.mgr.ReapSnapshots(ctx)
	oldSnap, _ := env.st.GetActorSnapshot(ctx, "tenant_t", "asnap_old")
	if oldSnap.Status != store.SnapshotStatusDeleted {
		t.Fatalf("old snapshot status = %q, want deleted", oldSnap.Status)
	}
	if _, err := os.Stat(ownURI(oldSnap)); !os.IsNotExist(err) {
		t.Fatalf("old snapshot objects should be removed: %v", err)
	}
	newSnap, _ := env.st.GetActorSnapshot(ctx, "tenant_t", "asnap_new")
	if newSnap.Status != store.SnapshotStatusReady {
		t.Fatalf("latest protected snapshot status = %q", newSnap.Status)
	}
	co, _ := env.st.GetActorSnapshot(ctx, "tenant_t", asnapCreatingOld.ID)
	if co.Status != store.SnapshotStatusDeleted {
		t.Fatalf("orphan creating snapshot status = %q, want deleted", co.Status)
	}
	fc, _ := env.st.GetActorSnapshot(ctx, "tenant_t", freshCreating.ID)
	if fc.Status != store.SnapshotStatusCreating {
		t.Fatalf("fresh creating snapshot status = %q, want creating", fc.Status)
	}

	// Watermark eviction of oldest inactive actor snapshot.
	env2 := newActorTestEnv(t, func(c *Config) {
		c.SnapshotKeep = 10
		c.SnapshotStaleTTL = 100 * time.Hour
		c.SnapshotMaxTotalBytes = 150
	})
	aActive := seedActor(t, env2, "act_active", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.Status = contracts.ActorRunning
		a.LastSnapshotID = "asnap_active"
	})
	aIdle := seedActor(t, env2, "act_inactive", contracts.FidelityMemory, contracts.RuntimeClassGVisor, func(a *contracts.Actor) {
		a.Status = contracts.ActorSuspended
	})
	mk2 := func(actorID, id string, size int64) store.ActorSnapshot {
		uri, err := env2.snap.Put(ctx, "actor-snapshots/tenant_t/actors/"+actorID+"/"+id+"/manifest.json", []byte("{}"))
		if err != nil {
			t.Fatal(err)
		}
		s := store.ActorSnapshot{
			ID: id, TenantID: "tenant_t", ActorID: actorID, SessionID: a.SessionID,
			Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
			RuntimeClass: contracts.RuntimeClassGVisor, ManifestURI: uri, SizeBytes: size,
			CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		}
		if err := env2.st.CreateActorSnapshot(ctx, s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	_ = aActive
	mk2(aActive.ID, "asnap_active", 100)
	inactiveSnap := mk2(aIdle.ID, "asnap_inactive", 200)
	env2.mgr.ReapSnapshots(ctx)
	cur, _ := env2.st.GetActorSnapshot(ctx, "tenant_t", inactiveSnap.ID)
	if cur.Status != store.SnapshotStatusDeleted {
		t.Fatalf("watermark should evict inactive snapshot, status=%q", cur.Status)
	}
	actSnap, _ := env2.st.GetActorSnapshot(ctx, "tenant_t", "asnap_active")
	if actSnap.Status != store.SnapshotStatusReady {
		t.Fatalf("protected active snapshot was evicted: %q", actSnap.Status)
	}
}

func timePtr(t time.Time) *time.Time { return &t }
