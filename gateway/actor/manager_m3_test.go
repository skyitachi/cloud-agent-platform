package actor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"gateway/broker"
	"gateway/contracts"
	"gateway/runtime"
	"gateway/snapshot"
	"gateway/store"
)

func m3HolderPools(holderRuntimeClass string) []runtime.PoolSpec {
	return []runtime.PoolSpec{
		{Name: "claude-sandbox-pool-gvisor", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: runtime.ModeNative},
		{Name: "claude-sandbox-pool-kata", RuntimeClass: contracts.RuntimeClassKataQemu, HarnessType: "*", Mode: runtime.ModeNative},
		{Name: "claude-sandbox-pool-holder", RuntimeClass: holderRuntimeClass, HarnessType: "*", Mode: runtime.ModeHolder, SupportsMemorySnapshot: true},
	}
}

func newM3ActorTestEnv(t *testing.T, pools []runtime.PoolSpec, cfgMod func(*Config)) *actorTestEnv {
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
	reg, err := runtime.NewPoolRegistry(pools, runtime.Options{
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

func TestKataMemoryFreshBootAndRestoreWithWildcardHolder(t *testing.T) {
	env := newM3ActorTestEnv(t, m3HolderPools("*"), nil)
	cfg := contracts.SandboxConfig{MemoryLimitMB: 2048}
	a := seedActor(t, env, "act_kata_boot", contracts.FidelityMemory, contracts.RuntimeClassKataQemu, func(a *contracts.Actor) {
		a.RuntimeConfig = cfg
	})
	sess := contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}
	res, err := env.mgr.ResumeForTurn(context.Background(), sess, "turn_1", "ws_1")
	if err != nil {
		t.Fatalf("fresh kata memory boot: %v", err)
	}
	if res.RestoredFidelity != "memory" || !res.NeedsWorkspaceSync || !res.NeedsAgentHomeHydrate || res.HydratedWorkspaceVersion != 0 {
		t.Fatalf("fresh boot result = %+v", res)
	}
	if len(env.ag.BootCalls) != 1 || env.ag.BootCalls[0].RuntimeClass != contracts.RuntimeClassKataQemu {
		t.Fatalf("boot calls = %+v", env.ag.BootCalls)
	}
	if len(env.sb.pools) != 1 || env.sb.pools[0] != "claude-sandbox-pool-holder" {
		t.Fatalf("pools = %v", env.sb.pools)
	}
	w, err := env.st.GetActiveWorkerForActor(context.Background(), "tenant_t", a.ID)
	if err != nil || w.RuntimeClass != contracts.RuntimeClassKataQemu || w.RuntimeMode != store.RuntimeModeHolder {
		t.Fatalf("worker = %+v err=%v", w, err)
	}
	// Suspend via AfterTurn (idle checkpoint) -> snapshot row has pinned kata version.
	env.mgr.AfterTurn(context.Background(), res.Actor, res.Worker, nil, true, 0, 0)
	if len(env.ag.CheckpointCalls) != 1 {
		t.Fatalf("checkpoint calls = %d", len(env.ag.CheckpointCalls))
	}
	cp := env.ag.CheckpointCalls[0]
	if cp.RuntimeClass != contracts.RuntimeClassKataQemu || cp.Fidelity != contracts.FidelityMemory {
		t.Fatalf("checkpoint request = %+v", cp)
	}
	snap, err := env.st.GetActorSnapshot(context.Background(), "tenant_t", cp.SnapshotID)
	if err != nil || snap.Status != store.SnapshotStatusReady || snap.RuntimeClass != contracts.RuntimeClassKataQemu ||
		snap.RuntimeVersion != runtime.KataPinnedRuntimeVersion || snap.ManifestURI == "" {
		t.Fatalf("kata snapshot = %+v err=%v", snap, err)
	}
	// Restore via a fresh resume: workspace version 0 (re-sync), agent-home not hydrated.
	if err := env.st.MarkActorSuspendedWithSnapshot(context.Background(), "tenant_t", a.ID, snap.ID, contracts.FidelityMemory, 3); err != nil {
		t.Fatal(err)
	}
	a2, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
	res2, err := env.mgr.ResumeForTurn(context.Background(), sess, "turn_2", "ws_1")
	if err != nil {
		t.Fatalf("kata memory restore: %v", err)
	}
	_ = a2
	if res2.RestoredFidelity != "memory" || !res2.NeedsWorkspaceSync || res2.NeedsAgentHomeHydrate || res2.HydratedWorkspaceVersion != 0 {
		t.Fatalf("restore result = %+v", res2)
	}
	if len(env.ag.RestoreCalls) != 1 || env.ag.RestoreCalls[0].RuntimeClass != contracts.RuntimeClassKataQemu {
		t.Fatalf("restore calls = %+v", env.ag.RestoreCalls)
	}
	w2, err := env.st.GetActiveWorkerForActor(context.Background(), "tenant_t", a.ID)
	if err != nil || w2.HydratedWorkspaceVersion != 0 || w2.RuntimeClass != contracts.RuntimeClassKataQemu {
		t.Fatalf("restored worker = %+v err=%v", w2, err)
	}
	evs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorResumed)
	found := false
	for _, ev := range evs {
		if eventJSONContains(ev, `"restored_fidelity":"memory"`) && eventJSONContains(ev, `"reused":false`) && eventJSONContains(ev, `"cache_hit":false`) {
			found = true
		}
	}
	if !found {
		t.Fatalf("restored event missing memory/reused=false/cache_hit=false: %+v", evs)
	}
}

func TestKataMemorySupportsMemoryFalseFallsBackToRootfs(t *testing.T) {
	env := newM3ActorTestEnv(t, m3HolderPools("*"), nil)
	env.ag.Info.SupportsMemory = map[string]bool{contracts.RuntimeClassGVisor: true, contracts.RuntimeClassKataQemu: false}
	cfg := contracts.SandboxConfig{MemoryLimitMB: 2048}
	a := seedActor(t, env, "act_kata_nomem", contracts.FidelityMemory, contracts.RuntimeClassKataQemu, func(a *contracts.Actor) {
		a.RuntimeConfig = cfg
	})
	snap := store.ActorSnapshot{
		ID: "asnap_kt", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassKataQemu, RuntimeVersion: runtime.KataPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
		SandboxConfigHash: runtime.SandboxConfigHash(cfg),
		ManifestURI:       "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_kata_nomem/asnap_kt/manifest.json",
	}
	if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	if err := env.st.MarkActorSuspendedWithSnapshot(context.Background(), "tenant_t", a.ID, snap.ID, contracts.FidelityMemory, 2); err != nil {
		t.Fatal(err)
	}
	res, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
	if err != nil {
		t.Fatalf("resume fallback: %v", err)
	}
	if res.RestoredFidelity != "rootfs" || len(env.ag.RestoreCalls) != 0 {
		t.Fatalf("restored=%s restoreCalls=%d", res.RestoredFidelity, len(env.ag.RestoreCalls))
	}
	if len(env.ag.ApplyRootfsDiffCalls) != 1 {
		t.Fatalf("apply calls = %+v", env.ag.ApplyRootfsDiffCalls)
	}
	ap := env.ag.ApplyRootfsDiffCalls[0]
	if ap.RuntimeClass != contracts.RuntimeClassKataQemu || ap.PodUID == "" || ap.Namespace != "default" {
		t.Fatalf("apply request missing kata pod fields: %+v", ap)
	}
	fbs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorRestoreFallback)
	if len(fbs) != 1 || !eventJSONContains(fbs[0], "memory_unsupported") || !eventJSONContains(fbs[0], `"to":"rootfs"`) {
		t.Fatalf("fallback events = %+v", fbs)
	}
}

func TestKataMemoryHardwareProfileMismatchFallbackAndStrict(t *testing.T) {
	t.Run("fallback_to_rootfs", func(t *testing.T) {
		env := newM3ActorTestEnv(t, m3HolderPools("*"), nil)
		env.ag.RestoreErr = runtime.ErrHardwareProfileMismatch
		a := seedActor(t, env, "act_kata_hw", contracts.FidelityMemory, contracts.RuntimeClassKataQemu, nil)
		snap := store.ActorSnapshot{
			ID: "asnap_hw", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
			Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
			RuntimeClass: contracts.RuntimeClassKataQemu, RuntimeVersion: runtime.KataPinnedRuntimeVersion,
			Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
			SandboxConfigHash: runtime.SandboxConfigHash(contracts.SandboxConfig{}),
			ManifestURI:       "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_kata_hw/asnap_hw/manifest.json",
		}
		if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
			t.Fatal(err)
		}
		if err := env.st.MarkActorSuspendedWithSnapshot(context.Background(), "tenant_t", a.ID, snap.ID, contracts.FidelityMemory, 0); err != nil {
			t.Fatal(err)
		}
		res, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
		if err != nil {
			t.Fatalf("fallback: %v", err)
		}
		if res.RestoredFidelity != "rootfs" || len(env.ag.RestoreCalls) != 1 || len(env.ag.ApplyRootfsDiffCalls) != 1 {
			t.Fatalf("res=%+v restoreCalls=%d applyCalls=%d", res, len(env.ag.RestoreCalls), len(env.ag.ApplyRootfsDiffCalls))
		}
		fbs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorRestoreFallback)
		if len(fbs) != 1 || !eventJSONContains(fbs[0], "hardware_profile_mismatch") {
			t.Fatalf("fallback events = %+v", fbs)
		}
	})
	t.Run("allow_fallback_false", func(t *testing.T) {
		env := newM3ActorTestEnv(t, m3HolderPools("*"), nil)
		env.ag.RestoreErr = runtime.ErrHardwareProfileMismatch
		no := false
		cfg := contracts.SandboxConfig{AllowFallback: &no}
		a := seedActor(t, env, "act_kata_hw_strict", contracts.FidelityMemory, contracts.RuntimeClassKataQemu, func(a *contracts.Actor) {
			a.RuntimeConfig = cfg
			a.LastSnapshotID = "asnap_hw_s"
		})
		snap := store.ActorSnapshot{
			ID: "asnap_hw_s", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
			Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
			RuntimeClass: contracts.RuntimeClassKataQemu, RuntimeVersion: runtime.KataPinnedRuntimeVersion,
			Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
			SandboxConfigHash: runtime.SandboxConfigHash(cfg),
			ManifestURI:       "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_kata_hw_strict/asnap_hw_s/manifest.json",
		}
		if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
			t.Fatal(err)
		}
		_, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
		if err == nil || !containsSub(err.Error(), "hardware_profile_mismatch") {
			t.Fatalf("strict err = %v", err)
		}
		if len(env.ag.ApplyRootfsDiffCalls) != 0 {
			t.Fatalf("strict mode must not apply rootfs diff: %+v", env.ag.ApplyRootfsDiffCalls)
		}
		cur, _ := env.st.GetActor(context.Background(), "tenant_t", a.ID)
		if cur.Status != contracts.ActorFailed {
			t.Fatalf("actor status = %s, want failed", cur.Status)
		}
		if _, werr := env.st.GetActiveWorkerForActor(context.Background(), "tenant_t", a.ID); !errors.Is(werr, store.ErrNotFound) {
			t.Fatalf("strict failure left active worker: %v", werr)
		}
		if len(env.ag.DestroyClassCalls) == 0 || env.ag.DestroyClassCalls[len(env.ag.DestroyClassCalls)-1].RuntimeClass != contracts.RuntimeClassKataQemu {
			t.Fatalf("destroy with class missing: %+v", env.ag.DestroyClassCalls)
		}
	})
}

func TestKataMemoryApplyUnsupportedFallsBackToVolumes(t *testing.T) {
	env := newM3ActorTestEnv(t, m3HolderPools("*"), nil)
	env.ag.Info.SupportsMemory = map[string]bool{contracts.RuntimeClassKataQemu: false}
	env.ag.ApplyRootfsDiffErr = errors.New("native kata rootfs not found")
	a := seedActor(t, env, "act_kata_vol", contracts.FidelityMemory, contracts.RuntimeClassKataQemu, nil)
	snap := store.ActorSnapshot{
		ID: "asnap_vol", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassKataQemu, RuntimeVersion: runtime.KataPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
		SandboxConfigHash: runtime.SandboxConfigHash(contracts.SandboxConfig{}),
		ManifestURI:       "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_kata_vol/asnap_vol/manifest.json",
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
		t.Fatalf("restored = %q, want volumes", res.RestoredFidelity)
	}
	fbs := eventsOfKind(t, env.st, "tenant_t", a.SessionID, contracts.EventActorRestoreFallback)
	if len(fbs) != 2 || !eventJSONContains(fbs[1], "rootfs_apply_failed") {
		t.Fatalf("fallback events = %+v", fbs)
	}
}

func TestGvisorMemoryRestoreStillUsesCaptureWorkspaceVersion(t *testing.T) {
	env := newM3ActorTestEnv(t, m3HolderPools("*"), nil)
	a := seedActor(t, env, "act_gv_reg", contracts.FidelityMemory, contracts.RuntimeClassGVisor, nil)
	snap := store.ActorSnapshot{
		ID: "asnap_gv", TenantID: "tenant_t", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: runtime.GVisorPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:test-image", BuildTag: "test-build",
		SandboxConfigHash:         runtime.SandboxConfigHash(contracts.SandboxConfig{}),
		ManifestURI:               "s3://bucket/ccs/actor-snapshots/tenant_t/actors/act_gv_reg/asnap_gv/manifest.json",
		WorkspaceVersionAtCapture: 5,
	}
	if err := env.st.CreateActorSnapshot(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	if err := env.st.MarkActorSuspendedWithSnapshot(context.Background(), "tenant_t", a.ID, snap.ID, contracts.FidelityMemory, 5); err != nil {
		t.Fatal(err)
	}
	res, err := env.mgr.ResumeForTurn(context.Background(), contracts.Session{ID: a.SessionID, TenantID: a.TenantID, AgentID: a.AgentID}, "turn_1", "ws_1")
	if err != nil {
		t.Fatal(err)
	}
	if res.RestoredFidelity != "memory" || res.HydratedWorkspaceVersion != 5 || res.NeedsAgentHomeHydrate {
		t.Fatalf("gvisor restore result = %+v", res)
	}
}

func containsSub(s, sub string) bool {
	return strings.Contains(s, sub)
}
