package store

import (
	"context"
	"testing"
	"time"

	"gateway/contracts"
)

func TestMemoryActorRuntimeFieldsAndBackfill(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()
	a := contracts.Actor{
		ID: "act_1", TenantID: "tenant_1", SessionID: "sess_1", AgentID: "agent_1",
		Status: contracts.ActorSuspended, Fidelity: contracts.FidelityRootfs,
		RuntimeClass:  contracts.RuntimeClassGVisor,
		RuntimeConfig: contracts.SandboxConfig{CPULimit: "2", MemoryLimitMB: 1024},
		CreatedAt:     now, UpdatedAt: now,
	}
	if err := m.CreateActor(ctx, a); err != nil {
		t.Fatalf("CreateActor: %v", err)
	}
	got, err := m.GetActor(ctx, "tenant_1", "act_1")
	if err != nil || got.RuntimeClass != "gvisor" || got.RuntimeConfig.CPULimit != "2" || got.RuntimeConfig.MemoryLimitMB != 1024 {
		t.Fatalf("GetActor runtime fields = %+v, %v", got, err)
	}

	// Legacy actor default (empty -> runc) can be backfilled to platform default.
	legacy := contracts.Actor{
		ID: "act_legacy", TenantID: "tenant_1", SessionID: "sess_legacy", AgentID: "agent_1",
		Status: contracts.ActorSuspended, Fidelity: contracts.FidelityRootfs, CreatedAt: now, UpdatedAt: now,
	}
	if err := m.CreateActor(ctx, legacy); err != nil {
		t.Fatalf("CreateActor legacy: %v", err)
	}
	legacyGot, _ := m.GetActor(ctx, "tenant_1", "act_legacy")
	if legacyGot.RuntimeClass != "runc" {
		t.Fatalf("legacy default runtime_class = %q, want runc", legacyGot.RuntimeClass)
	}
	n, err := m.BackfillLegacyActorRuntimeClass(ctx, contracts.RuntimeClassGVisor)
	if err != nil || n != 1 {
		t.Fatalf("Backfill = %d, %v", n, err)
	}
	legacyGot, _ = m.GetActor(ctx, "tenant_1", "act_legacy")
	if legacyGot.RuntimeClass != "gvisor" {
		t.Fatalf("backfilled runtime_class = %q", legacyGot.RuntimeClass)
	}
	got, _ = m.GetActor(ctx, "tenant_1", "act_1")
	if got.RuntimeClass != "gvisor" {
		t.Fatalf("non-legacy actor mutated: %q", got.RuntimeClass)
	}

	// Stale actors by status.
	if err := m.MarkActorSuspended(ctx, "tenant_1", "act_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ListStaleActorsByStatus(ctx, contracts.ActorSuspended, time.Now().UTC().Add(time.Hour)); err != nil {
		t.Fatalf("ListStaleActorsByStatus: %v", err)
	}
}

func TestMemoryWorkerRuntimeFieldsAndHydration(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()
	wk := Worker{
		ID: "wrk_1", TenantID: "tenant_1", Pool: "pool-gvisor", ClaimName: "claim-1",
		Status: WorkerStatusActive, ActorID: "act_1", RuntimeClass: contracts.RuntimeClassGVisor,
		RuntimeVersion: "runsc-test", RuntimeMode: RuntimeModeNative, NodeName: "fnos",
		RuntimeSandboxID: "sb-1", HydratedWorkspaceVersion: 0,
		AssignedAt: &now, ExpiresAt: &now, ClaimExpiresAt: &now, CreatedAt: now, UpdatedAt: now,
	}
	if err := m.CreateWorker(ctx, wk); err != nil {
		t.Fatalf("CreateWorker: %v", err)
	}
	got, err := m.GetWorker(ctx, "tenant_1", "wrk_1")
	if err != nil || got.RuntimeClass != "gvisor" || got.RuntimeMode != "native" || got.NodeName != "fnos" || got.RuntimeSandboxID != "sb-1" {
		t.Fatalf("worker runtime fields = %+v, %v", got, err)
	}
	if err := m.UpdateWorkerHydratedWorkspace(ctx, "tenant_1", "wrk_1", 7); err != nil {
		t.Fatalf("UpdateWorkerHydratedWorkspace: %v", err)
	}
	got, _ = m.GetWorker(ctx, "tenant_1", "wrk_1")
	if got.HydratedWorkspaceVersion != 7 {
		t.Fatalf("hydrated workspace version = %d, want 7", got.HydratedWorkspaceVersion)
	}
	if err := m.UpdateWorkerHydratedWorkspace(ctx, "tenant_1", "missing", 1); err != ErrNotFound {
		t.Fatalf("missing worker update = %v, want ErrNotFound", err)
	}
}

func TestMemoryActorSnapshotsAndGolden(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()
	// Actor + agent for FK-like refs (memory store doesn't enforce FK but golden update needs agent).
	if err := m.CreateAgent(ctx, contracts.Agent{ID: "agent_1", TenantID: "tenant_1", Name: "a", HarnessType: "claude-agent-sdk", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	a := contracts.Actor{ID: "act_1", TenantID: "tenant_1", SessionID: "sess_1", AgentID: "agent_1", Status: contracts.ActorRunning, Fidelity: contracts.FidelityRootfs, RuntimeClass: "gvisor", CreatedAt: now, UpdatedAt: now}
	if err := m.CreateActor(ctx, a); err != nil {
		t.Fatal(err)
	}

	snap := ActorSnapshot{
		ID: "asnap_1", TenantID: "tenant_1", ActorID: "act_1", SessionID: "sess_1",
		Fidelity: contracts.FidelityRootfs, Status: SnapshotStatusCreating,
		RuntimeClass: "gvisor", RuntimeVersion: "runsc-test", Arch: "amd64",
		WorkspaceID: "ws_1", WorkspaceVersionAtCapture: 3, CheckpointVersionAtCapture: 4,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := m.CreateActorSnapshot(ctx, snap); err != nil {
		t.Fatalf("CreateActorSnapshot: %v", err)
	}
	if err := m.UpdateActorSnapshotStatus(ctx, "tenant_1", "asnap_1", SnapshotStatusReady, "s3://b/asnap_1/manifest.json", 1234); err != nil {
		t.Fatalf("UpdateActorSnapshotStatus: %v", err)
	}
	got, err := m.GetActorSnapshot(ctx, "tenant_1", "asnap_1")
	if err != nil || got.Status != SnapshotStatusReady || got.ManifestURI != "s3://b/asnap_1/manifest.json" || got.SizeBytes != 1234 {
		t.Fatalf("GetActorSnapshot = %+v, %v", got, err)
	}
	if err := m.MarkActorSuspendedWithSnapshot(ctx, "tenant_1", "act_1", "asnap_1", contracts.FidelityRootfs, 12); err != nil {
		t.Fatalf("MarkActorSuspendedWithSnapshot: %v", err)
	}
	act, _ := m.GetActor(ctx, "tenant_1", "act_1")
	if act.Status != contracts.ActorSuspended || act.WorkerID != "" || act.LastSnapshotID != "asnap_1" ||
		act.LastSnapshotFidelity != contracts.FidelityRootfs || act.LastWorkspaceVersion != 12 {
		t.Fatalf("actor after snapshot suspend = %+v", act)
	}
	list, err := m.ListActorSnapshots(ctx, "tenant_1", "act_1", 10)
	if err != nil || len(list) != 1 || list[0].ID != "asnap_1" {
		t.Fatalf("ListActorSnapshots = %+v, %v", list, err)
	}

	golden := GoldenSnapshot{
		ID: "gsnap_1", TenantID: "tenant_1", AgentID: "agent_1", Fidelity: contracts.FidelityRootfs,
		Status: SnapshotStatusCreating, RuntimeClass: "gvisor", Arch: "amd64", CreatedAt: now, UpdatedAt: now,
	}
	if err := m.CreateGoldenSnapshot(ctx, golden); err != nil {
		t.Fatalf("CreateGoldenSnapshot: %v", err)
	}
	if err := m.UpdateGoldenSnapshotStatus(ctx, "tenant_1", "gsnap_1", SnapshotStatusReady, "s3://b/g/manifest.json", 99); err != nil {
		t.Fatalf("UpdateGoldenSnapshotStatus: %v", err)
	}
	gg, err := m.GetGoldenSnapshot(ctx, "tenant_1", "gsnap_1")
	if err != nil || gg.Status != SnapshotStatusReady || gg.ManifestURI != "s3://b/g/manifest.json" || gg.SizeBytes != 99 {
		t.Fatalf("GetGoldenSnapshot = %+v, %v", gg, err)
	}
	if err := m.SetAgentGoldenSnapshot(ctx, "tenant_1", "agent_1", "gsnap_1"); err != nil {
		t.Fatalf("SetAgentGoldenSnapshot: %v", err)
	}
	ag, _ := m.GetAgent(ctx, "tenant_1", "agent_1")
	if ag.GoldenSnapshotID != "gsnap_1" {
		t.Fatalf("agent golden snapshot = %q", ag.GoldenSnapshotID)
	}
	if err := m.SetAgentGoldenSnapshot(ctx, "tenant_1", "missing", "gsnap_1"); err != ErrNotFound {
		t.Fatalf("SetAgentGoldenSnapshot missing = %v", err)
	}
}

func TestMemoryListPrunableActorSnapshots(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	base := time.Now().UTC().Add(-2 * time.Hour)
	a := contracts.Actor{ID: "act_1", TenantID: "tenant_1", SessionID: "sess_1", AgentID: "agent_1", Status: contracts.ActorRunning, Fidelity: contracts.FidelityRootfs, RuntimeClass: "gvisor", LastSnapshotID: "s_new", CreatedAt: base, UpdatedAt: base}
	if err := m.CreateActor(ctx, a); err != nil {
		t.Fatal(err)
	}
	mk := func(id string, created time.Time, status, parent string) {
		t.Helper()
		s := ActorSnapshot{
			ID: id, TenantID: "tenant_1", ActorID: "act_1", SessionID: "sess_1",
			ParentSnapshotID: parent, Fidelity: contracts.FidelityRootfs, Status: status,
			RuntimeClass: "gvisor", Arch: "amd64", CreatedAt: created, UpdatedAt: created,
		}
		if err := m.CreateActorSnapshot(ctx, s); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	// s_old is protected by being a parent of s_child; s_old2 is beyond keep=1;
	// s_new is kept (newest ready) and also actor.last_snapshot_id.
	mk("s_old", base, SnapshotStatusReady, "")
	mk("s_old2", base.Add(time.Minute), SnapshotStatusReady, "")
	mk("s_new", base.Add(2*time.Minute), SnapshotStatusReady, "")
	mk("s_child", base.Add(3*time.Minute), SnapshotStatusCreating, "s_old")
	mk("s_fresh_creating", base.Add(4*time.Hour), SnapshotStatusCreating, "")

	prunable, err := m.ListPrunableActorSnapshots(ctx, 1, time.Now().UTC().Add(time.Hour))
	if err != nil {
		t.Fatalf("ListPrunable: %v", err)
	}
	ids := map[string]bool{}
	for _, s := range prunable {
		ids[s.ID] = true
	}
	if ids["s_old"] {
		t.Fatalf("parent-referenced snapshot should be protected: %+v", ids)
	}
	if ids["s_new"] {
		t.Fatalf("newest ready/actor-last snapshot should be kept: %+v", ids)
	}
	if !ids["s_old2"] {
		t.Fatalf("older ready beyond keep should be prunable: %+v", ids)
	}
	if !ids["s_child"] {
		t.Fatalf("stale creating snapshot should be prunable: %+v", ids)
	}
	if ids["s_fresh_creating"] {
		t.Fatalf("fresh creating snapshot should respect staleBefore: %+v", ids)
	}

	// Actor.last_snapshot_id always protects even if older than keep.
	a.LastSnapshotID = "s_old2"
	if err := m.MarkActorSuspendedWithSnapshot(ctx, "tenant_1", "act_1", "s_old2", contracts.FidelityRootfs, 1); err != nil {
		t.Fatal(err)
	}
	prunable, _ = m.ListPrunableActorSnapshots(ctx, 1, time.Now().UTC().Add(time.Hour))
	ids = map[string]bool{}
	for _, s := range prunable {
		ids[s.ID] = true
	}
	if ids["s_old2"] {
		t.Fatalf("actor.last_snapshot_id must be protected: %+v", ids)
	}
}

func TestMemoryUpdateActorRuntimeAndGCListings(t *testing.T) {
	ctx := context.Background()
	m := NewMemory()
	now := time.Now().UTC()
	a := contracts.Actor{
		ID: "act_rt", TenantID: "tenant_1", SessionID: "sess_rt", AgentID: "agent_1",
		Status: contracts.ActorSuspended, Fidelity: contracts.FidelityMemory, RuntimeClass: "gvisor",
		LastSnapshotID: "asnap_rt", LastSnapshotFidelity: contracts.FidelityMemory, LastWorkspaceVersion: 3,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := m.CreateActor(ctx, a); err != nil {
		t.Fatal(err)
	}
	snap := ActorSnapshot{
		ID: "asnap_rt", TenantID: "tenant_1", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: SnapshotStatusReady, RuntimeClass: "gvisor",
		CreatedAt: now, UpdatedAt: now,
	}
	if err := m.CreateActorSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	oldCreate := ActorSnapshot{
		ID: "asnap_creating_old", TenantID: "tenant_1", ActorID: a.ID, SessionID: a.SessionID,
		Fidelity: contracts.FidelityMemory, Status: SnapshotStatusCreating, RuntimeClass: "gvisor",
		CreatedAt: now.Add(-30 * time.Minute), UpdatedAt: now.Add(-30 * time.Minute),
	}
	if err := m.CreateActorSnapshot(ctx, oldCreate); err != nil {
		t.Fatal(err)
	}
	cfg := contracts.SandboxConfig{MemoryLimitMB: 4096}
	if err := m.UpdateActorRuntime(ctx, "tenant_1", a.ID, "kata-qemu", contracts.FidelityRootfs, cfg, true); err != nil {
		t.Fatal(err)
	}
	got, err := m.GetActor(ctx, "tenant_1", a.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.RuntimeClass != "kata-qemu" || got.Fidelity != contracts.FidelityRootfs || got.RuntimeConfig.MemoryLimitMB != 4096 {
		t.Fatalf("updated actor = %+v", got)
	}
	if got.LastSnapshotID != "" || got.LastSnapshotFidelity != "" || got.LastWorkspaceVersion != 0 {
		t.Fatalf("snapshot fields not cleared: %+v", got)
	}
	gs, _ := m.GetActorSnapshot(ctx, "tenant_1", snap.ID)
	if gs.Status != SnapshotStatusInvalidated {
		t.Fatalf("snapshot status = %q, want invalidated", gs.Status)
	}
	creating, err := m.ListCreatingActorSnapshots(ctx, now.Add(-10*time.Minute))
	if err != nil || len(creating) != 1 || creating[0].ID != oldCreate.ID {
		t.Fatalf("creating list = %+v, %v", creating, err)
	}
	all, err := m.ListAllActorSnapshots(ctx)
	if err != nil || len(all) != 2 {
		t.Fatalf("all list = %d, %v", len(all), err)
	}
	// invalidateSnapshot=false keeps pointer and snapshot status.
	if err := m.MarkActorSuspendedWithSnapshot(ctx, "tenant_1", a.ID, snap.ID, contracts.FidelityMemory, 2); err != nil {
		t.Fatal(err)
	}
	if err := m.UpdateActorRuntime(ctx, "tenant_1", a.ID, "gvisor", contracts.FidelityRootfs, cfg, false); err != nil {
		t.Fatal(err)
	}
	got, _ = m.GetActor(ctx, "tenant_1", a.ID)
	if got.LastSnapshotID != snap.ID || got.RuntimeClass != "gvisor" {
		t.Fatalf("non-invalidating update changed snapshot: %+v", got)
	}
}
