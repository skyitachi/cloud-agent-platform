package api

import (
	"context"
	"net/http"
	"testing"

	"gateway/contracts"
	"gateway/runtime"
	"gateway/store"
)

func m3ActorPatchPools() []runtime.PoolSpec {
	pools := m1Pools()
	return append(pools, runtime.PoolSpec{
		Name: "claude-sandbox-pool-holder", RuntimeClass: "*",
		HarnessType: "*", Mode: runtime.ModeHolder, SupportsMemorySnapshot: true,
	})
}

func TestPatchActorKataMemoryAllowedAndBidirectionalInvalidation(t *testing.T) {
	srv, st, _ := newActorPatchServer(t, m3ActorPatchPools())
	ctx := context.Background()

	created := createSessionForPatch(t, srv.URL, contracts.CreateSessionRequest{
		AgentID: "agent_1", RuntimeClass: "kata-qemu", Fidelity: "memory", Title: "kata-mem",
	})
	actor, err := st.GetActorBySession(ctx, "tenant_t", created.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if actor.RuntimeClass != contracts.RuntimeClassKataQemu || actor.Fidelity != contracts.FidelityMemory {
		t.Fatalf("created kata memory actor = %+v", actor)
	}

	// Attach a ready gvisor memory snapshot; PATCH to kata must invalidate it.
	snapGV := store.ActorSnapshot{
		ID: "asnap_gv_m3", TenantID: "tenant_t", ActorID: actor.ID, SessionID: actor.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: runtime.GVisorPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:image", BuildTag: "build",
		ManifestURI: "s3://bucket/ccs/actor-snapshots/tenant_t/actors/" + actor.ID + "/asnap_gv_m3/manifest.json",
	}
	if err := st.CreateActorSnapshot(ctx, snapGV); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorSuspendedWithSnapshot(ctx, "tenant_t", actor.ID, snapGV.ID, contracts.FidelityMemory, 1); err != nil {
		t.Fatal(err)
	}
	var out struct {
		Actor                 contracts.Actor `json:"actor"`
		InvalidatedSnapshotID string          `json:"invalidated_snapshot_id"`
	}
	resp := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, map[string]any{
		"runtime_class": "gvisor", "fidelity": "memory",
	}, &out)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH kata->gvisor = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if out.Actor.RuntimeClass != contracts.RuntimeClassGVisor || out.Actor.Fidelity != contracts.FidelityMemory || out.InvalidatedSnapshotID != snapGV.ID {
		t.Fatalf("kata->gvisor PATCH response = %+v", out)
	}
	gotGV, _ := st.GetActorSnapshot(ctx, "tenant_t", snapGV.ID)
	if gotGV.Status != store.SnapshotStatusInvalidated {
		t.Fatalf("gvisor snapshot status = %q, want invalidated", gotGV.Status)
	}

	// Back to kata with a ready kata snapshot; PATCH gvisor->kata invalidates it.
	snapKT := store.ActorSnapshot{
		ID: "asnap_kt_m3", TenantID: "tenant_t", ActorID: actor.ID, SessionID: actor.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: contracts.RuntimeClassKataQemu, RuntimeVersion: runtime.KataPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:image", BuildTag: "build",
		ManifestURI: "s3://bucket/ccs/actor-snapshots/tenant_t/actors/" + actor.ID + "/asnap_kt_m3/manifest.json",
	}
	if err := st.CreateActorSnapshot(ctx, snapKT); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorSuspendedWithSnapshot(ctx, "tenant_t", actor.ID, snapKT.ID, contracts.FidelityMemory, 2); err != nil {
		t.Fatal(err)
	}
	out.InvalidatedSnapshotID = ""
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, map[string]any{
		"runtime_class": "kata-qemu",
	}, &out)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH gvisor->kata = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if out.Actor.RuntimeClass != contracts.RuntimeClassKataQemu || out.Actor.Fidelity != contracts.FidelityMemory || out.InvalidatedSnapshotID != snapKT.ID {
		t.Fatalf("gvisor->kata PATCH response = %+v", out)
	}
	gotKT, _ := st.GetActorSnapshot(ctx, "tenant_t", snapKT.ID)
	if gotKT.Status != store.SnapshotStatusInvalidated {
		t.Fatalf("kata snapshot status = %q, want invalidated", gotKT.Status)
	}
}
