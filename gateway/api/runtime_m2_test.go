package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/runtime"
	"gateway/store"
	"gateway/workspace"
)

func actorPatchPools(withHolder bool) []runtime.PoolSpec {
	pools := m1Pools()
	if withHolder {
		pools = append(pools, runtime.PoolSpec{
			Name: "claude-sandbox-pool-holder", RuntimeClass: contracts.RuntimeClassGVisor,
			HarnessType: "*", Mode: runtime.ModeHolder, SupportsMemorySnapshot: true,
		})
	}
	return pools
}

func newActorPatchServer(t *testing.T, pools []runtime.PoolSpec) (*httptest.Server, store.Store, *directory.Memory) {
	t.Helper()
	st := store.NewMemory()
	br := broker.NewMemory()
	wsStore, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := directory.NewMemory()
	reg, err := runtime.NewPoolRegistry(pools, runtime.Options{
		DefaultRuntimeClass: "gvisor", DefaultFidelity: "rootfs", AllowRunc: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	api := New(st, br)
	api.Workspaces = wsStore
	api.Directory = dir
	api.Pools = reg
	api.DefaultRuntimeClass = reg.DefaultRuntimeClass()
	api.DefaultFidelity = reg.DefaultFidelity()
	api.AllowRunc = reg.AllowRunc()
	api.Harness = "claude-agent-sdk"
	authr, err := auth.NewStaticAPIKeys([]auth.KeyEntry{
		{Key: testKey, TenantID: "tenant_t", UserID: "user_owner", Role: "owner"},
		{Key: "editor-key", TenantID: "tenant_t", UserID: "user_editor", Role: "editor"},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Middleware(authr)(api.TenantMiddleware(api.Handler()))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, st, dir
}

func createSessionForPatch(t *testing.T, base string, req contracts.CreateSessionRequest) contracts.CreateSessionResponse {
	t.Helper()
	var out contracts.CreateSessionResponse
	resp := doJSON(t, http.MethodPost, base+"/v1/sessions", testKey, req, &out)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	return out
}

func TestPatchActorAuthValidationAndActiveTurnGuard(t *testing.T) {
	srv, st, _ := newActorPatchServer(t, actorPatchPools(true))
	ctx := context.Background()
	created := createSessionForPatch(t, srv.URL, contracts.CreateSessionRequest{AgentID: "agent_1", Fidelity: "memory", Title: "p"})
	actor, err := st.GetActorBySession(ctx, "tenant_t", created.SessionID)
	if err != nil {
		t.Fatal(err)
	}

	// Non-owner session member (tenant editor, not session creator) => 403.
	resp := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", "editor-key", map[string]any{"runtime_class": "kata-qemu"}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("editor PATCH = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()

	// Validation failures => 400 without mutating.
	for _, body := range []map[string]any{
		{"runtime_class": "bogus"},
		{"runtime_class": "runc"},
		{"fidelity": "bogus"},
		{"runtime_config": map[string]any{"memory_limit_mb": -1}},
		{"runtime_config": map[string]any{"pool_override": "nope"}},
	} {
		r := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, body, nil)
		if r.StatusCode != http.StatusBadRequest {
			t.Fatalf("PATCH %v = %d, want 400", body, r.StatusCode)
		}
		r.Body.Close()
	}
	cur, _ := st.GetActor(ctx, "tenant_t", actor.ID)
	if cur.RuntimeClass != "gvisor" || cur.Fidelity != "memory" {
		t.Fatalf("invalid PATCH mutated actor: %+v", cur)
	}

	// Actively running turn (running without idle marker) => 409.
	if err := st.UpdateActorState(ctx, "tenant_t", actor.ID, contracts.ActorRunning, "wrk_1", actor.WorkspaceID, nil, nil); err != nil {
		t.Fatal(err)
	}
	r := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, map[string]any{"runtime_class": "kata-qemu"}, nil)
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("active-turn PATCH = %d, want 409", r.StatusCode)
	}
	r.Body.Close()

	// Transient states => 409.
	for _, status := range []contracts.ActorStatus{contracts.ActorResuming, contracts.ActorSuspending} {
		if err := st.UpdateActorState(ctx, "tenant_t", actor.ID, status, "wrk_1", actor.WorkspaceID, nil, nil); err != nil {
			t.Fatal(err)
		}
		r := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, map[string]any{"runtime_class": "kata-qemu"}, nil)
		if r.StatusCode != http.StatusConflict {
			t.Fatalf("%s PATCH = %d, want 409", status, r.StatusCode)
		}
		r.Body.Close()
	}
}

func TestPatchActorInvalidatesSnapshotAuditsAndIsolates(t *testing.T) {
	srv, st, dir := newActorPatchServer(t, actorPatchPools(true))
	ctx := context.Background()
	// Create a second session/actor to prove isolation, and an Agent we must not mutate.
	unrelated := createSessionForPatch(t, srv.URL, contracts.CreateSessionRequest{AgentID: "agent_1", Title: "unrelated"})
	unrelatedActor, _ := st.GetActorBySession(ctx, "tenant_t", unrelated.SessionID)
	if err := dir.CreateAgent(ctx, contracts.Agent{
		ID: "agent_x", TenantID: "tenant_t", Name: "agent x", HarnessType: "claude-agent-sdk",
		RuntimeClass: "gvisor", DefaultFidelity: "memory", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	target := createSessionForPatch(t, srv.URL, contracts.CreateSessionRequest{AgentID: "agent_x", Fidelity: "memory", Title: "target"})
	actor, _ := st.GetActorBySession(ctx, "tenant_t", target.SessionID)
	cfgHash := runtime.SandboxConfigHash(actor.RuntimeConfig)
	snap := store.ActorSnapshot{
		ID: "asnap_live", TenantID: "tenant_t", ActorID: actor.ID, SessionID: actor.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: "gvisor", RuntimeVersion: runtime.GVisorPinnedRuntimeVersion, Arch: "amd64",
		ImageDigest: "sha256:image", BuildTag: "build", SandboxConfigHash: cfgHash,
		ManifestURI: "s3://bucket/ccs/actor-snapshots/tenant_t/actors/" + actor.ID + "/asnap_live/manifest.json",
	}
	if err := st.CreateActorSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorSuspendedWithSnapshot(ctx, "tenant_t", actor.ID, snap.ID, contracts.FidelityMemory, 4); err != nil {
		t.Fatal(err)
	}
	// Make the actor warm idle with a worker; the store-only API fallback
	// must suspend/release it before applying the runtime change.
	if err := st.UpdateActorState(ctx, "tenant_t", actor.ID, contracts.ActorRunning, "wrk_warm", actor.WorkspaceID, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorIdle(ctx, "tenant_t", actor.ID, "wrk_warm", actor.WorkspaceID, time.Now().UTC().Add(-5*time.Second)); err != nil {
		t.Fatal(err)
	}

	var out struct {
		Actor                 contracts.Actor `json:"actor"`
		InvalidatedSnapshotID string          `json:"invalidated_snapshot_id"`
	}
	resp := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+target.SessionID+"/actor", testKey, map[string]any{
		"runtime_class": "kata-qemu",
		"fidelity":      "rootfs",
	}, &out)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if out.Actor.RuntimeClass != "kata-qemu" || out.Actor.Fidelity != "rootfs" || out.InvalidatedSnapshotID != snap.ID {
		t.Fatalf("PATCH response = %+v", out)
	}
	if out.Actor.LastSnapshotID != "" || out.Actor.LastSnapshotFidelity != "" {
		t.Fatalf("snapshot pointer not cleared: %+v", out.Actor)
	}
	if out.Actor.Status != contracts.ActorSuspended {
		t.Fatalf("warm idle actor should be suspended, status=%s", out.Actor.Status)
	}
	gotSnap, _ := st.GetActorSnapshot(ctx, "tenant_t", snap.ID)
	if gotSnap.Status != store.SnapshotStatusInvalidated {
		t.Fatalf("superseded snapshot status = %q, want invalidated", gotSnap.Status)
	}
	// Audit entry.
	entries, err := st.ListAudit(ctx, "tenant_t", 50)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range entries {
		if e.Action == "actor.update" && e.Target == actor.ID {
			found = true
			if !strings.Contains(e.Detail, "invalidated_snapshot_id") || !strings.Contains(e.Detail, snap.ID) ||
				!strings.Contains(e.Detail, `"before"`) || !strings.Contains(e.Detail, `"after"`) {
				t.Fatalf("audit detail incomplete: %s", e.Detail)
			}
			var d map[string]any
			if err := json.Unmarshal([]byte(e.Detail), &d); err != nil {
				t.Fatal(err)
			}
			before, _ := d["before"].(map[string]any)
			if before["runtime_class"] != "gvisor" {
				t.Fatalf("audit before = %v", before)
			}
		}
	}
	if !found {
		t.Fatalf("actor.update audit entry not found: %+v", entries)
	}
	// Isolation: unrelated actor and parent Agent untouched.
	curUnrelated, _ := st.GetActor(ctx, "tenant_t", unrelatedActor.ID)
	if curUnrelated.RuntimeClass != unrelatedActor.RuntimeClass || curUnrelated.Fidelity != unrelatedActor.Fidelity || curUnrelated.LastSnapshotID != "" {
		t.Fatalf("unrelated actor mutated: %+v", curUnrelated)
	}
	ag, err := dir.GetAgent(ctx, "tenant_t", "agent_x")
	if err != nil || ag.RuntimeClass != "gvisor" || ag.DefaultFidelity != "memory" {
		t.Fatalf("parent agent mutated: %+v err=%v", ag, err)
	}
}

func TestPatchActorMemoryRejectedWithoutHolderPool(t *testing.T) {
	srv, _, _ := newActorPatchServer(t, actorPatchPools(false))
	created := createSessionForPatch(t, srv.URL, contracts.CreateSessionRequest{AgentID: "agent_1", Title: "no-holder"})
	resp := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, map[string]any{"fidelity": "memory"}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("memory without holder PATCH = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestPatchActorConfigChangeInvalidatesSnapshot(t *testing.T) {
	srv, st, _ := newActorPatchServer(t, actorPatchPools(true))
	ctx := context.Background()
	created := createSessionForPatch(t, srv.URL, contracts.CreateSessionRequest{AgentID: "agent_1", Fidelity: "memory", Title: "cfg"})
	actor, _ := st.GetActorBySession(ctx, "tenant_t", created.SessionID)
	snap := store.ActorSnapshot{
		ID: "asnap_cfg", TenantID: "tenant_t", ActorID: actor.ID, SessionID: actor.SessionID,
		Fidelity: contracts.FidelityMemory, Status: store.SnapshotStatusReady,
		RuntimeClass: "gvisor", RuntimeVersion: runtime.GVisorPinnedRuntimeVersion, Arch: "amd64",
		ImageDigest: "sha256:image", BuildTag: "build",
		ManifestURI: "s3://bucket/x/manifest.json",
	}
	if err := st.CreateActorSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorSuspendedWithSnapshot(ctx, "tenant_t", actor.ID, snap.ID, contracts.FidelityMemory, 1); err != nil {
		t.Fatal(err)
	}
	var out struct {
		InvalidatedSnapshotID string `json:"invalidated_snapshot_id"`
	}
	resp := doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, map[string]any{
		"runtime_config": map[string]any{"memory_limit_mb": 2048},
	}, &out)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("config PATCH = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if out.InvalidatedSnapshotID != snap.ID {
		t.Fatalf("invalidated snapshot = %q, want %q", out.InvalidatedSnapshotID, snap.ID)
	}
	got, _ := st.GetActorSnapshot(ctx, "tenant_t", snap.ID)
	if got.Status != store.SnapshotStatusInvalidated {
		t.Fatalf("snapshot status = %q, want invalidated", got.Status)
	}
}
