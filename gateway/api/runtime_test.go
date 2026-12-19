package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/runtime"
	"gateway/store"
	"gateway/workspace"
)

func newRuntimeTestServer(t *testing.T, opts runtime.Options, pools []runtime.PoolSpec) (*httptest.Server, store.Store, *directory.Memory, *API) {
	t.Helper()
	st := store.NewMemory()
	br := broker.NewMemory()
	wsStore, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := directory.NewMemory()
	reg, err := runtime.NewPoolRegistry(pools, opts)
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
	authr, err := auth.NewStaticAPIKeys([]auth.KeyEntry{{
		Key: testKey, TenantID: "tenant_t", UserID: "user_t", Role: "owner",
	}})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Middleware(authr)(api.TenantMiddleware(api.Handler()))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, st, dir, api
}

func m1Pools() []runtime.PoolSpec {
	return []runtime.PoolSpec{
		{Name: "claude-sandbox-pool-gvisor", TemplateName: "claude-sandbox-template-gvisor", Namespace: "default", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: runtime.ModeNative},
		{Name: "claude-sandbox-pool-kata", TemplateName: "claude-sandbox-template-kata", Namespace: "default", RuntimeClass: contracts.RuntimeClassKataQemu, HarnessType: "*", Mode: runtime.ModeNative},
	}
}

func TestAgentRuntimeValidationAndFields(t *testing.T) {
	srv, _, _, _ := newRuntimeTestServer(t, runtime.Options{DefaultRuntimeClass: "gvisor", DefaultFidelity: "rootfs", AllowRunc: false}, m1Pools())

	// Valid create with runtime/fidelity/sandbox config.
	var created struct {
		Agent contracts.Agent `json:"agent"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/agents", testKey, map[string]any{
		"name":             "Kata Agent",
		"harness_type":     "claude-agent-sdk",
		"runtime_class":    "kata-qemu",
		"default_fidelity": "volumes",
		"sandbox_config": map[string]any{
			"cpu_limit": "2", "memory_limit_mb": 1024,
			"idle_ttl_seconds": 60, "allow_fallback": true,
		},
	}, &created)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create valid agent = %d body=%+v", resp.StatusCode, created)
	}
	resp.Body.Close()
	if created.Agent.RuntimeClass != "kata-qemu" || created.Agent.DefaultFidelity != "volumes" ||
		created.Agent.SandboxConfig.CPULimit != "2" || created.Agent.SandboxConfig.MemoryLimitMB != 1024 ||
		created.Agent.SandboxConfig.IdleTTLSeconds == nil || *created.Agent.SandboxConfig.IdleTTLSeconds != 60 {
		t.Fatalf("created agent fields = %+v", created.Agent)
	}

	// Invalid runtime class / fidelity / runc / pool override / bad config.
	badCreates := []map[string]any{
		{"name": "bad runtime", "runtime_class": "firecracker"},
		{"name": "runc disabled", "runtime_class": "runc"},
		{"name": "memory unavailable", "default_fidelity": "memory"},
		{"name": "bad fidelity", "default_fidelity": "bogus"},
		{"name": "unknown pool", "runtime_class": "gvisor", "sandbox_config": map[string]any{"pool_override": "nope"}},
		{"name": "pool mismatch", "runtime_class": "gvisor", "sandbox_config": map[string]any{"pool_override": "claude-sandbox-pool-kata"}},
		{"name": "negative memory", "sandbox_config": map[string]any{"memory_limit_mb": -1}},
		{"name": "bad cpu", "sandbox_config": map[string]any{"cpu_limit": "abc"}},
	}
	for _, body := range badCreates {
		r := doJSON(t, http.MethodPost, srv.URL+"/v1/agents", testKey, body, nil)
		if r.StatusCode != http.StatusBadRequest {
			r.Body.Close()
			t.Fatalf("create %q = %d, want 400", body["name"], r.StatusCode)
		}
		r.Body.Close()
	}

	// PATCH updates runtime/fidelity and rejects invalid values without mutating.
	var updated struct {
		Agent contracts.Agent `json:"agent"`
	}
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/agents/agent_1", testKey, map[string]any{
		"runtime_class": "kata-qemu", "default_fidelity": "rootfs",
	}, &updated)
	if resp.StatusCode != http.StatusOK || updated.Agent.RuntimeClass != "kata-qemu" || updated.Agent.DefaultFidelity != "rootfs" {
		t.Fatalf("patch agent = %d %+v", resp.StatusCode, updated)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/agents/agent_1", testKey, map[string]any{"runtime_class": "nope"}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("patch invalid = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestAgentRuncAllowedWithPool(t *testing.T) {
	pools := append(m1Pools(), runtime.PoolSpec{
		Name: "claude-sandbox-pool-runc", RuntimeClass: contracts.RuntimeClassRunc, HarnessType: "*", Mode: runtime.ModeNative,
	})
	srv, _, _, _ := newRuntimeTestServer(t, runtime.Options{DefaultRuntimeClass: "runc", AllowRunc: true}, pools)
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/agents", testKey, map[string]any{
		"name": "Dev Runc", "runtime_class": "runc",
	}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("runc agent with allow-runc = %d, want 201", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestSessionRuntimeResolutionAndFork(t *testing.T) {
	srv, st, _, _ := newRuntimeTestServer(t, runtime.Options{DefaultRuntimeClass: "gvisor", DefaultFidelity: "rootfs", AllowRunc: false}, m1Pools())

	// Agent has empty runtime/fidelity -> resolves platform default gvisor/rootfs.
	var created contracts.CreateSessionResponse
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey, contracts.CreateSessionRequest{AgentID: "agent_1", Title: "default"}, &created)
	if resp.StatusCode != http.StatusCreated || created.RuntimeClass != "gvisor" || created.Fidelity != "rootfs" {
		t.Fatalf("default session = %d %+v", resp.StatusCode, created)
	}
	resp.Body.Close()
	actor, err := st.GetActorBySession(context.Background(), "tenant_t", created.SessionID)
	if err != nil || actor.RuntimeClass != "gvisor" || actor.Fidelity != "rootfs" {
		t.Fatalf("actor = %+v, %v", actor, err)
	}

	// Agent-level selection.
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/agents/agent_1", testKey, map[string]any{
		"runtime_class": "kata-qemu", "default_fidelity": "volumes",
	}, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch agent = %d", resp.StatusCode)
	}
	resp.Body.Close()
	var agentSess contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey, contracts.CreateSessionRequest{AgentID: "agent_1", Title: "agent default"}, &agentSess)
	if resp.StatusCode != http.StatusCreated || agentSess.RuntimeClass != "kata-qemu" || agentSess.Fidelity != "volumes" {
		t.Fatalf("agent-default session = %d %+v", resp.StatusCode, agentSess)
	}
	resp.Body.Close()

	// Request override beats Agent.
	var overrideSess contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey, contracts.CreateSessionRequest{
		AgentID: "agent_1", Title: "override", RuntimeClass: "gvisor", Fidelity: "rootfs",
	}, &overrideSess)
	if resp.StatusCode != http.StatusCreated || overrideSess.RuntimeClass != "gvisor" || overrideSess.Fidelity != "rootfs" {
		t.Fatalf("override session = %d %+v", resp.StatusCode, overrideSess)
	}
	resp.Body.Close()

	// Rejections.
	for _, req := range []contracts.CreateSessionRequest{
		{AgentID: "agent_1", RuntimeClass: "runc"},
		{AgentID: "agent_1", RuntimeClass: "bogus"},
		{AgentID: "agent_1", Fidelity: "memory"},
		{AgentID: "agent_1", Fidelity: "bogus"},
	} {
		r := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey, req, nil)
		if r.StatusCode != http.StatusBadRequest {
			r.Body.Close()
			t.Fatalf("create session %+v = %d, want 400", req, r.StatusCode)
		}
		r.Body.Close()
	}

	// GET includes actor runtime fields.
	var got struct {
		Actor *contracts.Actor `json:"actor"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+agentSess.SessionID, testKey, nil, &got)
	if resp.StatusCode != http.StatusOK || got.Actor == nil || got.Actor.RuntimeClass != "kata-qemu" || got.Actor.Fidelity != "volumes" {
		t.Fatalf("get session actor = %d %+v", resp.StatusCode, got.Actor)
	}
	resp.Body.Close()

}

func TestSessionForkInheritsRuntimeFields(t *testing.T) {
	srv, st, _, _ := newRuntimeTestServer(t, runtime.Options{DefaultRuntimeClass: "gvisor", DefaultFidelity: "rootfs"}, m1Pools())
	// Create a source session with kata-qemu/volumes override.
	var src contracts.CreateSessionResponse
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey, contracts.CreateSessionRequest{
		AgentID: "agent_1", Title: "src", RuntimeClass: "kata-qemu", Fidelity: "volumes",
	}, &src)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create src = %d", resp.StatusCode)
	}
	resp.Body.Close()
	var forked struct {
		SessionID    string `json:"session_id"`
		ActorID      string `json:"actor_id"`
		RuntimeClass string `json:"runtime_class"`
		Fidelity     string `json:"fidelity"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+src.SessionID+"/fork", testKey, map[string]any{}, &forked)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("fork = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if forked.SessionID == "" || forked.ActorID == "" || forked.RuntimeClass != "kata-qemu" || forked.Fidelity != "volumes" {
		t.Fatalf("fork response = %+v", forked)
	}
	actor, err := st.GetActorBySession(context.Background(), "tenant_t", forked.SessionID)
	if err != nil || actor.ID != forked.ActorID || actor.RuntimeClass != "kata-qemu" || actor.Fidelity != "volumes" {
		t.Fatalf("fork actor = %+v, %v", actor, err)
	}
}
