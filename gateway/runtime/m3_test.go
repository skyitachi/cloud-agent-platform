package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"gateway/contracts"
)

func TestResolveHolderForWildcardAndNativeRejection(t *testing.T) {
	pools := []PoolSpec{
		{Name: "gv", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: ModeNative},
		{Name: "kt", RuntimeClass: contracts.RuntimeClassKataQemu, HarnessType: "*", Mode: ModeNative},
		{Name: "holder-wild", RuntimeClass: "*", HarnessType: "*", Mode: ModeHolder, SupportsMemorySnapshot: true},
	}
	reg, err := NewPoolRegistry(pools, Options{})
	if err != nil {
		t.Fatalf("wildcard holder rejected: %v", err)
	}
	for _, rc := range []string{contracts.RuntimeClassGVisor, contracts.RuntimeClassKataQemu} {
		h, err := reg.ResolveHolderFor(rc)
		if err != nil || h.Name != "holder-wild" || h.RuntimeClass != "*" {
			t.Fatalf("ResolveHolderFor(%s) = %+v err=%v", rc, h, err)
		}
	}
	// Empty holder runtime_class normalizes to wildcard.
	regEmpty, err := NewPoolRegistry([]PoolSpec{
		{Name: "h", RuntimeClass: "", HarnessType: "*", Mode: ModeHolder, SupportsMemorySnapshot: true},
	}, Options{})
	if err != nil {
		t.Fatalf("empty holder class rejected: %v", err)
	}
	if h, err := regEmpty.ResolveHolderFor(contracts.RuntimeClassKataQemu); err != nil || h.Name != "h" {
		t.Fatalf("empty holder resolve = %+v err=%v", h, err)
	}
	// Wildcard on native is rejected.
	if _, err := NewPoolRegistry([]PoolSpec{
		{Name: "bad", RuntimeClass: "*", HarnessType: "*", Mode: ModeNative},
	}, Options{}); err == nil {
		t.Fatal("wildcard native pool should be rejected")
	}
	// Exact holder class takes precedence over wildcard for that class.
	regExact, err := NewPoolRegistry([]PoolSpec{
		{Name: "holder-gv", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: ModeHolder, SupportsMemorySnapshot: true},
		{Name: "holder-wild", RuntimeClass: "*", HarnessType: "*", Mode: ModeHolder, SupportsMemorySnapshot: true},
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if h, _ := regExact.ResolveHolderFor(contracts.RuntimeClassGVisor); h.Name != "holder-gv" {
		t.Fatalf("exact holder not preferred: %+v", h)
	}
	if h, _ := regExact.ResolveHolderFor(contracts.RuntimeClassKataQemu); h.Name != "holder-wild" {
		t.Fatalf("kata should use wildcard: %+v", h)
	}
	// YAML parse with holder wildcard.
	poolFile := t.TempDir() + "/pools.yaml"
	if err := os.WriteFile(poolFile, []byte(`
pools:
  - name: native-gv
    template_name: t
    runtime_class: gvisor
    harness_type: "*"
    mode: native
  - name: holder
    template_name: holder
    runtime_class: "*"
    harness_type: "*"
    mode: holder
    supports_memory_snapshot: true
`), 0o600); err != nil {
		t.Fatal(err)
	}
	regYAML, err := ParseWorkerPools(poolFile, Options{})
	if err != nil {
		t.Fatalf("ParseWorkerPools wildcard holder: %v", err)
	}
	if h, err := regYAML.ResolveHolderFor(contracts.RuntimeClassKataQemu); err != nil || h.Name != "holder" {
		t.Fatalf("parsed wildcard holder = %+v err=%v", h, err)
	}
}

func TestCheckMemorySnapshotCompatKataAndSupportsMemoryFalse(t *testing.T) {
	in := SnapshotCompatInput{
		Status: "ready", Fidelity: contracts.FidelityMemory,
		RuntimeClass: contracts.RuntimeClassKataQemu, RuntimeVersion: KataPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:img", BuildTag: "b1",
		SandboxConfigHash: SandboxConfigHash(contracts.SandboxConfig{MemoryLimitMB: 2048}),
	}
	node := NodeRuntimeInfo{
		NodeName: "fnos", Arch: "amd64",
		RuntimeVersions: map[string]string{
			contracts.RuntimeClassGVisor:   GVisorPinnedRuntimeVersion,
			contracts.RuntimeClassKataQemu: KataPinnedRuntimeVersion,
		},
		RootfsMode:     "host-virtiofs",
		ImageDigest:    "sha256:img",
		BuildTag:       "b1",
		SupportsMemory: map[string]bool{contracts.RuntimeClassGVisor: true, contracts.RuntimeClassKataQemu: true},
	}
	if ok, reason := CheckMemorySnapshotCompat(in, node, contracts.RuntimeClassKataQemu, 0, "", in.SandboxConfigHash); !ok || reason != "" {
		t.Fatalf("valid kata snapshot rejected: %v %q", ok, reason)
	}
	noKata := node
	noKata.SupportsMemory = map[string]bool{contracts.RuntimeClassGVisor: true, contracts.RuntimeClassKataQemu: false}
	if ok, reason := CheckMemorySnapshotCompat(in, noKata, contracts.RuntimeClassKataQemu, 0, "", in.SandboxConfigHash); ok || reason != "memory_unsupported" {
		t.Fatalf("kata unsupported = %v %q", ok, reason)
	}
	noGv := node
	noGv.SupportsMemory = map[string]bool{contracts.RuntimeClassGVisor: false, contracts.RuntimeClassKataQemu: true}
	gv := SnapshotCompatInput{
		Status: "ready", Fidelity: contracts.FidelityMemory,
		RuntimeClass: contracts.RuntimeClassGVisor, RuntimeVersion: GVisorPinnedRuntimeVersion,
		Arch: "amd64", ImageDigest: "sha256:img", BuildTag: "b1", SandboxConfigHash: in.SandboxConfigHash,
	}
	if ok, reason := CheckMemorySnapshotCompat(gv, noGv, contracts.RuntimeClassGVisor, 0, "", gv.SandboxConfigHash); ok || reason != "memory_unsupported" {
		t.Fatalf("gvisor unsupported = %v %q", ok, reason)
	}
	oldRuntime := node
	oldRuntime.RuntimeVersions = map[string]string{
		contracts.RuntimeClassGVisor: GVisorPinnedRuntimeVersion, contracts.RuntimeClassKataQemu: "kata-old",
	}
	if ok, reason := CheckMemorySnapshotCompat(in, oldRuntime, contracts.RuntimeClassKataQemu, 0, "", in.SandboxConfigHash); ok || reason != "runtime_version_mismatch" {
		t.Fatalf("kata version mismatch = %v %q", ok, reason)
	}
}

func TestHTTPNodeAgentClientM3WireAnd409Mapping(t *testing.T) {
	var paths []string
	var lastBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		lastBody = body
		switch r.URL.Path {
		case "/v1/sandboxes/restore":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"hardware_profile_mismatch: field vcpus mismatch","code":"hardware_profile_mismatch"}`))
		case "/v1/sandboxes/destroy":
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/v1/sandboxes/apply-rootfs-diff":
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()
	c := NewHTTPNodeAgentClient(HTTPNodeAgentOptions{BaseURL: srv.URL, Token: "tok"})
	_, err := c.Restore(context.Background(), "node", RestoreRequest{RuntimeSandboxID: "rsb-1", RuntimeClass: contracts.RuntimeClassKataQemu})
	if !errors.Is(err, ErrHardwareProfileMismatch) {
		t.Fatalf("restore 409 err = %v, want ErrHardwareProfileMismatch", err)
	}
	// Wrapped "hardware profile mismatch" phrasing also maps.
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":"hardware profile mismatch: field memory_mb mismatch"}`))
	}))
	defer srv2.Close()
	c2 := NewHTTPNodeAgentClient(HTTPNodeAgentOptions{BaseURL: srv2.URL})
	if _, err := c2.Restore(context.Background(), "node", RestoreRequest{}); !errors.Is(err, ErrHardwareProfileMismatch) {
		t.Fatalf("restore phrased 409 err = %v", err)
	}
	// DestroyWithClass sends optional runtime_class.
	if err := c.DestroyWithClass(context.Background(), "node", "rsb-k", contracts.RuntimeClassKataQemu); err != nil {
		t.Fatalf("DestroyWithClass: %v", err)
	}
	if lastBody["runtime_class"] != contracts.RuntimeClassKataQemu || lastBody["runtime_sandbox_id"] != "rsb-k" {
		t.Fatalf("destroy body = %v", lastBody)
	}
	// ApplyRootfsDiff sends PodUID/Namespace optional fields.
	if err := c.ApplyRootfsDiff(context.Background(), "node", ApplyRootfsDiffRequest{
		RuntimeClass: contracts.RuntimeClassKataQemu, ContainerID: "cid", ManifestURI: "s3://m",
		PodUID: "uid-1", PodName: "pod-1", Namespace: "default",
	}); err != nil {
		t.Fatalf("ApplyRootfsDiff: %v", err)
	}
	if lastBody["pod_uid"] != "uid-1" || lastBody["namespace"] != "default" || lastBody["runtime_class"] != contracts.RuntimeClassKataQemu {
		t.Fatalf("apply body = %v", lastBody)
	}
	foundRestore, foundDestroy, foundApply := false, false, false
	for _, p := range paths {
		switch p {
		case "/v1/sandboxes/restore":
			foundRestore = true
		case "/v1/sandboxes/destroy":
			foundDestroy = true
		case "/v1/sandboxes/apply-rootfs-diff":
			foundApply = true
		}
	}
	if !foundRestore || !foundDestroy || !foundApply {
		t.Fatalf("paths = %v", paths)
	}
	// HTTP client implements both optional interfaces.
	var _ ClassDestroyer = c
	var _ RootfsDiffApplier = c
}

func TestFakeNodeAgentClientM3DefaultsAndDestroyClass(t *testing.T) {
	f := &FakeNodeAgentClient{}
	info, err := f.RuntimeInfo(context.Background(), "node")
	if err != nil || info.RuntimeVersions[contracts.RuntimeClassKataQemu] != KataPinnedRuntimeVersion {
		t.Fatalf("kata version default = %q err=%v", info.RuntimeVersions[contracts.RuntimeClassKataQemu], err)
	}
	if !info.SupportsMemory[contracts.RuntimeClassKataQemu] || !info.SupportsMemory[contracts.RuntimeClassGVisor] {
		t.Fatalf("supports_memory defaults = %+v", info.SupportsMemory)
	}
	if err := f.DestroyWithClass(context.Background(), "node", "rsb-x", contracts.RuntimeClassKataQemu); err != nil {
		t.Fatal(err)
	}
	if len(f.DestroyClassCalls) != 1 || f.DestroyClassCalls[0].RuntimeClass != contracts.RuntimeClassKataQemu {
		t.Fatalf("destroy class calls = %+v", f.DestroyClassCalls)
	}
	// Per-class SupportsMemory override respected.
	f2 := &FakeNodeAgentClient{Info: NodeRuntimeInfo{SupportsMemory: map[string]bool{
		contracts.RuntimeClassGVisor: true, contracts.RuntimeClassKataQemu: false,
	}}}
	info2, _ := f2.RuntimeInfo(context.Background(), "node")
	if info2.SupportsMemory[contracts.RuntimeClassKataQemu] {
		t.Fatalf("override supports_memory ignored: %+v", info2.SupportsMemory)
	}
}
