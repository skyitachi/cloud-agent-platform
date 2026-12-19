package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeDriver struct {
	class      string
	info       DriverInfo
	probeErr   error
	bootErr    error
	cpErr      error
	restoreErr error
	destroyErr error
	applyErr   error

	mu        sync.Mutex
	destroyed []string
	boots     []BootFreshRequest
	applies   []ApplyRootfsDiffRequest
}

func (f *fakeDriver) Class() string { return f.class }
func (f *fakeDriver) ProbeInfo(context.Context) (DriverInfo, error) {
	if f.probeErr != nil {
		return DriverInfo{}, f.probeErr
	}
	return f.info, nil
}
func (f *fakeDriver) BootFresh(_ context.Context, req BootFreshRequest) (SandboxResult, error) {
	f.mu.Lock()
	f.boots = append(f.boots, req)
	f.mu.Unlock()
	if f.bootErr != nil {
		return SandboxResult{}, f.bootErr
	}
	return SandboxResult{RuntimeSandboxID: req.RuntimeSandboxID, RuntimeClass: f.class}, nil
}
func (f *fakeDriver) Checkpoint(_ context.Context, req CheckpointRequest) (SandboxResult, error) {
	if f.cpErr != nil {
		return SandboxResult{}, f.cpErr
	}
	return SandboxResult{RuntimeSandboxID: req.RuntimeSandboxID, RuntimeClass: f.class}, nil
}
func (f *fakeDriver) Restore(_ context.Context, req RestoreRequest) (SandboxResult, error) {
	if f.restoreErr != nil {
		return SandboxResult{}, f.restoreErr
	}
	return SandboxResult{RuntimeSandboxID: req.RuntimeSandboxID, RuntimeClass: f.class}, nil
}
func (f *fakeDriver) Destroy(_ context.Context, id string) error {
	f.mu.Lock()
	f.destroyed = append(f.destroyed, id)
	f.mu.Unlock()
	return f.destroyErr
}
func (f *fakeDriver) ApplyRootfsDiff(_ context.Context, req ApplyRootfsDiffRequest) error {
	f.mu.Lock()
	f.applies = append(f.applies, req)
	f.mu.Unlock()
	return f.applyErr
}

type fakeReconciler struct {
	*fakeDriver
	report ReconcileReport
	err    error
	prot   *ProtectedResources
}

func (f *fakeReconciler) ReconcileState(context.Context, ReconcileOptions) (ReconcileReport, error) {
	return f.report, f.err
}
func (f *fakeReconciler) SweepOrphans(_ context.Context, protected ProtectedResources, _ *ReconcileReport) {
	cp := protected
	f.prot = &cp
}

func newTestAgent(t *testing.T, drivers ...Driver) *Agent {
	t.Helper()
	m := map[string]Driver{}
	for _, d := range drivers {
		m[d.Class()] = d
	}
	cfg := Config{Token: "tok", NodeName: "node-1", WorkDir: t.TempDir(), CgroupRoot: t.TempDir(), NetnsDir: t.TempDir()}
	return &Agent{cfg: cfg, drivers: m, stateStore: NewStateStore(filepath.Join(cfg.WorkDir, ".state", "sandboxes.json"))}
}

func TestProbeAllMergesRuntimeInfoAndSupportsMemory(t *testing.T) {
	gv := &fakeDriver{class: GVisorRuntimeClass, info: DriverInfo{
		RuntimeClass: GVisorRuntimeClass, RuntimeVersion: "runsc-test", RootfsMode: GVisorRootfsMode,
		ImageDigest: "sha256:img", BuildTag: "tag", SupportsMemory: true,
	}}
	kt := &fakeDriver{class: KataRuntimeClass, info: DriverInfo{
		RuntimeClass: KataRuntimeClass, RuntimeVersion: KataRuntimeVersion, RootfsMode: KataRootfsApplyMode,
		SupportsMemory: true,
	}}
	a := newTestAgent(t, gv, kt)
	info := a.probeAll(context.Background())
	if info.NodeName != "node-1" || info.Arch == "" {
		t.Fatalf("info = %+v", info)
	}
	if info.RuntimeVersions[GVisorRuntimeClass] != "runsc-test" || info.RuntimeVersions[KataRuntimeClass] != KataRuntimeVersion {
		t.Fatalf("versions = %+v", info.RuntimeVersions)
	}
	if !info.SupportsMemory[GVisorRuntimeClass] || !info.SupportsMemory[KataRuntimeClass] {
		t.Fatalf("supports_memory = %+v", info.SupportsMemory)
	}
	if info.RootfsMode != GVisorRootfsMode || info.ImageDigest != "sha256:img" || info.BuildTag != "tag" {
		t.Fatalf("rootfs/digest/build = %+v", info)
	}

	// Driver present but Prerequisites unavailable => supports_memory false.
	kt2 := &fakeDriver{class: KataRuntimeClass, info: DriverInfo{RuntimeClass: KataRuntimeClass, SupportsMemory: false}}
	a2 := newTestAgent(t, gv, kt2)
	info2 := a2.probeAll(context.Background())
	if info2.SupportsMemory[KataRuntimeClass] {
		t.Fatalf("kata supports_memory should be false: %+v", info2.SupportsMemory)
	}
	// Driver absent => kata key explicitly false.
	a3 := newTestAgent(t, gv)
	info3 := a3.probeAll(context.Background())
	if v, ok := info3.SupportsMemory[KataRuntimeClass]; !ok || v {
		t.Fatalf("missing kata supports_memory = %v %v", v, ok)
	}
}

func TestDriverForAndClassForSandbox(t *testing.T) {
	gv := &fakeDriver{class: GVisorRuntimeClass}
	kt := &fakeDriver{class: KataRuntimeClass}
	a := newTestAgent(t, gv, kt)
	if d, err := a.driverFor(""); err != nil || d.Class() != GVisorRuntimeClass {
		t.Fatalf("default driver = %v err=%v", d, err)
	}
	if d, err := a.driverFor(KataRuntimeClass); err != nil || d.Class() != KataRuntimeClass {
		t.Fatalf("kata driver = %v err=%v", d, err)
	}
	if _, err := a.driverFor("bogus"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("bogus driver err = %v", err)
	}
	if err := a.stateStore.Upsert(&SandboxRecord{RuntimeSandboxID: "rsb-k", RuntimeClass: KataRuntimeClass}); err != nil {
		t.Fatal(err)
	}
	if got := a.classForSandbox("rsb-k", ""); got != KataRuntimeClass {
		t.Fatalf("state class = %q", got)
	}
	if got := a.classForSandbox("rsb-k", GVisorRuntimeClass); got != GVisorRuntimeClass {
		t.Fatalf("hint should win, got %q", got)
	}
	if got := a.classForSandbox("rsb-missing", ""); got != "" {
		t.Fatalf("unknown class = %q", got)
	}
}

func TestWriteDriverErrMappings(t *testing.T) {
	cases := []struct {
		err  error
		code int
		ec   string
	}{
		{fmt.Errorf("wrap: %w", ErrHardwareProfileMismatch), http.StatusConflict, "hardware_profile_mismatch"},
		{fmt.Errorf("wrap: %w", ErrUnsupported), http.StatusNotImplemented, "unsupported"},
		{fmt.Errorf("wrap: %w", ErrCorruptSnapshot), http.StatusUnprocessableEntity, "snapshot_corrupt"},
		{fmt.Errorf("wrap: %w", ErrSnapshotNotFound), http.StatusNotFound, "snapshot_not_found"},
		{errors.New("boom"), http.StatusInternalServerError, ""},
	}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		writeDriverErr(rec, tc.err)
		if rec.Code != tc.code {
			t.Fatalf("%v => status %d want %d", tc.err, rec.Code, tc.code)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if tc.ec != "" && body["code"] != tc.ec {
			t.Fatalf("%v => body %v, want code %q", tc.err, body, tc.ec)
		}
	}
}

func TestHandlerRoutesByRuntimeClassAndInfo(t *testing.T) {
	gv := &fakeDriver{class: GVisorRuntimeClass, info: DriverInfo{RuntimeClass: GVisorRuntimeClass, RuntimeVersion: "gv", SupportsMemory: true, RootfsMode: GVisorRootfsMode}}
	kt := &fakeDriver{class: KataRuntimeClass, info: DriverInfo{RuntimeClass: KataRuntimeClass, RuntimeVersion: "kt", SupportsMemory: true}, applyErr: ErrHardwareProfileMismatch}
	a := newTestAgent(t, gv, kt)
	h := a.handler()
	do := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	rec := do(http.MethodGet, "/v1/runtime/info", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"kata-qemu":true`) || !strings.Contains(rec.Body.String(), `"gvisor":true`) {
		t.Fatalf("info response = %d %s", rec.Code, rec.Body.String())
	}
	rec = do(http.MethodPost, "/v1/sandboxes/boot", `{"runtime_sandbox_id":"rsb-1","runtime_class":"bogus"}`)
	if rec.Code != http.StatusNotImplemented || !strings.Contains(rec.Body.String(), `"unsupported"`) {
		t.Fatalf("bogus boot = %d %s", rec.Code, rec.Body.String())
	}
	rec = do(http.MethodPost, "/v1/sandboxes/boot", `{"runtime_sandbox_id":"rsb-k","runtime_class":"kata-qemu"}`)
	if rec.Code != http.StatusOK || len(kt.boots) != 1 || len(gv.boots) != 0 {
		t.Fatalf("kata boot = %d kt=%d gv=%d", rec.Code, len(kt.boots), len(gv.boots))
	}
	rec = do(http.MethodPost, "/v1/sandboxes/destroy", `{"runtime_sandbox_id":"rsb-k","runtime_class":"kata-qemu"}`)
	if rec.Code != http.StatusOK || len(kt.destroyed) != 1 || len(gv.destroyed) != 0 {
		t.Fatalf("classified destroy = %d kt=%v gv=%v", rec.Code, kt.destroyed, gv.destroyed)
	}
	rec = do(http.MethodPost, "/v1/sandboxes/apply-rootfs-diff", `{"runtime_class":"kata-qemu","container_id":"abc","manifest_uri":"s3://m"}`)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"hardware_profile_mismatch"`) {
		t.Fatalf("apply conflict = %d %s", rec.Code, rec.Body.String())
	}
	// Unauthorized.
	req := httptest.NewRequest(http.MethodGet, "/v1/runtime/info", nil)
	urec := httptest.NewRecorder()
	h.ServeHTTP(urec, req)
	if urec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized info = %d", urec.Code)
	}
}

func TestReconcileAllTwoPhaseUnionPreservesOtherDriverResources(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "work")
	netnsDir := filepath.Join(base, "netns")
	cgroupRoot := filepath.Join(base, "cgroup")
	for _, d := range []string{work, netnsDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	gvLiveWD := filepath.Join(work, "rsb-gv-live")
	ktLiveWD := filepath.Join(work, "rsb-kt-live")
	orphanWD := filepath.Join(work, "rsb-orphan")
	for _, d := range []string{gvLiveWD, ktLiveWD, orphanWD} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	gvLiveCG := filepath.Join(cgroupRoot, "kubepods.slice", "kubepods-burstable.slice", "kubepods-burstable-podgv.slice", "ccs-sandbox-rsb-gv-live")
	ktLiveCG := filepath.Join(cgroupRoot, "kubepods.slice", "kubepods-burstable.slice", "kubepods-burstable-podkt.slice", "ccs-sandbox-rsb-kt-live")
	orphanCG := filepath.Join(cgroupRoot, "kubepods.slice", "kubepods-burstable.slice", "kubepods-burstable-podorph.slice", "ccs-sandbox-rsb-orphan")
	for _, cg := range []string{gvLiveCG, ktLiveCG, orphanCG} {
		if err := os.MkdirAll(cg, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	liveNS := filepath.Join(netnsDir, "ccs-deadbeef")
	orphanNS := filepath.Join(netnsDir, "ccs-orphan01")
	for _, p := range []string{liveNS, orphanNS} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	gv := &fakeReconciler{
		fakeDriver: &fakeDriver{class: GVisorRuntimeClass},
		report: ReconcileReport{
			Loaded: 1, Rehydrated: 1,
			LiveIDs:      []string{"rsb-gv-live"},
			LiveWorkdirs: []string{gvLiveWD},
			LiveCgroups:  []string{gvLiveCG},
			LiveNetns:    []string{"ccs-deadbeef"},
		},
	}
	kt := &fakeReconciler{
		fakeDriver: &fakeDriver{class: KataRuntimeClass},
		report: ReconcileReport{
			Loaded: 1, Rehydrated: 1,
			LiveIDs:      []string{"rsb-kt-live"},
			LiveWorkdirs: []string{ktLiveWD},
			LiveCgroups:  []string{ktLiveCG},
		},
	}
	a := newTestAgent(t, gv, kt)
	a.cfg.WorkDir = work
	a.cfg.CgroupRoot = cgroupRoot
	a.cfg.NetnsDir = netnsDir
	reconcileAll(context.Background(), a, ReconcileOptions{})
	for name, p := range map[string]string{
		"gvisor live workdir": gvLiveWD, "kata live workdir": ktLiveWD, "gvisor live cgroup": gvLiveCG,
		"kata live cgroup": ktLiveCG, "gvisor live netns": liveNS,
	} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s was removed: %v", name, err)
		}
	}
	for name, p := range map[string]string{"orphan workdir": orphanWD, "orphan cgroup": orphanCG, "orphan netns": orphanNS} {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Fatalf("%s should be swept, err=%v", name, err)
		}
	}
	for name, f := range map[string]*fakeReconciler{"gvisor": gv, "kata": kt} {
		if f.prot == nil {
			t.Fatalf("%s SweepOrphans not called", name)
		}
		for _, id := range []string{"rsb-gv-live", "rsb-kt-live"} {
			if !f.prot.IDs[id] {
				t.Fatalf("%s sweep protected IDs missing %s: %v", name, id, f.prot.IDs)
			}
		}
		if !f.prot.Workdirs[filepath.Clean(gvLiveWD)] || !f.prot.Workdirs[filepath.Clean(ktLiveWD)] {
			t.Fatalf("%s sweep protected workdirs = %v", name, f.prot.Workdirs)
		}
	}
}

// ensure fake driver satisfies interface at compile time.
var _ Driver = (*fakeDriver)(nil)

func TestSnapshotManifestHardwareProfileJSON(t *testing.T) {
	m := SnapshotManifest{
		SchemaVersion: 1, SnapshotID: "asnap_1", Kind: "actor", RuntimeClass: KataRuntimeClass,
		RuntimeVersion: KataRuntimeVersion, Fidelity: "memory",
		HardwareProfile: map[string]any{"machine_type": "q35", "vcpus": float64(2)},
		Artifacts:       []Artifact{{Name: "qemu/vm-state.zst", URI: "s3://b/k", SizeBytes: 10, SHA256: "abc"}},
		CreatedAt:       time.Now().UTC(),
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var got SnapshotManifest
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.HardwareProfile["machine_type"] != "q35" || len(got.Artifacts) != 1 || got.Artifacts[0].Name != "qemu/vm-state.zst" {
		t.Fatalf("manifest roundtrip = %+v", got)
	}
}
