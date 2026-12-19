package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestStateStoreM2CompatAndClassUnion verifies that version-1 M2 state files
// (no runtime_class and no kata section) load as gVisor records and that
// replacing one runtime class preserves records for the other class.
func TestStateStoreM2CompatAndClassUnion(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".state", "sandboxes.json")
	now := time.Now().UTC()
	legacy := map[string]any{
		"version":    1,
		"updated_at": now,
		"sandboxes": map[string]any{
			"rsb-legacy": map[string]any{
				"runtime_sandbox_id": "rsb-legacy",
				"fidelity":           "memory",
				"work_dir":           filepath.Join(dir, "rsb-legacy"),
				"holder":             map[string]any{"pod_uid": "pod-legacy"},
				"holder_pid":         123,
				"mounted":            true,
			},
		},
	}
	raw, _ := json.Marshal(legacy)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	store := NewStateStore(path)
	all, err := store.Load()
	if err != nil {
		t.Fatalf("load legacy: %v", err)
	}
	rec, ok := all["rsb-legacy"]
	if !ok || recordRuntimeClass(rec) != GVisorRuntimeClass || rec.Kata != nil {
		t.Fatalf("legacy record = %+v ok=%v", rec, ok)
	}
	if rc, ok := store.RecordClass("rsb-legacy"); !ok || rc != GVisorRuntimeClass {
		t.Fatalf("RecordClass legacy = %q %v", rc, ok)
	}

	// Add a Kata record alongside the legacy gVisor record.
	kataRec := &SandboxRecord{
		RuntimeSandboxID: "rsb-kata", RuntimeClass: KataRuntimeClass, Fidelity: "memory",
		WorkDir: filepath.Join(dir, "rsb-kata"), Holder: HolderPod{PodUID: "pod-kata"},
		Kata: &KataState{
			QEMUPID: 456, QMPSocket: "/run/ccs-qemu/rsb-kata.qmp", TapName: "ccstapdeadbeef",
			VCPUs: 2, MemoryMB: 1024, MigrationMode: KataMigrationExecZstd,
			HardwareProfile: &HardwareProfile{
				MachineType: KataMachineType, MachineOpts: KataMachineOpts, CPUModel: KataCPUModel,
				VCPUs: 2, MemoryMB: 1024, GuestInitVersion: KataGuestInitVersion,
				MigrationMode: KataMigrationExecZstd, PCILayout: KataPCILayout,
				PCIDevices: []PCIDevice{{Slot: "pcie.0:0x4", Type: "virtio-net-pci", MAC: FixedGuestMAC}},
			},
		},
	}
	if err := store.Upsert(kataRec); err != nil {
		t.Fatalf("upsert kata: %v", err)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("state mode = %v err=%v", fi.Mode().Perm(), err)
	}
	gv, err := store.LoadClass(GVisorRuntimeClass)
	if err != nil || len(gv) != 1 || gv["rsb-legacy"] == nil {
		t.Fatalf("gvisor class after kata upsert = %+v err=%v", gv, err)
	}
	kt, err := store.LoadClass(KataRuntimeClass)
	if err != nil || len(kt) != 1 || kt["rsb-kata"] == nil || kt["rsb-kata"].Kata == nil {
		t.Fatalf("kata class = %+v err=%v", kt, err)
	}
	if kt["rsb-kata"].Kata.HardwareProfile == nil || kt["rsb-kata"].Kata.HardwareProfile.PCILayout != KataPCILayout {
		t.Fatalf("kata hardware profile lost: %+v", kt["rsb-kata"].Kata)
	}

	// Replace only gVisor class; kata must survive.
	if err := store.ReplaceClass(GVisorRuntimeClass, map[string]*SandboxRecord{
		"rsb-gv2": {RuntimeSandboxID: "rsb-gv2", RuntimeClass: GVisorRuntimeClass},
	}); err != nil {
		t.Fatalf("replace gvisor: %v", err)
	}
	reloaded := NewStateStore(path)
	all, err = reloaded.Load()
	if err != nil || len(all) != 2 || all["rsb-gv2"] == nil || all["rsb-kata"] == nil {
		t.Fatalf("reloaded union = %+v err=%v", all, err)
	}

	// Unsupported version is treated as corrupt and moved aside.
	if err := os.WriteFile(path, []byte(`{"version":99,"sandboxes":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := NewStateStore(path)
	if _, lerr := bad.Load(); !errors.Is(lerr, errCorruptRuntimeState) {
		t.Fatalf("unsupported version load err = %v", lerr)
	}
	if _, serr := os.Stat(path); !os.IsNotExist(serr) {
		t.Fatalf("unsupported state file should be renamed, stat err=%v", serr)
	}
	if matches, _ := filepath.Glob(path + ".unsupported-*"); len(matches) != 1 {
		t.Fatalf("unsupported backup matches = %v", matches)
	}
}

func TestHardwareProfileMapRoundTrip(t *testing.T) {
	p := &HardwareProfile{
		MachineType: KataMachineType, MachineOpts: KataMachineOpts, CPUModel: KataCPUModel,
		VCPUs: 2, MemoryMB: 1024, KernelSHA256: "kern", InitrdSHA256: "initrd",
		GuestInitVersion: KataGuestInitVersion, MigrationMode: KataMigrationExecZstd,
		PCILayout: KataPCILayout,
		PCIDevices: []PCIDevice{
			{Slot: "pcie.0:0x4", Type: "virtio-net-pci", MAC: FixedGuestMAC, IP: FixedGuestIP + "/30"},
			{Slot: "pcie.0:0x5", Type: "virtio-blk-pci", ID: "drv_base", Serial: "ccs-base", Readonly: true},
		},
		NetMAC: FixedGuestMAC, NetIP: FixedGuestIP + "/30",
	}
	m, err := hardwareProfileToMap(p)
	if err != nil || len(m) == 0 {
		t.Fatalf("toMap = %v err=%v", m, err)
	}
	got, err := hardwareProfileFromMap(m)
	if err != nil {
		t.Fatalf("fromMap: %v", err)
	}
	if got.MachineType != p.MachineType || got.PCILayout != p.PCILayout || len(got.PCIDevices) != 2 || got.PCIDevices[1].Slot != "pcie.0:0x5" {
		t.Fatalf("roundtrip = %+v", got)
	}
	manifest := &SnapshotManifest{HardwareProfile: m}
	if err := validateHardwareProfile(manifest, p); err != nil {
		t.Fatalf("matching profile rejected: %v", err)
	}
	wantChanged := *p
	wantChanged.VCPUs = 4
	if err := validateHardwareProfile(manifest, &wantChanged); !errors.Is(err, ErrHardwareProfileMismatch) || !contains(err.Error(), "vcpus") {
		t.Fatalf("vcpus mismatch err = %v", err)
	}
	wantDev := *p
	wantDev.PCIDevices = append([]PCIDevice{{Slot: "pcie.0:0x4", Type: "virtio-net-pci", MAC: "aa:bb:cc:dd:ee:ff"}}, p.PCIDevices[1:]...)
	if err := validateHardwareProfile(manifest, &wantDev); !errors.Is(err, ErrHardwareProfileMismatch) {
		t.Fatalf("pci device mismatch err = %v", err)
	}
	if err := validateHardwareProfile(&SnapshotManifest{}, p); !errors.Is(err, ErrHardwareProfileMismatch) {
		t.Fatalf("missing profile err = %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
