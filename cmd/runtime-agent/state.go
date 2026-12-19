package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const runtimeStateVersion = 1

var errCorruptRuntimeState = errors.New("corrupt runtime state file")

// KataState holds Kata/QEMU-specific runtime metadata persisted alongside the
// shared sandbox record (M3). M2 gVisor records deserialize with Kata == nil.
type KataState struct {
	QEMUPID           int              `json:"qemu_pid,omitempty"`
	QMPSocket         string           `json:"qmp_socket,omitempty"`
	TapName           string           `json:"tap_name,omitempty"`
	OverlayDiskPath   string           `json:"overlay_disk_path,omitempty"`
	WorkspaceDiskPath string           `json:"workspace_disk_path,omitempty"`
	VCPUs             int              `json:"vcpus,omitempty"`
	MemoryMB          int              `json:"memory_mb,omitempty"`
	MigrationMode     string           `json:"migration_mode,omitempty"`
	HardwareProfile   *HardwareProfile `json:"hardware_profile,omitempty"`
	DNS               []string         `json:"dns,omitempty"`
	Search            []string         `json:"search,omitempty"`
	Ndots             int              `json:"ndots,omitempty"`
}

// PCIDevice is one fixed PCI device slot recorded in the Kata hardware profile.
type PCIDevice struct {
	Slot     string `json:"slot"`
	Type     string `json:"type"`
	ID       string `json:"id,omitempty"`
	MAC      string `json:"mac,omitempty"`
	IP       string `json:"ip,omitempty"`
	Serial   string `json:"serial,omitempty"`
	Readonly bool   `json:"readonly,omitempty"`
	SizeMB   int    `json:"size_mb,omitempty"`
}

// HardwareProfile is the immutable Kata/QEMU hardware envelope pinned in the
// snapshot manifest and validated strictly on restore (design §4.4.2/§4.3.4).
type HardwareProfile struct {
	MachineType      string      `json:"machine_type"`
	MachineOpts      string      `json:"machine_opts"`
	CPUModel         string      `json:"cpu_model"`
	VCPUs            int         `json:"vcpus"`
	MemoryMB         int         `json:"memory_mb"`
	KernelSHA256     string      `json:"kernel_sha256"`
	InitrdSHA256     string      `json:"initrd_sha256"`
	GuestInitVersion string      `json:"guest_init_version"`
	MigrationMode    string      `json:"migration_mode"`
	PCILayout        string      `json:"pci_layout"`
	PCIDevices       []PCIDevice `json:"pci_devices"`
	NetMAC           string      `json:"net_mac,omitempty"`
	NetIP            string      `json:"net_ip,omitempty"`
}

// SandboxRecord is the shared version-1 state schema used by both runtime
// drivers. The gVisor fields are identical to the M2 state layout; M2 files
// load unchanged with Kata == nil.
type SandboxRecord struct {
	RuntimeSandboxID string      `json:"runtime_sandbox_id"`
	RuntimeClass     string      `json:"runtime_class"`
	Fidelity         string      `json:"fidelity"`
	WorkDir          string      `json:"work_dir"`
	Net              *NetNSState `json:"net,omitempty"`
	Holder           HolderPod   `json:"holder"`
	HolderPID        int         `json:"holder_pid"`
	HolderWorkspace  string      `json:"holder_workspace"`
	HolderAgentHome  string      `json:"holder_agent_home"`
	Mounted          bool        `json:"mounted"`
	RuntimeVersion   string      `json:"runtime_version"`
	Arch             string      `json:"arch"`
	ImageDigest      string      `json:"image_digest"`
	BuildTag         string      `json:"build_tag"`
	CgroupPath       string      `json:"cgroup_path,omitempty"`
	SandboxPID       int         `json:"sandbox_pid,omitempty"`
	CreatedAt        time.Time   `json:"created_at,omitempty"`
	UpdatedAt        time.Time   `json:"updated_at,omitempty"`
	LastCheckpointID string      `json:"last_checkpoint_id,omitempty"`
	LastCheckpointAt *time.Time  `json:"last_checkpoint_at,omitempty"`
	Kata             *KataState  `json:"kata,omitempty"`
}

type persistedState struct {
	Version   int                       `json:"version"`
	UpdatedAt time.Time                 `json:"updated_at"`
	Sandboxes map[string]*SandboxRecord `json:"sandboxes"`
}

// StateStore manages the shared atomic version-1 sandbox state file for all
// drivers. All writes are serialized, fsynced, and renamed into place at 0600.
type StateStore struct {
	path string

	mu      sync.Mutex
	records map[string]*SandboxRecord
	loaded  bool
}

func NewStateStore(path string) *StateStore {
	return &StateStore{path: path}
}

func (s *StateStore) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

func recordRuntimeClass(rec *SandboxRecord) string {
	if rec == nil {
		return ""
	}
	rc := rec.RuntimeClass
	if rc == "" {
		return GVisorRuntimeClass // M2 files and legacy records are gVisor
	}
	return rc
}

func (s *StateStore) loadFileLocked() error {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			s.records = map[string]*SandboxRecord{}
			s.loaded = true
			return nil
		}
		return err
	}
	var ps persistedState
	if err := json.Unmarshal(raw, &ps); err != nil {
		corrupt := fmt.Sprintf("%s.corrupt-%d", s.path, time.Now().Unix())
		if rerr := os.Rename(s.path, corrupt); rerr != nil {
			log.Printf("[state] state file corrupt (%v); rename failed: %v", err, rerr)
		} else {
			log.Printf("[state] state file corrupt (%v); moved to %s", err, corrupt)
		}
		s.records = map[string]*SandboxRecord{}
		s.loaded = true
		return fmt.Errorf("%w: %v", errCorruptRuntimeState, err)
	}
	if ps.Version != 0 && ps.Version != runtimeStateVersion {
		corrupt := fmt.Sprintf("%s.unsupported-%d", s.path, time.Now().Unix())
		_ = os.Rename(s.path, corrupt)
		s.records = map[string]*SandboxRecord{}
		s.loaded = true
		return fmt.Errorf("%w: unsupported version %d", errCorruptRuntimeState, ps.Version)
	}
	s.records = map[string]*SandboxRecord{}
	for id, st := range ps.Sandboxes {
		if st == nil || st.RuntimeSandboxID == "" {
			continue
		}
		if st.RuntimeClass == "" {
			st.RuntimeClass = recordRuntimeClass(st)
		}
		s.records[id] = st
	}
	s.loaded = true
	return nil
}

func (s *StateStore) ensureLoadedLocked() error {
	if !s.loaded {
		return s.loadFileLocked()
	}
	return nil
}

func (s *StateStore) persistLocked() error {
	ps := persistedState{
		Version:   runtimeStateVersion,
		UpdatedAt: time.Now().UTC(),
		Sandboxes: map[string]*SandboxRecord{},
	}
	for id, st := range s.records {
		if st != nil {
			ps.Sandboxes[id] = st
		}
	}
	raw, err := json.MarshalIndent(ps, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(s.path, raw, 0o600)
}

// Load returns a copy of all records from disk (handling corrupt/missing files
// gracefully) and refreshes the store's in-memory map.
func (s *StateStore) Load() (map[string]*SandboxRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.loadFileLocked()
	out := map[string]*SandboxRecord{}
	for id, rec := range s.records {
		out[id] = rec
	}
	return out, err
}

// LoadClass returns records for one runtime class.
func (s *StateStore) LoadClass(class string) (map[string]*SandboxRecord, error) {
	all, err := s.Load()
	out := map[string]*SandboxRecord{}
	for id, rec := range all {
		if recordRuntimeClass(rec) == class {
			out[id] = rec
		}
	}
	return out, err
}

// Update runs fn on the in-memory map under the store lock and persists the
// result atomically.
func (s *StateStore) Update(fn func(records map[string]*SandboxRecord) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureLoadedLocked(); err != nil && !errors.Is(err, errCorruptRuntimeState) {
		return err
	}
	if fn != nil {
		if err := fn(s.records); err != nil {
			return err
		}
	}
	return s.persistLocked()
}

// ReplaceClass replaces all records belonging to class with recs, preserving
// records for other runtime classes.
func (s *StateStore) ReplaceClass(class string, recs map[string]*SandboxRecord) error {
	return s.Update(func(records map[string]*SandboxRecord) error {
		for id, rec := range records {
			if recordRuntimeClass(rec) == class {
				delete(records, id)
			}
		}
		for id, rec := range recs {
			if rec == nil {
				continue
			}
			if rec.RuntimeClass == "" {
				rec.RuntimeClass = class
			}
			records[id] = rec
		}
		return nil
	})
}

func (s *StateStore) Upsert(rec *SandboxRecord) error {
	if rec == nil || rec.RuntimeSandboxID == "" {
		return fmt.Errorf("state: empty sandbox record")
	}
	return s.Update(func(records map[string]*SandboxRecord) error {
		records[rec.RuntimeSandboxID] = rec
		return nil
	})
}

func (s *StateStore) Delete(id string) error {
	return s.Update(func(records map[string]*SandboxRecord) error {
		delete(records, id)
		return nil
	})
}

func (s *StateStore) RecordClass(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureLoadedLocked(); err != nil && !errors.Is(err, errCorruptRuntimeState) {
		log.Printf("[state] load: %v", err)
	}
	rec, ok := s.records[id]
	if !ok || rec == nil {
		return "", false
	}
	return recordRuntimeClass(rec), true
}

func (s *StateStore) Get(id string) (*SandboxRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureLoadedLocked(); err != nil && !errors.Is(err, errCorruptRuntimeState) {
		log.Printf("[state] load: %v", err)
	}
	rec, ok := s.records[id]
	return rec, ok
}

// writeFileAtomic writes data to a temp file next to path, fsyncs it, and
// renames it into place with the requested mode.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	_ = os.Chmod(dir, 0o700)
	tmp := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}
	if _, err := f.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := f.Chmod(perm); err != nil {
		cleanup()
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
