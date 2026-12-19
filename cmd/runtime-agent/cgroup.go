package main

import (
	"fmt"
	"log"
	"math"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func safeCgroupName(id string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(id) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	name := strings.Trim(b.String(), "._-")
	if name == "" {
		name = "sandbox"
	}
	if len(name) > 80 {
		name = name[:80]
	}
	return name
}

// holderPodCgroup derives the Holder Pod's cgroup v2 slice directory and its
// systemd slice basename from a live process in that Pod.
func (d *GVisorDriver) holderPodCgroup(holderPID int, podUID string) (sliceDir, sliceBase string, err error) {
	return resolveHolderPodCgroup(d.cgroupRoot, holderPID, podUID)
}

// resolveHolderPodCgroup derives the Holder Pod cgroup v2 slice directory and
// systemd slice basename from a live process in that Pod.
func resolveHolderPodCgroup(cgroupRoot string, holderPID int, podUID string) (sliceDir, sliceBase string, err error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", holderPID))
	if err != nil {
		return "", "", fmt.Errorf("read /proc/%d/cgroup: %w", holderPID, err)
	}
	rel := ""
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "0::") {
			rel = strings.TrimPrefix(line, "0::")
			break
		}
	}
	if rel == "" {
		return "", "", fmt.Errorf("no cgroup v2 entry for holder pid %d", holderPID)
	}
	comps := strings.Split(strings.Trim(rel, "/"), "/")
	norm := "pod" + strings.ReplaceAll(strings.ToLower(strings.TrimSpace(podUID)), "-", "_")
	idx := -1
	for i, comp := range comps {
		if norm != "pod" && strings.Contains(strings.ToLower(comp), norm) {
			idx = i
			break
		}
	}
	if idx < 0 {
		// Fall back to the pod slice component even if the UID spelling differs.
		for i, comp := range comps {
			if strings.HasPrefix(comp, "kubepods") && strings.Contains(comp, "pod") {
				idx = i
			}
		}
	}
	if idx < 0 {
		return "", "", fmt.Errorf("holder pod slice not found in cgroup path %q for pid %d", rel, holderPID)
	}
	sliceDir = filepath.Join(cgroupRoot, filepath.Join(comps[:idx+1]...))
	sliceBase = comps[idx]
	if st, serr := os.Stat(sliceDir); serr != nil || !st.IsDir() {
		return "", "", fmt.Errorf("holder pod cgroup slice %s not found: %v", sliceDir, serr)
	}
	return sliceDir, sliceBase, nil
}

// sandboxCgroupPaths returns the absolute cgroupfs OCI cgroupsPath and the
// actual host cgroup path for a per-sandbox cgroup under the Holder Pod slice.
// runsc resolves an OCI cgroupsPath starting with "/" directly from the cgroup
// v2 mount root (so "/kubepods.slice/.../ccs-sandbox-<id>" lands under the
// Holder Pod slice without needing systemd/DBus in the agent container).
func (d *GVisorDriver) sandboxCgroupPaths(sliceDir, sliceBase, sandboxID string) (ociPath, hostPath string) {
	name := "ccs-sandbox-" + safeCgroupName(sandboxID)
	rel, err := filepath.Rel(d.cgroupRoot, sliceDir)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		rel = filepath.Base(sliceDir)
	}
	rel = filepath.ToSlash(rel)
	return "/" + path.Join(rel, name), filepath.Join(sliceDir, name)
}

func verifySandboxCgroup(hostPath string) error {
	var procs string
	for i := 0; i < 20; i++ {
		st, err := os.Stat(hostPath)
		if err != nil || !st.IsDir() {
			time.Sleep(25 * time.Millisecond)
			continue
		}
		b, rerr := os.ReadFile(filepath.Join(hostPath, "cgroup.procs"))
		if rerr == nil && strings.TrimSpace(string(b)) != "" {
			procs = strings.TrimSpace(string(b))
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if procs == "" {
		if st, err := os.Stat(hostPath); err != nil || !st.IsDir() {
			return fmt.Errorf("sandbox cgroup %s was not created", hostPath)
		}
		return fmt.Errorf("sandbox cgroup %s has no processes", hostPath)
	}
	return nil
}

// cleanupCgroupPath kills any remaining processes in a per-sandbox cgroup and
// removes the now-empty directory. Safe/no-op when the cgroup is already gone.
func cleanupCgroupPath(hostPath string) {
	if strings.TrimSpace(hostPath) == "" {
		return
	}
	for i := 0; i < 20; i++ {
		b, err := os.ReadFile(filepath.Join(hostPath, "cgroup.procs"))
		if err != nil {
			if os.IsNotExist(err) {
				break // already removed or plain test directory
			}
			return
		}
		if strings.TrimSpace(string(b)) == "" {
			break
		}
		if i%4 == 0 {
			if f, kerr := os.OpenFile(filepath.Join(hostPath, "cgroup.kill"), os.O_WRONLY, 0); kerr == nil {
				_, _ = f.WriteString("1")
				_ = f.Close()
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := os.Remove(hostPath); err != nil && !os.IsNotExist(err) {
		log.Printf("[driver] remove sandbox cgroup %s: %v", hostPath, err)
	}
}

// cpuQuotaMicros converts a SandboxConfig cpu_limit (cores, e.g. "2" or
// "0.5") into an OCI cpu quota in microseconds per period. Empty or invalid
// values return 0 (no quota / cpu.max=unlimited).
func cpuQuotaMicros(limit string, period int64) int64 {
	v := strings.TrimSpace(limit)
	if v == "" {
		return 0
	}
	v = strings.TrimSuffix(strings.ToLower(v), "cores")
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil || f <= 0 {
		return 0
	}
	q := int64(math.Round(f * float64(period)))
	if q < 1 {
		q = 1
	}
	return q
}

// kataSandboxCgroupPath returns the per-sandbox cgroup directory under a
// Holder Pod slice (same naming as gVisor: ccs-sandbox-<safe-id>).
func kataSandboxCgroupPath(sliceDir, sandboxID string) string {
	return filepath.Join(sliceDir, "ccs-sandbox-"+safeCgroupName(sandboxID))
}

// createKataCgroup creates (fresh) a per-sandbox cgroup under the Holder Pod
// slice and writes memory/swap/cpu/pids limits. memory.max is clamped to the
// Holder slice's outer limit when numeric.
func createKataCgroup(hostPath, sliceDir string, guestMemMB, vcpus int, cpuQuota int64) error {
	if strings.TrimSpace(hostPath) == "" {
		return fmt.Errorf("empty cgroup path")
	}
	// Clean any stale leftover cgroup first.
	cleanupCgroupPath(hostPath)
	if err := os.Mkdir(hostPath, 0o755); err != nil {
		if !os.IsExist(err) {
			return fmt.Errorf("create cgroup %s: %w", hostPath, err)
		}
	}
	memMB := guestMemMB + 256
	if memMB < 512 {
		memMB = 512
	}
	memBytes := int64(memMB) * 1024 * 1024
	if raw, err := os.ReadFile(filepath.Join(sliceDir, "memory.max")); err == nil {
		if parent, perr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); perr == nil && parent > 0 && memBytes > parent {
			memBytes = parent
		}
	}
	if err := os.WriteFile(filepath.Join(hostPath, "memory.max"), []byte(strconv.FormatInt(memBytes, 10)), 0o644); err != nil {
		return fmt.Errorf("write memory.max: %w", err)
	}
	_ = os.WriteFile(filepath.Join(hostPath, "memory.swap.max"), []byte("0"), 0o644)
	if vcpus <= 0 {
		vcpus = 2
	}
	quota := cpuQuota
	if quota <= 0 {
		quota = int64(vcpus) * 100000
	}
	if err := os.WriteFile(filepath.Join(hostPath, "cpu.max"), []byte(fmt.Sprintf("%d 100000", quota)), 0o644); err != nil {
		return fmt.Errorf("write cpu.max: %w", err)
	}
	_ = os.WriteFile(filepath.Join(hostPath, "pids.max"), []byte("4096"), 0o644)
	return nil
}

// verifyProcessCgroup checks that pid is charged to expected host cgroup path.
func verifyProcessCgroup(pid int, expectedHostPath string) error {
	if pid <= 0 {
		return fmt.Errorf("invalid pid %d", pid)
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return fmt.Errorf("read /proc/%d/cgroup: %w", pid, err)
	}
	rel := strings.TrimPrefix(filepath.Clean(expectedHostPath), "/sys/fs/cgroup")
	rel = strings.TrimPrefix(rel, "/")
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "0::") {
			continue
		}
		path := strings.TrimPrefix(line, "0::")
		path = strings.TrimPrefix(path, "/")
		if path == rel || strings.HasPrefix(path, rel+"/") {
			return nil
		}
		return fmt.Errorf("pid %d cgroup %q != expected %q", pid, path, rel)
	}
	return fmt.Errorf("pid %d has no cgroup v2 entry", pid)
}
