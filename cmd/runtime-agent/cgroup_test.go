package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestKataCgroupLimitsAndHeadroomClamp(t *testing.T) {
	base := t.TempDir()
	sliceDir := filepath.Join(base, "slice")
	if err := os.MkdirAll(sliceDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Parent slice limit 800MiB; guest 1024MiB + 256MiB headroom clamps down.
	if err := os.WriteFile(filepath.Join(sliceDir, "memory.max"), []byte("838860800"), 0o644); err != nil {
		t.Fatal(err)
	}
	cg := kataSandboxCgroupPath(sliceDir, "rsb-abc")
	if err := createKataCgroup(cg, sliceDir, 1024, 2, 0); err != nil {
		t.Fatalf("createKataCgroup: %v", err)
	}
	mem, _ := os.ReadFile(filepath.Join(cg, "memory.max"))
	if strings.TrimSpace(string(mem)) != "838860800" {
		t.Fatalf("clamped memory.max = %q", mem)
	}
	swap, _ := os.ReadFile(filepath.Join(cg, "memory.swap.max"))
	if strings.TrimSpace(string(swap)) != "0" {
		t.Fatalf("memory.swap.max = %q", swap)
	}
	cpu, _ := os.ReadFile(filepath.Join(cg, "cpu.max"))
	if strings.TrimSpace(string(cpu)) != "200000 100000" {
		t.Fatalf("cpu.max = %q", cpu)
	}
	pids, _ := os.ReadFile(filepath.Join(cg, "pids.max"))
	if strings.TrimSpace(string(pids)) != "4096" {
		t.Fatalf("pids.max = %q", pids)
	}
	// Removing cgroup cleans the directory. plain dirs hold control files
	// (real cgroupfs deletes them with the directory), so unlink them first.
	for _, f := range []string{"memory.max", "memory.swap.max", "cpu.max", "pids.max"} {
		_ = os.Remove(filepath.Join(cg, f))
	}
	cleanupCgroupPath(cg)
	if _, err := os.Stat(cg); !os.IsNotExist(err) {
		t.Fatalf("cgroup should be removed, err=%v", err)
	}

	// Without parent clamp, guest+256MiB and explicit cpu quota are used.
	slice2 := filepath.Join(base, "slice2")
	if err := os.MkdirAll(slice2, 0o755); err != nil {
		t.Fatal(err)
	}
	cg2 := kataSandboxCgroupPath(slice2, "rsb-def")
	if err := createKataCgroup(cg2, slice2, 512, 3, 150000); err != nil {
		t.Fatal(err)
	}
	mem2, _ := os.ReadFile(filepath.Join(cg2, "memory.max"))
	if strings.TrimSpace(string(mem2)) != "805306368" { // 768MiB
		t.Fatalf("memory.max = %q", mem2)
	}
	cpu2, _ := os.ReadFile(filepath.Join(cg2, "cpu.max"))
	if strings.TrimSpace(string(cpu2)) != "150000 100000" {
		t.Fatalf("cpu.max = %q", cpu2)
	}
}

func TestCgroupHelpersAndProcessVerification(t *testing.T) {
	if got := safeCgroupName("rsb-ABC_123/x"); got != "rsb-ABC_123_x" {
		t.Fatalf("safeCgroupName = %q", got)
	}
	if got := safeCgroupName("..."); got != "sandbox" {
		t.Fatalf("empty safeCgroupName = %q", got)
	}
	if got := kataSandboxCgroupPath("/sys/fs/cgroup/a", "rsb-1"); got != "/sys/fs/cgroup/a/ccs-sandbox-rsb-1" {
		t.Fatalf("path = %q", got)
	}
	if err := verifyProcessCgroup(0, "/sys/fs/cgroup/x"); err == nil {
		t.Fatal("pid 0 should fail")
	}
	// Verify current process against its actual cgroup v2 path (if available).
	raw, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Skip("no /proc/self/cgroup")
	}
	rel := ""
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "0::") {
			rel = strings.TrimPrefix(strings.TrimSpace(line), "0::")
			break
		}
	}
	if rel == "" {
		t.Skip("not running on cgroup v2")
	}
	if err := verifyProcessCgroup(os.Getpid(), "/sys/fs/cgroup"+rel); err != nil {
		t.Fatalf("verifyProcessCgroup self: %v", err)
	}
}

func TestCPUQuotaMicrosEdges(t *testing.T) {
	if q := cpuQuotaMicros("", 100000); q != 0 {
		t.Fatalf("empty = %d", q)
	}
	if q := cpuQuotaMicros("2", 100000); q != 200000 {
		t.Fatalf("2 cores = %d", q)
	}
	if q := cpuQuotaMicros("0.5cores", 100000); q != 50000 {
		t.Fatalf("0.5cores = %d", q)
	}
	if q := cpuQuotaMicros("-1", 100000); q != 0 {
		t.Fatalf("negative = %d", q)
	}
	_ = context.Background()
	_ = time.Second
}
