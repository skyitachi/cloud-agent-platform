package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Pinned M2-0 preflight result: Candidate 1 (overlay2=none + host ext4
// overlayfs upperdir + OCI tmpfs /tmp). See docs/agent-substrate-m2-preflight-notes.md.
const (
	GVisorRootfsMode   = "overlay2-none-host-overlayfs-tmpfs-tmp"
	GVisorOverlay2Flag = "none"
	GVisorRuntimeClass = "gvisor"
	KataRuntimeClass   = "kata-qemu"
	// KataRuntimeVersion is the M3-0 pinned runtime_version; KataDriver.ProbeInfo
	// reports the live values (also including image/graph settings).
	KataRuntimeVersion  = "kata=3.14.0+qemu=9.1.2+machine=q35+kernel=2023def758f3+initrd=7c6379b9eef0+cpu=host+mig=exec-zstd+pci=v1"
	runscDefaultPath    = "/usr/local/bin/runsc"
	overlayLowerMissing = "image rootfs not found"
)

type gvisorState = SandboxRecord

// GVisorDriver implements the gVisor (runsc) runtime driver using the M2-0
// verified Candidate 1 rootfs mode.
type GVisorDriver struct {
	cfg        Config
	s3         *S3Store
	exePath    string
	runscBin   string
	stateFile  string
	netnsDir   string
	cgroupRoot string
	stateStore *StateStore

	// Test seams (nil/false in production).
	holderPIDFn        func(podUID string) (int, error)
	disableNetnsRepair bool

	mu     sync.Mutex
	states map[string]*gvisorState
}

func (d *GVisorDriver) lookupHolderPID(podUID string) (int, error) {
	if d.holderPIDFn != nil {
		return d.holderPIDFn(podUID)
	}
	return d.findHolderPID(podUID)
}

// cleanupLocalNetnsPath removes a netns bind-mount/file under the agent's
// netns directory (best effort; used after cleanupFixedIPNetns).
func (d *GVisorDriver) cleanupLocalNetnsPath(ns, path string) {
	if ns == "" && path != "" {
		ns = filepath.Base(path)
	}
	if path == "" && ns != "" {
		path = filepath.Join(d.netnsDir, ns)
	}
	if path == "" {
		return
	}
	if _, err := os.Lstat(path); err != nil {
		return
	}
	if ns != "" {
		_ = runCmdNoErr(context.Background(), 3*time.Second, "ip", "netns", "del", ns)
	}
	if _, err := os.Lstat(path); err == nil {
		_, _ = runCmd(context.Background(), 3*time.Second, "umount", "-l", path)
		_ = os.Remove(path)
	}
}

var _ Driver = (*GVisorDriver)(nil)

func NewGVisorDriver(cfg Config, s3 *S3Store) *GVisorDriver {
	exe, _ := os.Executable()
	if strings.TrimSpace(cfg.StateFile) == "" {
		cfg.StateFile = filepath.Join(cfg.WorkDir, ".state", "sandboxes.json")
	}
	netnsDir := strings.TrimSpace(cfg.NetnsDir)
	if netnsDir == "" {
		netnsDir = "/run/netns"
	}
	cgroupRoot := strings.TrimSpace(cfg.CgroupRoot)
	if cgroupRoot == "" {
		cgroupRoot = "/sys/fs/cgroup"
	}
	stateStore := cfg.StateStore
	if stateStore == nil {
		stateStore = NewStateStore(cfg.StateFile)
	}
	return &GVisorDriver{
		cfg: cfg, s3: s3, exePath: exe, stateFile: cfg.StateFile,
		netnsDir: netnsDir, cgroupRoot: cgroupRoot,
		stateStore: stateStore,
		states:     map[string]*gvisorState{},
	}
}

func (d *GVisorDriver) Class() string { return GVisorRuntimeClass }

func (d *GVisorDriver) runscPath() string {
	if d.runscBin != "" {
		return d.runscBin
	}
	if _, err := os.Stat(runscDefaultPath); err == nil {
		return runscDefaultPath
	}
	if p, err := exec.LookPath("runsc"); err == nil {
		return p
	}
	return runscDefaultPath
}

func (d *GVisorDriver) probeRunscVersion(ctx context.Context) (string, error) {
	out, err := runCmd(ctx, 5*time.Second, d.runscPath(), "--version")
	if err != nil {
		return "", err
	}
	rel, spec := "", ""
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "runsc version ") {
			rel = strings.TrimSpace(strings.TrimPrefix(line, "runsc version "))
		}
		if strings.HasPrefix(line, "spec:") {
			spec = strings.TrimSpace(strings.TrimPrefix(line, "spec:"))
		}
	}
	if rel == "" || spec == "" {
		return "", fmt.Errorf("unexpected runsc --version output: %q", out)
	}
	return fmt.Sprintf("runsc-%s+spec=%s+platform=systrap+rootfs_mode=%s", rel, spec, GVisorRootfsMode), nil
}

func (d *GVisorDriver) readImageDigest() string {
	for _, p := range []string{d.cfg.ImageDigestFile} {
		if p == "" {
			continue
		}
		if b, err := os.ReadFile(p); err == nil {
			if v := strings.TrimSpace(string(b)); v != "" {
				return v
			}
		}
	}
	if v := strings.TrimSpace(os.Getenv("CCS_SANDBOX_IMAGE_DIGEST")); v != "" {
		return v
	}
	return "unknown"
}

func (d *GVisorDriver) readBuildTag() string {
	for _, p := range []string{d.cfg.ImageBuildTagFile, filepath.Join(d.cfg.ImageRootfs, "opt", "claude", "build.txt")} {
		if p == "" {
			continue
		}
		if b, err := os.ReadFile(p); err == nil {
			if v := strings.TrimSpace(string(b)); v != "" {
				return v
			}
		}
	}
	if v := strings.TrimSpace(os.Getenv("CCS_SANDBOX_BUILD_TAG")); v != "" {
		return v
	}
	return "unknown"
}

func (d *GVisorDriver) ProbeInfo(ctx context.Context) (DriverInfo, error) {
	info, err := d.Probe(ctx)
	if err != nil {
		return DriverInfo{}, err
	}
	return DriverInfo{
		RuntimeClass:   GVisorRuntimeClass,
		RuntimeVersion: info.RuntimeVersions[GVisorRuntimeClass],
		RootfsMode:     info.RootfsMode,
		ImageDigest:    info.ImageDigest,
		BuildTag:       info.BuildTag,
		SupportsMemory: info.SupportsMemory[GVisorRuntimeClass],
	}, nil
}

func (d *GVisorDriver) Probe(ctx context.Context) (NodeRuntimeInfo, error) {
	ver, err := d.probeRunscVersion(ctx)
	if err != nil {
		log.Printf("[driver] runsc version probe failed: %v", err)
		ver = "runsc-release-20261214.0+spec=1.2.1+platform=systrap+rootfs_mode=" + GVisorRootfsMode
	}
	return NodeRuntimeInfo{
		NodeName: d.cfg.NodeName,
		Arch:     runtime.GOARCH,
		RuntimeVersions: map[string]string{
			GVisorRuntimeClass: ver,
			KataRuntimeClass:   KataRuntimeVersion,
		},
		RootfsMode:     GVisorRootfsMode,
		ImageDigest:    d.readImageDigest(),
		BuildTag:       d.readBuildTag(),
		SupportsMemory: map[string]bool{GVisorRuntimeClass: true, KataRuntimeClass: false},
	}, nil
}

func (d *GVisorDriver) sandboxPaths(id string) (workDir, stagingDir string) {
	workDir = filepath.Join(d.cfg.WorkDir, id)
	return workDir, filepath.Join(workDir, "staging")
}

// statePath returns the persisted sandbox metadata file path.
func (d *GVisorDriver) statePath() string {
	if d.stateStore != nil {
		return d.stateStore.Path()
	}
	if strings.TrimSpace(d.stateFile) != "" {
		return d.stateFile
	}
	return filepath.Join(d.cfg.WorkDir, ".state", "sandboxes.json")
}

// loadStateFile reads gVisor records from the shared state store.
func (d *GVisorDriver) loadStateFile() (map[string]*gvisorState, error) {
	if d.stateStore == nil {
		return map[string]*gvisorState{}, nil
	}
	return d.stateStore.LoadClass(GVisorRuntimeClass)
}

// saveStateLocked replaces this driver's records in the shared state store.
// The caller holds d.mu.
func (d *GVisorDriver) saveStateLocked() error {
	if d.stateStore == nil {
		return nil
	}
	for id, st := range d.states {
		if st != nil && st.RuntimeClass == "" {
			st.RuntimeClass = GVisorRuntimeClass
		}
		_ = id
	}
	return d.stateStore.ReplaceClass(GVisorRuntimeClass, d.states)
}

func (d *GVisorDriver) holderVolumePaths(podUID string) (workspace, agentHome string, err error) {
	roots := []string{d.cfg.KubeletPodsDir}
	if d.cfg.KubeletPodsDir == "/var/lib/kubelet/pods" {
		roots = append(roots, "/vol2/rancher/k3s/agent/kubelet/pods")
	}
	for _, root := range roots {
		podDir := filepath.Join(root, podUID, "volumes", "kubernetes.io~empty-dir")
		ws := filepath.Join(podDir, "workspace")
		ah := filepath.Join(podDir, "agent-home")
		if st, e1 := os.Stat(ws); e1 == nil && st.IsDir() {
			if st2, e2 := os.Stat(ah); e2 == nil && st2.IsDir() {
				return ws, ah, nil
			}
		}
		// Fallback: discover by matching the template's volume names.
		if entries, e := os.ReadDir(podDir); e == nil {
			for _, ent := range entries {
				name := ent.Name()
				switch {
				case strings.Contains(name, "workspace"):
					ws = filepath.Join(podDir, name)
				case strings.Contains(name, "agent-home"):
					ah = filepath.Join(podDir, name)
				}
			}
			if st, e1 := os.Stat(ws); e1 == nil && st.IsDir() {
				if st2, e2 := os.Stat(ah); e2 == nil && st2.IsDir() {
					return ws, ah, nil
				}
			}
		}
	}
	return "", "", fmt.Errorf("holder pod emptyDir volumes not found for pod UID %s under %s", podUID, d.cfg.KubeletPodsDir)
}

// findHolderPID locates a process in the Holder Pod cgroup and returns its PID
// (used for /proc/<pid>/ns/net). The agent runs with hostPID=true.
func (d *GVisorDriver) findHolderPID(podUID string) (int, error) {
	norm := "pod" + strings.ReplaceAll(podUID, "-", "_")
	raw := podUID
	hostNet, _ := os.Readlink("/proc/1/ns/net")
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, err
	}
	var candidates []int
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cgroup"))
		if err != nil {
			continue
		}
		cg := string(b)
		if strings.Contains(cg, norm) || strings.Contains(cg, raw) {
			if _, err := os.Stat(filepath.Join("/proc", e.Name(), "ns", "net")); err == nil {
				candidates = append(candidates, pid)
			}
		}
	}
	if len(candidates) == 0 {
		return 0, fmt.Errorf("no process found for holder pod UID %s", podUID)
	}
	sort.Ints(candidates)
	for _, pid := range candidates {
		link, _ := os.Readlink(fmt.Sprintf("/proc/%d/ns/net", pid))
		if link != "" && link != hostNet {
			return pid, nil
		}
	}
	return candidates[0], nil
}

func clearDir(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func prepareHolderEmptyDirs(workspace, agentHome string, clear bool) error {
	for _, dir := range []string{workspace, agentHome} {
		if clear {
			if err := clearDir(dir); err != nil {
				return err
			}
		} else if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		if err := os.Chown(dir, 1000, 1000); err != nil {
			return fmt.Errorf("chown %s: %w", dir, err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			return err
		}
	}
	return nil
}

func (d *GVisorDriver) mountRootfsOverlay(ctx context.Context, workDir string) (upper, merged string, err error) {
	upper = filepath.Join(workDir, "upper")
	work := filepath.Join(workDir, "work")
	merged = filepath.Join(workDir, "rootfs")
	for _, p := range []string{upper, work, merged} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			return "", "", err
		}
		_ = os.Chmod(p, 0o755)
	}
	if st, serr := os.Stat(filepath.Join(d.cfg.ImageRootfs, "opt", "claude", "server.mjs")); serr != nil || st.IsDir() {
		return "", "", fmt.Errorf("%s: %s", overlayLowerMissing, d.cfg.ImageRootfs)
	}
	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", d.cfg.ImageRootfs, upper, work)
	if _, err := runCmd(ctx, 15*time.Second, "mount", "-t", "overlay", "overlay", "-o", opts, merged); err != nil {
		return "", "", fmt.Errorf("mount overlayfs: %w", err)
	}
	_ = os.Chmod(merged, 0o755)
	return upper, merged, nil
}

func unmountRootfsOverlay(merged string) {
	if merged == "" {
		return
	}
	_ = exec.Command("umount", "-l", merged).Run()
}

func writeFileMode(path, content string, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(content), mode)
}

func buildSandboxEnv(extra map[string]string) []string {
	env := map[string]string{
		"PATH":                         "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		"HOSTNAME":                     "sandbox",
		"HOME":                         "/agent-home",
		"NODE_VERSION":                 "22.24.0",
		"YARN_VERSION":                 "1.22.22",
		"NODE_ENV":                     "production",
		"DEBIAN_FRONTEND":              "noninteractive",
		"SANDBOX_BASE_DIR":             "/workspace",
		"SANDBOX_EXEC_TIMEOUT_SECONDS": "600",
		"CCS_INNER_SANDBOX":            "off",
		"SANDBOX_IDLE_TIMEOUT_SECONDS": "0",
	}
	for k, v := range extra {
		if strings.TrimSpace(k) != "" {
			env[k] = v
		}
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

func (d *GVisorDriver) writeOCIBundle(workDir, mergedRootfs, workspace, agentHome, sandboxNetNS, cgroupOciPath string, cfg SandboxConfig, extraEnv map[string]string) (string, error) {
	cfgDir := filepath.Join(workDir, "cfg")
	if err := writeFileMode(filepath.Join(cfgDir, "hosts"), "127.0.0.1 localhost\n"+FixedGuestIP+" sandbox\n", 0o644); err != nil {
		return "", err
	}
	if err := writeFileMode(filepath.Join(cfgDir, "hostname"), "sandbox\n", 0o644); err != nil {
		return "", err
	}
	resolv := "nameserver 10.43.0.10\nsearch default.svc.cluster.local svc.cluster.local cluster.local\noptions ndots:4\n"
	if b, rerr := os.ReadFile("/etc/resolv.conf"); rerr == nil && strings.Contains(string(b), "nameserver") {
		// Inherit the kubelet-provided cluster DNS search domains/options from
		// the agent Pod (dnsPolicy ClusterFirstWithHostNet), so short service
		// names like ccs-gateway.default.svc resolve inside the sandbox.
		resolv = string(b)
		if !strings.HasSuffix(resolv, "\n") {
			resolv += "\n"
		}
	}
	if err := writeFileMode(filepath.Join(cfgDir, "resolv.conf"), resolv, 0o644); err != nil {
		return "", err
	}
	memMB := cfg.MemoryLimitMB
	if memMB <= 0 {
		memMB = 4096
	}
	memBytes := int64(memMB) * 1024 * 1024
	cpu := map[string]any{"shares": 512, "period": 100000}
	if quota := cpuQuotaMicros(cfg.CPULimit, 100000); quota > 0 {
		cpu["quota"] = quota
	}
	mounts := []map[string]any{
		{"destination": "/proc", "type": "proc", "source": "proc", "options": []string{"nosuid", "noexec", "nodev"}},
		{"destination": "/dev", "type": "tmpfs", "source": "tmpfs", "options": []string{"nosuid", "strictatime", "mode=755", "size=65536k"}},
		{"destination": "/dev/pts", "type": "devpts", "source": "devpts", "options": []string{"nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620", "gid=5"}},
		{"destination": "/dev/mqueue", "type": "mqueue", "source": "mqueue", "options": []string{"nosuid", "noexec", "nodev"}},
		{"destination": "/sys", "type": "sysfs", "source": "sysfs", "options": []string{"nosuid", "noexec", "nodev", "ro"}},
		{"destination": "/sys/fs/cgroup", "type": "cgroup", "source": "cgroup", "options": []string{"nosuid", "noexec", "nodev", "relatime", "ro"}},
		{"destination": "/workspace", "type": "bind", "source": workspace, "options": []string{"rbind", "rprivate", "rw"}},
		{"destination": "/agent-home", "type": "bind", "source": agentHome, "options": []string{"rbind", "rprivate", "rw"}},
		{"destination": "/etc/hosts", "type": "bind", "source": filepath.Join(cfgDir, "hosts"), "options": []string{"rbind", "rprivate", "rw"}},
		{"destination": "/etc/hostname", "type": "bind", "source": filepath.Join(cfgDir, "hostname"), "options": []string{"rbind", "rprivate", "rw"}},
		{"destination": "/etc/resolv.conf", "type": "bind", "source": filepath.Join(cfgDir, "resolv.conf"), "options": []string{"rbind", "rprivate", "rw"}},
		// Candidate 1: Sentry-native tmpfs at /tmp (checkpointable, never hits
		// overlay2 or fnOS trimacl).
		{"destination": "/tmp", "type": "tmpfs", "source": "tmpfs", "options": []string{"nosuid", "nodev", "mode=1777", "size=256m"}},
	}
	spec := map[string]any{
		"ociVersion": "1.3.0",
		"process": map[string]any{
			"terminal":        false,
			"user":            map[string]any{"uid": 1000, "gid": 1000, "additionalGids": []int{1000}},
			"args":            []string{"/usr/local/bin/entrypoint.sh"},
			"env":             buildSandboxEnv(extraEnv),
			"cwd":             "/workspace",
			"capabilities":    map[string]any{},
			"noNewPrivileges": true,
		},
		"root":   map[string]any{"path": mergedRootfs, "readonly": false},
		"mounts": mounts,
		"linux": map[string]any{
			"resources": map[string]any{
				"devices": []map[string]any{{"allow": false, "access": "rwm"}},
				"memory":  map[string]any{"limit": memBytes, "swap": memBytes},
				"cpu":     cpu,
				"unified": map[string]any{"memory.low": "0", "memory.min": "0", "memory.oom.group": "1", "memory.swap.max": "0"},
			},
			"namespaces": []map[string]any{
				{"type": "pid"},
				{"type": "ipc"},
				{"type": "uts"},
				{"type": "mount"},
				{"type": "network", "path": sandboxNetNS},
				{"type": "cgroup"},
			},
			"maskedPaths": []string{
				"/proc/acpi", "/proc/asound", "/proc/kcore", "/proc/keys",
				"/proc/latency_stats", "/proc/sched_debug", "/proc/scsi",
				"/proc/timer_list", "/proc/timer_stats", "/sys/firmware",
				"/sys/devices/virtual/powerpc", "/sys/devices/virtual/powercap",
			},
			"readonlyPaths": []string{"/proc/bus", "/proc/fs", "/proc/irq", "/proc/sys", "/proc/sysrq-trigger"},
		},
	}
	if strings.TrimSpace(cgroupOciPath) != "" {
		spec["linux"].(map[string]any)["cgroupsPath"] = cgroupOciPath
	}
	bundle := filepath.Join(workDir, "bundle")
	if err := os.MkdirAll(bundle, 0o755); err != nil {
		return "", err
	}
	b, err := json.MarshalIndent(spec, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(bundle, "config.json"), b, 0o644); err != nil {
		return "", err
	}
	return bundle, nil
}

func (d *GVisorDriver) runsc(ctx context.Context, timeout time.Duration, args ...string) (int, string, error) {
	all := []string{
		"--root=" + d.cfg.RunscRoot,
		"--platform=systrap",
		"--network=sandbox",
		"--directfs=true",
		"--overlay2=" + GVisorOverlay2Flag,
	}
	all = append(all, args...)
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// stdout/stderr go to files: detached sandboxes inherit stdio fds, and
	// pipes would keep command wait blocked until the sandbox exits.
	logDir := filepath.Join(d.cfg.WorkDir, ".logs")
	_ = os.MkdirAll(logDir, 0o755)
	fname := fmt.Sprintf("runsc-%d.log", time.Now().UnixNano())
	lf, err := os.Create(filepath.Join(logDir, fname))
	if err != nil {
		return -1, "", err
	}
	defer lf.Close()
	cmd := exec.CommandContext(cctx, d.runscPath(), all...)
	cmd.Stdout = lf
	cmd.Stderr = lf
	err = cmd.Run()
	lf.Close()
	out, _ := os.ReadFile(filepath.Join(logDir, fname))
	_ = os.Remove(filepath.Join(logDir, fname))
	rc := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			rc = ee.ExitCode()
		} else {
			rc = -1
		}
		if cctx.Err() != nil {
			err = fmt.Errorf("runsc timed out: %w", cctx.Err())
		}
	}
	return rc, string(out), err
}

func (d *GVisorDriver) waitHealthy(ctx context.Context, holderPID int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := runInHolderNetns(ctx, holderPID, d.exePath, "healthcheck", "http://"+FixedGuestIP+":8888/healthz"); err == nil {
			return nil
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	return fmt.Errorf("sandbox health check timed out after %s: %v", timeout, lastErr)
}

func (d *GVisorDriver) quiesce(ctx context.Context, holderPID int) error {
	if !holderAlive(holderPID) {
		return fmt.Errorf("holder pod process %d is gone", holderPID)
	}
	if _, err := runInHolderNetns(ctx, holderPID, d.exePath, "quiesce", "http://"+FixedGuestIP+":8888/v1/runtime/quiesce"); err != nil {
		return fmt.Errorf("quiesce sandbox: %w", err)
	}
	time.Sleep(30 * time.Millisecond)
	return nil
}

func (d *GVisorDriver) BootFresh(ctx context.Context, req BootFreshRequest) (SandboxResult, error) {
	start := time.Now()
	if strings.TrimSpace(req.RuntimeSandboxID) == "" {
		return SandboxResult{}, fmt.Errorf("runtime_sandbox_id is required")
	}
	rc := strings.TrimSpace(req.RuntimeClass)
	if rc == "" {
		rc = GVisorRuntimeClass
	}
	if rc != GVisorRuntimeClass {
		return SandboxResult{}, fmt.Errorf("runtime_class %q is not supported by the M2 gVisor driver (kata-qemu memory is M3)", rc)
	}
	if req.Holder.PodUID == "" || req.Holder.PodIP == "" {
		return SandboxResult{}, fmt.Errorf("holder pod uid/ip are required")
	}
	holderPID, err := d.findHolderPID(req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	workspace, agentHome, err := d.holderVolumePaths(req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	sliceDir, sliceBase, err := d.holderPodCgroup(holderPID, req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	cgroupOci, cgroupHost := d.sandboxCgroupPaths(sliceDir, sliceBase, req.RuntimeSandboxID)
	if err := prepareHolderEmptyDirs(workspace, agentHome, true); err != nil {
		return SandboxResult{}, err
	}
	workDir, _ := d.sandboxPaths(req.RuntimeSandboxID)
	if err := os.RemoveAll(workDir); err != nil {
		return SandboxResult{}, err
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return SandboxResult{}, err
	}
	netState, err := setupFixedIPNetns(ctx, holderPID, req.Holder.PodIP, req.RuntimeSandboxID)
	if err != nil {
		_ = os.RemoveAll(workDir)
		return SandboxResult{}, err
	}
	cleanup := func() {
		cleanupFixedIPNetns(context.Background(), netState)
		cleanupCgroupPath(cgroupHost)
		unmountRootfsOverlay(filepath.Join(workDir, "rootfs"))
		_ = os.RemoveAll(workDir)
	}
	_, merged, err := d.mountRootfsOverlay(ctx, workDir)
	if err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	bundle, err := d.writeOCIBundle(workDir, merged, workspace, agentHome, netState.SandboxPath, cgroupOci, req.SandboxConfig, req.Env)
	if err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	code, out, err := d.runsc(ctx, 30*time.Second, "run", "--bundle="+bundle, "--detach", req.RuntimeSandboxID)
	if err != nil || code != 0 {
		cleanup()
		return SandboxResult{}, fmt.Errorf("runsc run failed rc=%d err=%v out=%s", code, err, strings.TrimSpace(out))
	}
	if err := d.waitHealthy(ctx, holderPID, 15*time.Second); err != nil {
		_, _, _ = d.runsc(ctx, 10*time.Second, "delete", "--force", req.RuntimeSandboxID)
		cleanup()
		return SandboxResult{}, err
	}
	if err := verifySandboxCgroup(cgroupHost); err != nil {
		_, _, _ = d.runsc(ctx, 10*time.Second, "delete", "--force", req.RuntimeSandboxID)
		cleanup()
		return SandboxResult{}, fmt.Errorf("holder cgroup placement check: %w", err)
	}
	ver, _ := d.probeRunscVersion(ctx)
	if ver == "" {
		ver = "runsc-release-20261214.0+spec=1.2.1+platform=systrap+rootfs_mode=" + GVisorRootfsMode
	}
	now := time.Now().UTC()
	st := &gvisorState{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     rc,
		Fidelity:         req.Fidelity,
		WorkDir:          workDir,
		Net:              netState,
		Holder:           req.Holder,
		HolderPID:        holderPID,
		HolderWorkspace:  workspace,
		HolderAgentHome:  agentHome,
		Mounted:          true,
		RuntimeVersion:   ver,
		Arch:             runtime.GOARCH,
		ImageDigest:      d.readImageDigest(),
		BuildTag:         d.readBuildTag(),
		CgroupPath:       cgroupHost,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if ls, lerr := d.lookupRunscContainer(ctx, req.RuntimeSandboxID); lerr == nil {
		st.SandboxPID = ls.PID
	}
	d.mu.Lock()
	d.states[req.RuntimeSandboxID] = st
	perr := d.saveStateLocked()
	if perr != nil {
		delete(d.states, req.RuntimeSandboxID)
	}
	d.mu.Unlock()
	if perr != nil {
		_, _, _ = d.runsc(ctx, 10*time.Second, "delete", "--force", req.RuntimeSandboxID)
		cleanup()
		return SandboxResult{}, fmt.Errorf("persist runtime state: %w", perr)
	}
	return SandboxResult{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     rc,
		RuntimeVersion:   st.RuntimeVersion,
		Arch:             st.Arch,
		ImageDigest:      st.ImageDigest,
		BuildTag:         st.BuildTag,
		RootfsMode:       GVisorRootfsMode,
		CacheHit:         false,
		DurationMs:       time.Since(start).Milliseconds(),
	}, nil
}

func findArtifact(m *SnapshotManifest, name string) (Artifact, bool) {
	for _, a := range m.Artifacts {
		if a.Name == name {
			return a, true
		}
	}
	return Artifact{}, false
}

func (d *GVisorDriver) fetchManifest(ctx context.Context, manifestURI string) (*SnapshotManifest, error) {
	raw, err := d.s3.GetBytes(ctx, manifestURI)
	if err != nil {
		return nil, err
	}
	var m SnapshotManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%w: manifest parse: %v", ErrCorruptSnapshot, err)
	}
	if m.SchemaVersion != 1 {
		return nil, fmt.Errorf("unsupported snapshot manifest schema %d", m.SchemaVersion)
	}
	return &m, nil
}

func (d *GVisorDriver) downloadArtifact(ctx context.Context, m *SnapshotManifest, name, dest string) (Artifact, string, error) {
	art, ok := findArtifact(m, name)
	if !ok {
		return Artifact{}, "", fmt.Errorf("%w: manifest missing artifact %s", ErrSnapshotNotFound, name)
	}
	if _, err := d.s3.GetFile(ctx, art.URI, dest, art.SHA256, art.SizeBytes); err != nil {
		return art, dest, err
	}
	return art, dest, nil
}

func (d *GVisorDriver) Restore(ctx context.Context, req RestoreRequest) (SandboxResult, error) {
	start := time.Now()
	if strings.TrimSpace(req.RuntimeSandboxID) == "" || strings.TrimSpace(req.ManifestURI) == "" {
		return SandboxResult{}, fmt.Errorf("runtime_sandbox_id and manifest_uri are required")
	}
	rc := strings.TrimSpace(req.RuntimeClass)
	if rc == "" {
		rc = GVisorRuntimeClass
	}
	if rc != GVisorRuntimeClass {
		return SandboxResult{}, fmt.Errorf("runtime_class %q is not supported by the M2 gVisor driver", rc)
	}
	if req.Holder.PodUID == "" || req.Holder.PodIP == "" {
		return SandboxResult{}, fmt.Errorf("holder pod uid/ip are required")
	}
	manifest, err := d.fetchManifest(ctx, req.ManifestURI)
	if err != nil {
		return SandboxResult{}, err
	}
	holderPID, err := d.findHolderPID(req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	workspace, agentHome, err := d.holderVolumePaths(req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	sliceDir, sliceBase, err := d.holderPodCgroup(holderPID, req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	cgroupOci, cgroupHost := d.sandboxCgroupPaths(sliceDir, sliceBase, req.RuntimeSandboxID)
	if err := prepareHolderEmptyDirs(workspace, agentHome, true); err != nil {
		return SandboxResult{}, err
	}
	workDir, _ := d.sandboxPaths(req.RuntimeSandboxID)
	if err := os.RemoveAll(workDir); err != nil {
		return SandboxResult{}, err
	}
	for _, p := range []string{workDir, filepath.Join(workDir, "upper"), filepath.Join(workDir, "work"), filepath.Join(workDir, "rootfs"), filepath.Join(workDir, "staging", "gvisor"), filepath.Join(workDir, "staging", "dl")} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			return SandboxResult{}, err
		}
		_ = os.Chmod(p, 0o755)
	}
	stagingGY := filepath.Join(workDir, "staging", "gvisor")
	dlDir := filepath.Join(workDir, "staging", "dl")
	var netState *NetNSState
	cleanup := func() {
		if netState != nil {
			cleanupFixedIPNetns(context.Background(), netState)
		}
		cleanupCgroupPath(cgroupHost)
		unmountRootfsOverlay(filepath.Join(workDir, "rootfs"))
		_ = os.RemoveAll(workDir)
	}

	// gVisor checkpoint images: fetch (sha-verified) and decompress.
	needed := []struct{ name, raw string }{
		{"gvisor/checkpoint.img.zst", "checkpoint.img"},
		{"gvisor/pages.img.zst", "pages.img"},
		{"gvisor/pages_meta.img.zst", "pages_meta.img"},
	}
	for i, item := range needed {
		if _, ok := findArtifact(manifest, item.name); !ok {
			if i == 2 {
				continue // pages_meta is optional on some checkpoints
			}
			cleanup()
			return SandboxResult{}, fmt.Errorf("%w: manifest missing artifact %s", ErrSnapshotNotFound, item.name)
		}
		dl := filepath.Join(dlDir, filepath.Base(item.name))
		if _, _, err := d.downloadArtifact(ctx, manifest, item.name, dl); err != nil {
			cleanup()
			return SandboxResult{}, err
		}
		if err := decompressZstd(ctx, dl, filepath.Join(stagingGY, item.raw)); err != nil {
			cleanup()
			return SandboxResult{}, err
		}
	}
	// fs/rootfs-upper.tar.zst -> fresh upperdir.
	ruDl := filepath.Join(dlDir, "rootfs-upper.tar.zst")
	if _, _, err := d.downloadArtifact(ctx, manifest, "fs/rootfs-upper.tar.zst", ruDl); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	if err := extractTarZstd(ctx, ruDl, filepath.Join(workDir, "upper")); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	// fs/agent-home.tar.zst -> Holder Pod /agent-home emptyDir.
	if _, ok := findArtifact(manifest, "fs/agent-home.tar.zst"); ok {
		ahDl := filepath.Join(dlDir, "agent-home.tar.zst")
		if _, _, err := d.downloadArtifact(ctx, manifest, "fs/agent-home.tar.zst", ahDl); err != nil {
			cleanup()
			return SandboxResult{}, err
		}
		if err := extractTarZstd(ctx, ahDl, agentHome); err != nil {
			cleanup()
			return SandboxResult{}, err
		}
		_ = os.Chown(agentHome, 1000, 1000)
		_ = os.Chmod(agentHome, 0o755)
	}
	// Mount the fresh overlay rootfs on the host ext4 work dir.
	work := filepath.Join(workDir, "work")
	merged := filepath.Join(workDir, "rootfs")
	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", d.cfg.ImageRootfs, filepath.Join(workDir, "upper"), work)
	if _, err := runCmd(ctx, 15*time.Second, "mount", "-t", "overlay", "overlay", "-o", opts, merged); err != nil {
		cleanup()
		return SandboxResult{}, fmt.Errorf("mount overlayfs: %w", err)
	}
	_ = os.Chmod(merged, 0o755)
	netState, err = setupFixedIPNetns(ctx, holderPID, req.Holder.PodIP, req.RuntimeSandboxID)
	if err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	bundle, err := d.writeOCIBundle(workDir, merged, workspace, agentHome, netState.SandboxPath, cgroupOci, req.SandboxConfig, req.Env)
	if err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	code, out, err := d.runsc(ctx, 60*time.Second, "restore", "--image-path="+stagingGY, "--bundle="+bundle, "--detach", req.RuntimeSandboxID)
	if err != nil || code != 0 {
		cleanup()
		return SandboxResult{}, fmt.Errorf("runsc restore failed rc=%d err=%v out=%s", code, err, strings.TrimSpace(out))
	}
	if err := d.waitHealthy(ctx, holderPID, 15*time.Second); err != nil {
		_, _, _ = d.runsc(ctx, 10*time.Second, "delete", "--force", req.RuntimeSandboxID)
		cleanup()
		return SandboxResult{}, err
	}
	if err := verifySandboxCgroup(cgroupHost); err != nil {
		_, _, _ = d.runsc(ctx, 10*time.Second, "delete", "--force", req.RuntimeSandboxID)
		cleanup()
		return SandboxResult{}, fmt.Errorf("holder cgroup placement check: %w", err)
	}
	ver := manifest.RuntimeVersion
	if ver == "" {
		ver, _ = d.probeRunscVersion(ctx)
	}
	now := time.Now().UTC()
	st := &gvisorState{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     rc,
		Fidelity:         req.Fidelity,
		WorkDir:          workDir,
		Net:              netState,
		Holder:           req.Holder,
		HolderPID:        holderPID,
		HolderWorkspace:  workspace,
		HolderAgentHome:  agentHome,
		Mounted:          true,
		RuntimeVersion:   ver,
		Arch:             runtime.GOARCH,
		ImageDigest:      d.readImageDigest(),
		BuildTag:         d.readBuildTag(),
		CgroupPath:       cgroupHost,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
	if ls, lerr := d.lookupRunscContainer(ctx, req.RuntimeSandboxID); lerr == nil {
		st.SandboxPID = ls.PID
	}
	d.mu.Lock()
	d.states[req.RuntimeSandboxID] = st
	perr := d.saveStateLocked()
	if perr != nil {
		delete(d.states, req.RuntimeSandboxID)
	}
	d.mu.Unlock()
	if perr != nil {
		_, _, _ = d.runsc(ctx, 10*time.Second, "delete", "--force", req.RuntimeSandboxID)
		cleanup()
		return SandboxResult{}, fmt.Errorf("persist runtime state: %w", perr)
	}
	_ = os.RemoveAll(dlDir)
	return SandboxResult{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     rc,
		RuntimeVersion:   st.RuntimeVersion,
		Arch:             st.Arch,
		ImageDigest:      st.ImageDigest,
		BuildTag:         st.BuildTag,
		RootfsMode:       GVisorRootfsMode,
		CacheHit:         false,
		DurationMs:       time.Since(start).Milliseconds(),
	}, nil
}

func (d *GVisorDriver) Checkpoint(ctx context.Context, req CheckpointRequest) (SandboxResult, error) {
	start := time.Now()
	if strings.TrimSpace(req.RuntimeSandboxID) == "" || strings.TrimSpace(req.SnapshotID) == "" {
		return SandboxResult{}, fmt.Errorf("runtime_sandbox_id and snapshot_id are required")
	}
	d.mu.Lock()
	st := d.states[req.RuntimeSandboxID]
	d.mu.Unlock()
	if st == nil {
		return SandboxResult{}, fmt.Errorf("unknown runtime sandbox %q", req.RuntimeSandboxID)
	}
	if err := d.quiesce(ctx, st.HolderPID); err != nil {
		return SandboxResult{}, err
	}
	stagingRoot := filepath.Join(st.WorkDir, "staging-"+req.SnapshotID)
	_ = os.RemoveAll(stagingRoot)
	gvisorDir := filepath.Join(stagingRoot, "gvisor")
	outGY := filepath.Join(stagingRoot, "out", "gvisor")
	outFS := filepath.Join(stagingRoot, "out", "fs")
	for _, p := range []string{gvisorDir, outGY, outFS} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			return SandboxResult{}, err
		}
	}
	fail := func(err error) (SandboxResult, error) {
		_ = os.RemoveAll(stagingRoot)
		return SandboxResult{}, err
	}
	code, out, err := d.runsc(ctx, 60*time.Second, "checkpoint", "--image-path="+gvisorDir, "--compression=none", req.RuntimeSandboxID)
	if err != nil || code != 0 {
		return fail(fmt.Errorf("runsc checkpoint failed rc=%d err=%v out=%s", code, err, strings.TrimSpace(out)))
	}
	// Compress the raw checkpoint files.
	rawNames := []string{"checkpoint.img", "pages.img", "pages_meta.img"}
	for i, raw := range rawNames {
		rawPath := filepath.Join(gvisorDir, raw)
		if _, serr := os.Stat(rawPath); serr != nil {
			if i == 2 {
				continue
			}
			return fail(fmt.Errorf("checkpoint missing %s", raw))
		}
		if err := compressZstd(ctx, rawPath, filepath.Join(outGY, raw+".zst")); err != nil {
			return fail(err)
		}
	}
	// Host upperdir -> fs/rootfs-upper.tar.zst (Candidate 1).
	if err := archiveTarZstd(ctx, filepath.Join(st.WorkDir, "upper"), filepath.Join(outFS, "rootfs-upper.tar.zst")); err != nil {
		return fail(fmt.Errorf("archive rootfs upper: %w", err))
	}
	// /agent-home emptyDir -> fs/agent-home.tar.zst.
	if err := archiveTarZstd(ctx, st.HolderAgentHome, filepath.Join(outFS, "agent-home.tar.zst")); err != nil {
		return fail(fmt.Errorf("archive agent-home: %w", err))
	}

	// Upload artifacts, compute checksums, then upload manifest last.
	baseKey := fmt.Sprintf("actor-snapshots/tenants/%s/actors/%s/%s",
		safeKeyPart(req.TenantID), safeKeyPart(req.ActorID), safeKeyPart(req.SnapshotID))
	type localArtifact struct {
		name, path string
	}
	locals := []localArtifact{
		{"gvisor/checkpoint.img.zst", filepath.Join(outGY, "checkpoint.img.zst")},
		{"gvisor/pages.img.zst", filepath.Join(outGY, "pages.img.zst")},
	}
	if _, err := os.Stat(filepath.Join(outGY, "pages_meta.img.zst")); err == nil {
		locals = append(locals, localArtifact{"gvisor/pages_meta.img.zst", filepath.Join(outGY, "pages_meta.img.zst")})
	}
	locals = append(locals,
		localArtifact{"fs/rootfs-upper.tar.zst", filepath.Join(outFS, "rootfs-upper.tar.zst")},
		localArtifact{"fs/agent-home.tar.zst", filepath.Join(outFS, "agent-home.tar.zst")},
	)
	var arts []Artifact
	var totalBytes int64
	for _, la := range locals {
		sha, sz, err := sha256File(la.path)
		if err != nil {
			return fail(err)
		}
		key := baseKey + "/" + la.name
		uri, _, err := d.s3.PutFile(ctx, key, la.path)
		if err != nil {
			return fail(fmt.Errorf("upload %s: %w", la.name, err))
		}
		arts = append(arts, Artifact{Name: la.name, URI: uri, SizeBytes: sz, SHA256: sha})
		totalBytes += sz
	}
	manifest := SnapshotManifest{
		SchemaVersion:              1,
		SnapshotID:                 req.SnapshotID,
		Kind:                       "actor",
		TenantID:                   req.TenantID,
		ActorID:                    req.ActorID,
		SessionID:                  req.SessionID,
		Fidelity:                   req.Fidelity,
		RuntimeClass:               GVisorRuntimeClass,
		RuntimeVersion:             st.RuntimeVersion,
		Arch:                       st.Arch,
		ImageDigest:                st.ImageDigest,
		BuildTag:                   st.BuildTag,
		SandboxConfigHash:          req.SandboxConfigHash,
		HardwareProfile:            map[string]any{"vcpus": 2, "memory_mb": 4096, "cpu_model": "host", "machine_type": "systrap"},
		WorkspaceID:                req.WorkspaceID,
		WorkspaceVersionAtCapture:  req.WorkspaceVersionAtCapture,
		CheckpointVersionAtCapture: req.CheckpointVersionAtCapture,
		Compression:                "zstd",
		TotalBytes:                 totalBytes,
		Artifacts:                  arts,
		CreatedAt:                  time.Now().UTC(),
	}
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		return fail(err)
	}
	manifestURI, err := d.s3.PutBytes(ctx, baseKey+"/manifest.json", rawManifest)
	if err != nil {
		return fail(fmt.Errorf("upload manifest: %w", err))
	}
	_ = os.RemoveAll(stagingRoot)
	now := time.Now().UTC()
	d.mu.Lock()
	if cur := d.states[req.RuntimeSandboxID]; cur != nil {
		cur.LastCheckpointID = req.SnapshotID
		cur.LastCheckpointAt = &now
		cur.UpdatedAt = now
		if serr := d.saveStateLocked(); serr != nil {
			log.Printf("[driver] persist checkpoint state %s: %v", req.RuntimeSandboxID, serr)
		}
	}
	d.mu.Unlock()
	return SandboxResult{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     GVisorRuntimeClass,
		RuntimeVersion:   st.RuntimeVersion,
		Arch:             st.Arch,
		ImageDigest:      st.ImageDigest,
		BuildTag:         st.BuildTag,
		RootfsMode:       GVisorRootfsMode,
		CacheHit:         false,
		DurationMs:       time.Since(start).Milliseconds(),
		ManifestURI:      manifestURI,
		SizeBytes:        totalBytes,
		Artifacts:        arts,
	}, nil
}

func safeKeyPart(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "unknown"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

type runscContainerInfo struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	PID        int    `json:"pid"`
	Bundle     string `json:"bundle"`
	OCIVersion string `json:"ociVersion,omitempty"`
}

func (d *GVisorDriver) listRunscContainers(ctx context.Context) ([]runscContainerInfo, error) {
	code, out, err := d.runsc(ctx, 10*time.Second, "list", "--format=json")
	if err != nil || code != 0 {
		return nil, fmt.Errorf("runsc list failed rc=%d err=%v out=%s", code, err, strings.TrimSpace(out))
	}
	trimmed := strings.TrimSpace(out)
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	start := strings.Index(trimmed, "[")
	end := strings.LastIndex(trimmed, "]")
	if start < 0 || end < start {
		if strings.Contains(trimmed, "null") {
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected runsc list output: %q", trimmed)
	}
	var list []runscContainerInfo
	if jerr := json.Unmarshal([]byte(trimmed[start:end+1]), &list); jerr != nil {
		return nil, fmt.Errorf("parse runsc list output: %w", jerr)
	}
	return list, nil
}

func (d *GVisorDriver) lookupRunscContainer(ctx context.Context, id string) (runscContainerInfo, error) {
	list, err := d.listRunscContainers(ctx)
	if err != nil {
		return runscContainerInfo{}, err
	}
	for _, c := range list {
		if c.ID == id {
			return c, nil
		}
	}
	return runscContainerInfo{}, fmt.Errorf("sandbox %s not found in runsc list", id)
}

func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	_, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
	return err == nil
}

func isOwnedSandboxName(name string) bool {
	return strings.HasPrefix(name, "rsb-") || strings.HasPrefix(name, "ccs-")
}

func isOwnedWorkdirName(name string) bool {
	if name == "" || name == "." || name == ".." || name == ".state" || name == ".logs" || name == "null-netns" {
		return false
	}
	return isOwnedSandboxName(name) || strings.HasPrefix(name, ".apply-")
}

func (d *GVisorDriver) isOwnedRunscID(id, bundle string) bool {
	if isOwnedSandboxName(id) {
		return true
	}
	if bundle == "" {
		return false
	}
	w := filepath.Clean(d.cfg.WorkDir)
	b := filepath.Clean(bundle)
	return b == w || strings.HasPrefix(b, w+string(os.PathSeparator))
}

// repairNetnsPath re-establishes the /run/netns/<name> bind mount for a
// surviving sandbox after the runtime-agent container restarted (its mount
// namespace and thus the original ip-netns mount are gone). The sandbox
// process's network namespace keeps the namespace alive.
func (d *GVisorDriver) repairNetnsPath(ctx context.Context, netnsPath string, sandboxPID int) error {
	if strings.TrimSpace(netnsPath) == "" || sandboxPID <= 0 {
		return fmt.Errorf("netns path or sandbox pid missing")
	}
	procNS := fmt.Sprintf("/proc/%d/ns/net", sandboxPID)
	fiProc, err := os.Stat(procNS)
	if err != nil {
		return fmt.Errorf("stat %s: %w", procNS, err)
	}
	if fiPath, serr := os.Stat(netnsPath); serr == nil && os.SameFile(fiPath, fiProc) {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(netnsPath), 0o755); err != nil {
		return err
	}
	if _, serr := os.Lstat(netnsPath); serr != nil {
		f, oerr := os.OpenFile(netnsPath, os.O_CREATE|os.O_RDWR, 0o644)
		if oerr != nil {
			return oerr
		}
		_ = f.Close()
	}
	if _, merr := runCmd(ctx, 5*time.Second, "mount", "--bind", procNS, netnsPath); merr != nil {
		return merr
	}
	fiAfter, aerr := os.Stat(netnsPath)
	if aerr != nil || !os.SameFile(fiAfter, fiProc) {
		return fmt.Errorf("netns bind mount %s did not match %s", netnsPath, procNS)
	}
	return nil
}

func (d *GVisorDriver) cleanupStaleStateEntry(ctx context.Context, id string, st *gvisorState) {
	if st != nil && st.Holder.PodUID != "" {
		if hpid, err := d.lookupHolderPID(st.Holder.PodUID); err == nil {
			st.HolderPID = hpid
			if st.Net != nil {
				st.Net.HolderPID = hpid
			}
		}
	}
	_, out, err := d.runsc(ctx, 15*time.Second, "delete", "--force", id)
	if err != nil {
		log.Printf("[driver] reconcile delete sandbox %s: %v %s", id, err, strings.TrimSpace(out))
	}
	if st != nil && st.Net != nil {
		cleanupFixedIPNetns(ctx, st.Net)
		d.cleanupLocalNetnsPath(st.Net.SandboxNS, st.Net.SandboxPath)
	} else {
		ns := "ccs-" + netShortID(id)
		d.cleanupLocalNetnsPath(ns, "")
	}
	workDir := ""
	if st != nil {
		cleanupCgroupPath(st.CgroupPath)
		workDir = st.WorkDir
	}
	if workDir == "" {
		workDir = filepath.Join(d.cfg.WorkDir, id)
	}
	unmountRootfsOverlay(filepath.Join(workDir, "rootfs"))
	_ = os.RemoveAll(workDir)
}

func scanCgroupSandboxDirs(root string) []string {
	base := filepath.Join(root, "kubepods.slice")
	var out []string
	var walk func(dir string, depth int)
	walk = func(dir string, depth int) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			name := e.Name()
			full := filepath.Join(dir, name)
			if strings.HasPrefix(name, "ccs-sandbox-") {
				out = append(out, full)
				continue
			}
			if depth < 3 {
				walk(full, depth+1)
			}
		}
	}
	walk(base, 0)
	sort.Strings(out)
	return out
}

// ReconcileOptions controls startup reconciliation of persisted sandbox state.
type ReconcileOptions struct {
	LivePods        map[string]bool
	PodsKnown       bool
	SkipOrphanSweep bool
}

// ReconcileReport summarises what startup reconciliation observed and cleaned.
type ReconcileReport struct {
	Loaded         int      `json:"loaded"`
	Rehydrated     int      `json:"rehydrated"`
	Cleaned        []string `json:"cleaned,omitempty"`
	OrphanRunsc    []string `json:"orphan_runsc,omitempty"`
	OrphanQemu     []string `json:"orphan_qemu,omitempty"`
	OrphanWorkdirs []string `json:"orphan_workdirs,omitempty"`
	OrphanNetns    []string `json:"orphan_netns,omitempty"`
	OrphanCgroups  []string `json:"orphan_cgroups,omitempty"`
	LiveIDs        []string `json:"live_ids,omitempty"`
	LiveWorkdirs   []string `json:"live_workdirs,omitempty"`
	LiveNetns      []string `json:"live_netns,omitempty"`
	LiveCgroups    []string `json:"live_cgroups,omitempty"`
	Skipped        bool     `json:"skipped,omitempty"`
}

// ProtectedResources is the union of live sandbox resources across drivers,
// preventing one driver's orphan sweep from removing another driver's state.
type ProtectedResources struct {
	IDs      map[string]bool
	Workdirs map[string]bool
	Netns    map[string]bool
	Cgroups  map[string]bool
}

func newProtectedResources() ProtectedResources {
	return ProtectedResources{
		IDs: map[string]bool{}, Workdirs: map[string]bool{},
		Netns: map[string]bool{}, Cgroups: map[string]bool{},
	}
}

func (p *ProtectedResources) addReport(rep ReconcileReport) {
	if p.IDs == nil {
		p.IDs = map[string]bool{}
	}
	if p.Workdirs == nil {
		p.Workdirs = map[string]bool{}
	}
	if p.Netns == nil {
		p.Netns = map[string]bool{}
	}
	if p.Cgroups == nil {
		p.Cgroups = map[string]bool{}
	}
	for _, id := range rep.LiveIDs {
		p.IDs[id] = true
	}
	for _, wd := range rep.LiveWorkdirs {
		p.Workdirs[filepath.Clean(wd)] = true
	}
	for _, ns := range rep.LiveNetns {
		p.Netns[ns] = true
	}
	for _, cg := range rep.LiveCgroups {
		p.Cgroups[filepath.Clean(cg)] = true
	}
}

// Reconcile loads persisted sandbox metadata and reconciles it with the live
// runsc sandboxes, Holder Pods, work directories, netns bind mounts and
// per-sandbox cgroups. It must be called once at agent startup before serving.
func (d *GVisorDriver) ReconcileState(ctx context.Context, opts ReconcileOptions) (ReconcileReport, error) {
	var rep ReconcileReport
	states, lerr := d.loadStateFile()
	if lerr != nil {
		log.Printf("[driver] load state file: %v", lerr)
		if !errors.Is(lerr, errCorruptRuntimeState) {
			return rep, lerr
		}
		states = map[string]*gvisorState{}
	}
	rep.Loaded = len(states)

	listed, listErr := d.listRunscContainers(ctx)
	if listErr != nil {
		log.Printf("[driver] reconcile: runsc list unavailable: %v; preserving persisted state", listErr)
		d.mu.Lock()
		d.states = map[string]*gvisorState{}
		for id, st := range states {
			d.states[id] = st
		}
		d.mu.Unlock()
		rep.Skipped = true
		rep.Rehydrated = len(states)
		return rep, nil
	}
	byID := make(map[string]runscContainerInfo, len(listed))
	for _, c := range listed {
		byID[c.ID] = c
	}

	live := map[string]*gvisorState{}
	now := time.Now().UTC()
	for id, st := range states {
		if st == nil {
			continue
		}
		ls, found := byID[id]
		reason := ""
		switch {
		case !found || ls.Status != "running" || !pidAlive(ls.PID):
			reason = "sandbox_not_running"
		case strings.TrimSpace(st.Holder.PodUID) == "":
			reason = "holder_pod_unknown"
		case opts.PodsKnown && !opts.LivePods[st.Holder.PodUID]:
			reason = "holder_pod_gone"
		default:
			hpid, herr := d.lookupHolderPID(st.Holder.PodUID)
			if herr != nil {
				reason = "holder_process_gone"
				break
			}
			st.HolderPID = hpid
			st.SandboxPID = ls.PID
			if st.WorkDir == "" {
				st.WorkDir = filepath.Join(d.cfg.WorkDir, id)
			}
			if st.Net != nil {
				st.Net.HolderPID = hpid
				if d.disableNetnsRepair {
					// test seam
				} else if rerr := d.repairNetnsPath(ctx, st.Net.SandboxPath, ls.PID); rerr != nil {
					log.Printf("[driver] reconcile %s: repair netns %s: %v", id, st.Net.SandboxPath, rerr)
				} else {
					log.Printf("[driver] reconcile %s: netns %s reattached to sandbox pid %d", id, st.Net.SandboxPath, ls.PID)
				}
			}
			st.UpdatedAt = now
			live[id] = st
			rep.Rehydrated++
		}
		if reason != "" {
			log.Printf("[driver] reconcile: cleaning stale sandbox %s (%s)", id, reason)
			d.cleanupStaleStateEntry(ctx, id, st)
			rep.Cleaned = append(rep.Cleaned, id+":"+reason)
		}
	}

	liveCgroups := map[string]bool{}
	liveNetns := map[string]bool{}
	liveWorkdirs := map[string]bool{}
	for id, st := range live {
		if st.CgroupPath != "" {
			liveCgroups[filepath.Clean(st.CgroupPath)] = true
		}
		if st.Net != nil {
			if st.Net.SandboxNS != "" {
				liveNetns[st.Net.SandboxNS] = true
			}
			if st.Net.SandboxPath != "" {
				liveNetns[filepath.Base(st.Net.SandboxPath)] = true
			}
		}
		wd := st.WorkDir
		if wd == "" {
			wd = filepath.Join(d.cfg.WorkDir, id)
		}
		liveWorkdirs[filepath.Clean(wd)] = true
	}

	for id := range live {
		rep.LiveIDs = append(rep.LiveIDs, id)
	}
	for wd := range liveWorkdirs {
		rep.LiveWorkdirs = append(rep.LiveWorkdirs, wd)
	}
	for ns := range liveNetns {
		rep.LiveNetns = append(rep.LiveNetns, ns)
	}
	for cg := range liveCgroups {
		rep.LiveCgroups = append(rep.LiveCgroups, cg)
	}
	sort.Strings(rep.LiveIDs)
	sort.Strings(rep.LiveWorkdirs)
	sort.Strings(rep.LiveNetns)
	sort.Strings(rep.LiveCgroups)

	d.mu.Lock()
	d.states = live
	serr := d.saveStateLocked()
	d.mu.Unlock()
	if serr != nil {
		return rep, fmt.Errorf("persist reconciled state: %w", serr)
	}
	log.Printf("[driver] reconcile complete: loaded=%d rehydrated=%d cleaned=%d orphan_runsc=%d orphan_workdirs=%d orphan_netns=%d orphan_cgroups=%d",
		rep.Loaded, rep.Rehydrated, len(rep.Cleaned), len(rep.OrphanRunsc), len(rep.OrphanWorkdirs), len(rep.OrphanNetns), len(rep.OrphanCgroups))
	return rep, nil
}

// SweepOrphans removes orphan gVisor runsc sandboxes not present in protected.
func (d *GVisorDriver) SweepOrphans(ctx context.Context, protected ProtectedResources, rep *ReconcileReport) {
	listed, listErr := d.listRunscContainers(ctx)
	if listErr != nil {
		log.Printf("[driver] sweep: runsc list unavailable: %v", listErr)
		return
	}
	byID := make(map[string]runscContainerInfo, len(listed))
	for _, c := range listed {
		byID[c.ID] = c
	}
	live := map[string]bool{}
	for id := range protected.IDs {
		live[id] = true
	}
	liveCgroups := map[string]bool{}
	for cg := range protected.Cgroups {
		liveCgroups[filepath.Clean(cg)] = true
	}
	liveNetns := map[string]bool{}
	for ns := range protected.Netns {
		liveNetns[ns] = true
	}
	liveWorkdirs := map[string]bool{}
	for wd := range protected.Workdirs {
		liveWorkdirs[filepath.Clean(wd)] = true
	}
	// Orphan runsc sandboxes under our dedicated state root.
	for id, c := range byID {
		if _, ok := live[id]; ok {
			continue
		}
		if !d.isOwnedRunscID(id, c.Bundle) {
			continue
		}
		log.Printf("[driver] reconcile: cleaning orphan runsc sandbox %s bundle=%s", id, c.Bundle)
		_, out, derr := d.runsc(ctx, 15*time.Second, "delete", "--force", id)
		if derr != nil {
			log.Printf("[driver] reconcile delete orphan %s: %v %s", id, derr, strings.TrimSpace(out))
		}
		rep.OrphanRunsc = append(rep.OrphanRunsc, id)
		wd := filepath.Join(d.cfg.WorkDir, id)
		if !liveWorkdirs[filepath.Clean(wd)] {
			unmountRootfsOverlay(filepath.Join(wd, "rootfs"))
			_ = os.RemoveAll(wd)
		}
		ns := "ccs-" + netShortID(id)
		if !liveNetns[ns] {
			_ = runCmdNoErr(ctx, 3*time.Second, "ip", "netns", "del", ns)
		}
	}

	// Orphan work directories.
	if entries, err := os.ReadDir(d.cfg.WorkDir); err == nil {
		for _, e := range entries {
			name := e.Name()
			if !e.IsDir() || !isOwnedWorkdirName(name) {
				continue
			}
			full := filepath.Clean(filepath.Join(d.cfg.WorkDir, name))
			if liveWorkdirs[full] {
				continue
			}
			log.Printf("[driver] reconcile: cleaning orphan workdir %s", full)
			unmountRootfsOverlay(filepath.Join(full, "rootfs"))
			_ = os.RemoveAll(full)
			rep.OrphanWorkdirs = append(rep.OrphanWorkdirs, name)
		}
	}

	// Orphan netns bind mounts (our ccs-<short> names only).
	if entries, err := os.ReadDir(d.netnsDir); err == nil {
		for _, e := range entries {
			name := e.Name()
			if !isOwnedSandboxName(name) || liveNetns[name] {
				continue
			}
			full := filepath.Join(d.netnsDir, name)
			log.Printf("[driver] reconcile: cleaning orphan netns %s", full)
			d.cleanupLocalNetnsPath(name, full)
			rep.OrphanNetns = append(rep.OrphanNetns, name)
		}
	}

	// Orphan per-sandbox cgroups under kubepods slices.
	for _, cg := range scanCgroupSandboxDirs(d.cgroupRoot) {
		clean := filepath.Clean(cg)
		if liveCgroups[clean] {
			continue
		}
		log.Printf("[driver] reconcile: cleaning orphan cgroup %s", clean)
		cleanupCgroupPath(clean)
		rep.OrphanCgroups = append(rep.OrphanCgroups, clean)
	}

}

// Reconcile runs single-class startup reconciliation (rehydrate + orphan sweeps).
func (d *GVisorDriver) Reconcile(ctx context.Context, opts ReconcileOptions) (ReconcileReport, error) {
	rep, err := d.ReconcileState(ctx, opts)
	if err != nil {
		return rep, err
	}
	if opts.SkipOrphanSweep {
		return rep, nil
	}
	prot := newProtectedResources()
	prot.addReport(rep)
	d.SweepOrphans(ctx, prot, &rep)
	sweepWorkdirs(ctx, d.cfg.WorkDir, prot.Workdirs, &rep)
	sweepNetns(ctx, d.netnsDir, prot.Netns, &rep)
	sweepCgroups(ctx, d.cgroupRoot, prot.Cgroups, &rep)
	log.Printf("[driver] reconcile complete: loaded=%d rehydrated=%d cleaned=%d orphan_runsc=%d orphan_workdirs=%d orphan_netns=%d orphan_cgroups=%d",
		rep.Loaded, rep.Rehydrated, len(rep.Cleaned), len(rep.OrphanRunsc), len(rep.OrphanWorkdirs), len(rep.OrphanNetns), len(rep.OrphanCgroups))
	return rep, nil
}

func (d *GVisorDriver) Destroy(ctx context.Context, runtimeSandboxID string) error {
	if strings.TrimSpace(runtimeSandboxID) == "" {
		return nil
	}
	d.mu.Lock()
	st := d.states[runtimeSandboxID]
	delete(d.states, runtimeSandboxID)
	if serr := d.saveStateLocked(); serr != nil {
		log.Printf("[driver] persist state after destroy %s: %v", runtimeSandboxID, serr)
	}
	d.mu.Unlock()
	_, out, err := d.runsc(ctx, 15*time.Second, "delete", "--force", runtimeSandboxID)
	if err != nil {
		log.Printf("[driver] delete sandbox %s: %v %s", runtimeSandboxID, err, strings.TrimSpace(out))
	}
	if st == nil {
		workDir := filepath.Join(d.cfg.WorkDir, runtimeSandboxID)
		unmountRootfsOverlay(filepath.Join(workDir, "rootfs"))
		_ = os.RemoveAll(workDir)
		return nil
	}
	if st.Net != nil {
		cleanupFixedIPNetns(ctx, st.Net)
		d.cleanupLocalNetnsPath(st.Net.SandboxNS, st.Net.SandboxPath)
	}
	cleanupCgroupPath(st.CgroupPath)
	unmountRootfsOverlay(filepath.Join(st.WorkDir, "rootfs"))
	_ = os.RemoveAll(st.WorkDir)
	return nil
}

// ApplyRootfsDiff extracts fs/rootfs-upper.tar.zst from a snapshot into a
// native gVisor Pod's containerd task rootfs (memory -> rootfs fallback).
func (d *GVisorDriver) ApplyRootfsDiff(ctx context.Context, req ApplyRootfsDiffRequest) error {
	rc := strings.TrimSpace(req.RuntimeClass)
	if rc != "" && rc != GVisorRuntimeClass {
		return fmt.Errorf("apply-rootfs-diff only supports gvisor in M2 (got %q)", rc)
	}
	if strings.TrimSpace(req.ManifestURI) == "" || strings.TrimSpace(req.ContainerID) == "" {
		return fmt.Errorf("container_id and manifest_uri are required")
	}
	manifest, err := d.fetchManifest(ctx, req.ManifestURI)
	if err != nil {
		return err
	}
	art, ok := findArtifact(manifest, "fs/rootfs-upper.tar.zst")
	if !ok {
		return fmt.Errorf("%w: manifest missing fs/rootfs-upper.tar.zst", ErrSnapshotNotFound)
	}
	cid := strings.TrimPrefix(strings.TrimSpace(req.ContainerID), "containerd://")
	if cid == "" {
		return fmt.Errorf("container_id is empty")
	}
	for _, r := range cid {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')) {
			return fmt.Errorf("invalid container_id %q", cid)
		}
	}
	rootfs := filepath.Join(d.cfg.ContainerdTaskDir, "k8s.io", cid, "rootfs")
	if st, err := os.Stat(rootfs); err != nil || !st.IsDir() {
		return fmt.Errorf("native sandbox rootfs %s not found: %v", rootfs, err)
	}
	tmpDir := filepath.Join(d.cfg.WorkDir, ".apply-"+cid[:min(8, len(cid))]+"-"+strconv.FormatInt(time.Now().UnixNano(), 36))
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)
	dl := filepath.Join(tmpDir, "rootfs-upper.tar.zst")
	if _, err := d.s3.GetFile(ctx, art.URI, dl, art.SHA256, art.SizeBytes); err != nil {
		return err
	}
	if err := applyRootfsDiffArchive(ctx, dl, rootfs, tmpDir); err != nil {
		return fmt.Errorf("apply rootfs-upper into native pod rootfs: %w", err)
	}
	return nil
}

// OrphanedHolderPodUIDs returns holder Pod UIDs for live sandboxes whose
// holder Pod is no longer in the live set, so the Pod watcher can clean them.
func (d *GVisorDriver) OrphanedHolderPodUIDs(livePods map[string]bool) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var ids []string
	for _, st := range d.states {
		if st.Holder.PodUID != "" && !livePods[st.Holder.PodUID] {
			ids = append(ids, st.RuntimeSandboxID)
		}
	}
	return ids
}

func (d *GVisorDriver) DestroyByRuntimeID(ctx context.Context, id string) {
	_ = d.Destroy(ctx, id)
}

// Body drain helper for handlers.
func drainBody(r io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(r, 1<<20))
	_ = r.Close()
}
