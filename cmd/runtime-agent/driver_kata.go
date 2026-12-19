package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	KataMachineType        = "q35"
	KataMachineOpts        = "accel=kvm,usb=off,vmport=off"
	KataCPUModel           = "host,pmu=off"
	KataPCILayout          = "v1"
	KataGuestInitVersion   = "v1"
	KataMigrationExecZstd  = "exec-zstd"
	KataMigrationMappedRAM = "mapped-ram"
	KataRootfsApplyMode    = "host-virtiofs"
)

// KataDriver implements the Kata Containers + QEMU memory snapshot driver
// using the M3-0 preflight-verified virtio-blk sparse ext4 layout.
type KataDriver struct {
	cfg        Config
	s3         *S3Store
	exePath    string
	stateStore *StateStore
	qemuBin    string
	netnsDir   string
	cgroupRoot string
	qmpDir     string

	// Test seams (nil in production).
	holderPIDFn func(podUID string) (int, error)
	launchProbe func(ctx context.Context, holderPID int, cgroupPath string, args []string, workDir string) (int, error)

	mu     sync.Mutex
	states map[string]*gvisorState
}

var _ Driver = (*KataDriver)(nil)

func NewKataDriver(cfg Config, s3 *S3Store) *KataDriver {
	exe, _ := os.Executable()
	if strings.TrimSpace(cfg.StateFile) == "" {
		cfg.StateFile = filepath.Join(cfg.WorkDir, ".state", "sandboxes.json")
	}
	stateStore := cfg.StateStore
	if stateStore == nil {
		stateStore = NewStateStore(cfg.StateFile)
	}
	def := func(v, d string) string {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
		return d
	}
	cfg.KataQEMUBin = def(cfg.KataQEMUBin, "/opt/kata/bin/qemu-system-x86_64")
	cfg.KataKernel = def(cfg.KataKernel, "/opt/kata/share/kata-containers/vmlinuz.container")
	cfg.KataInitrd = def(cfg.KataInitrd, "/run/ccs-runtime/kata-initrd.img")
	cfg.KataBaseRootfs = def(cfg.KataBaseRootfs, "/run/ccs-runtime/image-rootfs.ext4")
	cfg.KataMigrationMode = def(cfg.KataMigrationMode, KataMigrationExecZstd)
	cfg.KataSharedDir = def(cfg.KataSharedDir, "/run/kata-containers/shared/sandboxes")
	if cfg.KataDefaultVCPUs <= 0 {
		cfg.KataDefaultVCPUs = 2
	}
	if cfg.KataDefaultMemMB <= 0 {
		cfg.KataDefaultMemMB = 1024
	}
	if cfg.KataOverlayDiskMB <= 0 {
		cfg.KataOverlayDiskMB = 2048
	}
	if cfg.KataWorkspaceDiskMB <= 0 {
		cfg.KataWorkspaceDiskMB = 4096
	}
	qmpDir := def(cfg.KataQMPDir, "/run/ccs-qemu")
	netnsDir := def(cfg.NetnsDir, "/run/netns")
	cgroupRoot := def(cfg.CgroupRoot, "/sys/fs/cgroup")
	return &KataDriver{
		cfg: cfg, s3: s3, exePath: exe, stateStore: stateStore,
		qemuBin: cfg.KataQEMUBin, netnsDir: netnsDir, cgroupRoot: cgroupRoot, qmpDir: qmpDir,
		states: map[string]*gvisorState{},
	}
}

func (d *KataDriver) Class() string { return KataRuntimeClass }

func (d *KataDriver) lookupHolderPID(podUID string) (int, error) {
	if d.holderPIDFn != nil {
		return d.holderPIDFn(podUID)
	}
	return findHolderPIDForPod(podUID)
}

func (d *KataDriver) readImageDigest() string {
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

func (d *KataDriver) readBuildTag() string {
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

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (d *KataDriver) qemuVersion(ctx context.Context) string {
	out, err := runCmd(ctx, 5*time.Second, d.qemuBin, "--version")
	if err != nil {
		return "9.1.2"
	}
	re := regexp.MustCompile(`QEMU emulator version ([0-9][0-9A-Za-z._-]*)`)
	if m := re.FindStringSubmatch(out); len(m) == 2 {
		return strings.TrimSpace(m[1])
	}
	return "9.1.2"
}

func (d *KataDriver) kataVersion(ctx context.Context) string {
	for _, p := range []string{"/opt/kata/bin/kata-runtime", "kata-runtime"} {
		out, err := runCmd(ctx, 5*time.Second, p, "--version")
		if err != nil && strings.TrimSpace(out) == "" {
			continue
		}
		for _, line := range strings.Split(out, "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "kata-runtime") && strings.Contains(line, ":") {
				parts := strings.Split(line, ":")
				if v := strings.TrimSpace(parts[len(parts)-1]); v != "" {
					return strings.Fields(v)[0]
				}
			}
		}
		if strings.TrimSpace(out) != "" {
			fields := strings.Fields(strings.TrimSpace(out))
			return fields[len(fields)-1]
		}
	}
	return "3.14.0"
}

func (d *KataDriver) migrationMode() string {
	mode := strings.TrimSpace(d.cfg.KataMigrationMode)
	if mode == "" {
		return KataMigrationExecZstd
	}
	return mode
}

func (d *KataDriver) probeRuntimeVersion(ctx context.Context) (string, string, string, bool) {
	kernelSHA, kerr := fileSHA256(d.cfg.KataKernel)
	initrdSHA, ierr := fileSHA256(d.cfg.KataInitrd)
	if _, berr := os.Stat(d.cfg.KataBaseRootfs); berr != nil {
		return "", kernelSHA, initrdSHA, false
	}
	if _, kvmErr := os.Stat("/dev/kvm"); kvmErr != nil {
		return "", kernelSHA, initrdSHA, false
	}
	if _, err := os.Stat(d.qemuBin); err != nil {
		return "", kernelSHA, initrdSHA, false
	}
	if kerr != nil || ierr != nil {
		return "", kernelSHA, initrdSHA, false
	}
	kver := d.kataVersion(ctx)
	qver := d.qemuVersion(ctx)
	ks := kernelSHA
	if len(ks) > 12 {
		ks = ks[:12]
	}
	is := initrdSHA
	if len(is) > 12 {
		is = is[:12]
	}
	ver := fmt.Sprintf("kata=%s+qemu=%s+machine=%s+kernel=%s+initrd=%s+cpu=host+mig=%s+pci=%s",
		kver, qver, KataMachineType, ks, is, d.migrationMode(), KataPCILayout)
	return ver, kernelSHA, initrdSHA, true
}

func (d *KataDriver) ProbeInfo(ctx context.Context) (DriverInfo, error) {
	ver, _, _, ok := d.probeRuntimeVersion(ctx)
	return DriverInfo{
		RuntimeClass:   KataRuntimeClass,
		RuntimeVersion: ver,
		RootfsMode:     KataRootfsApplyMode,
		ImageDigest:    d.readImageDigest(),
		BuildTag:       d.readBuildTag(),
		SupportsMemory: ok,
	}, nil
}

func (d *KataDriver) computeSizing(cfg SandboxConfig) (vcpus, memMB int) {
	vcpus = d.cfg.KataDefaultVCPUs
	if strings.TrimSpace(cfg.CPULimit) != "" {
		if f, err := strconv.ParseFloat(strings.TrimSpace(cfg.CPULimit), 64); err == nil && f > 0 {
			vcpus = int(math.Ceil(f))
		}
	}
	if vcpus < 1 {
		vcpus = 1
	}
	if vcpus > 4 {
		vcpus = 4
	}
	memMB = d.cfg.KataDefaultMemMB
	if cfg.MemoryLimitMB > 0 {
		memMB = cfg.MemoryLimitMB
	}
	if memMB < 512 {
		memMB = 512
	}
	if memMB > 3584 {
		memMB = 3584
	}
	return vcpus, memMB
}

func (d *KataDriver) buildHardwareProfile(ctx context.Context, cfg SandboxConfig) (*HardwareProfile, error) {
	ver, kernelSHA, initrdSHA, ok := d.probeRuntimeVersion(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: kata-qemu prerequisites unavailable (kernel/initrd/base-rootfs/kvm/qemu)", ErrUnsupported)
	}
	_ = ver
	vcpus, memMB := d.computeSizing(cfg)
	return &HardwareProfile{
		MachineType:      KataMachineType,
		MachineOpts:      KataMachineOpts,
		CPUModel:         KataCPUModel,
		VCPUs:            vcpus,
		MemoryMB:         memMB,
		KernelSHA256:     kernelSHA,
		InitrdSHA256:     initrdSHA,
		GuestInitVersion: KataGuestInitVersion,
		MigrationMode:    d.migrationMode(),
		PCILayout:        KataPCILayout,
		PCIDevices: []PCIDevice{
			{Slot: "pcie.0:0x4", Type: "virtio-net-pci", MAC: FixedGuestMAC, IP: FixedGuestIP + "/30"},
			{Slot: "pcie.0:0x5", Type: "virtio-blk-pci", ID: "drv_base", Serial: "ccs-base", Readonly: true},
			{Slot: "pcie.0:0x6", Type: "virtio-blk-pci", ID: "drv_state", Serial: "ccs-state", SizeMB: d.cfg.KataOverlayDiskMB},
			{Slot: "pcie.0:0x7", Type: "virtio-blk-pci", ID: "drv_ws", Serial: "ccs-ws", SizeMB: d.cfg.KataWorkspaceDiskMB},
		},
		NetMAC: FixedGuestMAC,
		NetIP:  FixedGuestIP + "/30",
	}, nil
}

func hardwareProfileToMap(p *HardwareProfile) (map[string]any, error) {
	if p == nil {
		return nil, nil
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func hardwareProfileFromMap(m map[string]any) (*HardwareProfile, error) {
	if len(m) == 0 {
		return nil, errors.New("empty hardware_profile")
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	var p HardwareProfile
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

func validateHardwareProfile(manifest *SnapshotManifest, want *HardwareProfile) error {
	got, err := hardwareProfileFromMap(manifest.HardwareProfile)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrHardwareProfileMismatch, err)
	}
	if reflect.DeepEqual(got, want) {
		return nil
	}
	wantMap, _ := hardwareProfileToMap(want)
	gotMap, _ := hardwareProfileToMap(got)
	// Identify first mismatching field for diagnostics.
	keys := make([]string, 0, len(wantMap))
	for k := range wantMap {
		keys = append(keys, k)
	}
	for k := range gotMap {
		if _, ok := wantMap[k]; !ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	field := "unknown"
	for _, k := range keys {
		if !reflect.DeepEqual(wantMap[k], gotMap[k]) {
			field = k
			break
		}
	}
	return fmt.Errorf("%w: field %s mismatch (want %v got %v)", ErrHardwareProfileMismatch, field, wantMap[field], gotMap[field])
}

func (d *KataDriver) qemuArgs(sandboxID, workDir, tapName string, dns, search []string, ndots int, envB64 string, incoming bool, vcpus, memMB int) []string {
	appendLine := fmt.Sprintf("console=ttyS0 quiet panic=1 ccs.dns=%s ccs.search=%s ccs.ndots=%d",
		strings.Join(dns, ","), strings.Join(search, ","), ndots)
	if envB64 != "" {
		appendLine += " ccs.env_b64=" + envB64
	}
	overlayDisk := filepath.Join(workDir, "overlay-home.ext4")
	workspaceDisk := filepath.Join(workDir, "workspace.ext4")
	args := []string{
		d.qemuBin,
		"-name", "ccs-" + sandboxID,
		"-nodefaults", "-no-user-config", "-nographic",
		"-machine", KataMachineType + "," + KataMachineOpts,
		"-cpu", KataCPUModel,
		"-smp", strconv.Itoa(vcpus),
		"-m", fmt.Sprintf("%dM", memMB),
		"-kernel", d.cfg.KataKernel,
		"-initrd", d.cfg.KataInitrd,
		"-append", appendLine,
		"-serial", "file:" + filepath.Join(workDir, "console.log"),
		"-qmp", fmt.Sprintf("unix:%s,server=on,wait=off", filepath.Join(d.qmpDir, sandboxID+".qmp")),
		"-netdev", fmt.Sprintf("tap,id=net0,ifname=%s,script=no,downscript=no", tapName),
		"-device", fmt.Sprintf("virtio-net-pci,netdev=net0,mac=%s,bus=pcie.0,addr=0x4", FixedGuestMAC),
		"-drive", fmt.Sprintf("file=%s,if=none,id=drv_base,format=raw,readonly=on,cache=none,aio=threads", d.cfg.KataBaseRootfs),
		"-device", "virtio-blk-pci,drive=drv_base,bus=pcie.0,addr=0x5,serial=ccs-base",
		"-drive", fmt.Sprintf("file=%s,if=none,id=drv_state,format=raw,cache=none,aio=threads", overlayDisk),
		"-device", "virtio-blk-pci,drive=drv_state,bus=pcie.0,addr=0x6,serial=ccs-state",
		"-drive", fmt.Sprintf("file=%s,if=none,id=drv_ws,format=raw,cache=none,aio=threads", workspaceDisk),
		"-device", "virtio-blk-pci,drive=drv_ws,bus=pcie.0,addr=0x7,serial=ccs-ws",
	}
	if incoming {
		args = append(args, "-incoming", "defer")
	}
	return args
}

func (d *KataDriver) envListToB64(env map[string]string) string {
	if len(env) == 0 {
		return ""
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		if strings.TrimSpace(k) == "" || strings.ContainsAny(k, "\n\r\x00=") {
			continue
		}
		v := strings.ReplaceAll(strings.ReplaceAll(env[k], "\r", ""), "\n", "")
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(v)
		b.WriteByte('\n')
	}
	return base64.StdEncoding.EncodeToString([]byte(b.String()))
}

func ensureLoopDevices() {
	// The privileged agent container normally sees /dev/loop-control; create
	// the standard nodes defensively if the runtime did not expose them.
	if _, err := os.Stat("/dev/loop-control"); err == nil {
		return
	}
	_ = os.MkdirAll("/dev", 0o755)
	_ = unix.Mknod("/dev/loop-control", unix.S_IFCHR|0o600, int(unix.Mkdev(10, 237)))
	for i := 0; i < 8; i++ {
		p := fmt.Sprintf("/dev/loop%d", i)
		if _, err := os.Stat(p); err == nil {
			continue
		}
		_ = unix.Mknod(p, unix.S_IFBLK|0o600, int(unix.Mkdev(7, uint32(i))))
	}
}

func (d *KataDriver) findExecutable(cands ...string) string {
	for _, c := range cands {
		if c == "" {
			continue
		}
		if _, err := os.Stat(c); err == nil {
			return c
		}
		if p, err := exec.LookPath(c); err == nil {
			return p
		}
	}
	return cands[0]
}

func (d *KataDriver) createSparseExt4(ctx context.Context, path string, sizeMB int) error {
	if sizeMB <= 0 {
		return fmt.Errorf("invalid ext4 size %d", sizeMB)
	}
	if err := os.RemoveAll(path); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if err := f.Truncate(int64(sizeMB) * 1024 * 1024); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	_ = f.Close()
	mkfs := d.findExecutable("mkfs.ext4", "/sbin/mkfs.ext4")
	if _, err := runCmd(ctx, 60*time.Second, mkfs, "-F", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0", path); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("mkfs.ext4 %s: %w", path, err)
	}
	// Remove lost+found so fresh /workspace and /agent-home roots are clean.
	debugfs := d.findExecutable("debugfs", "/usr/sbin/debugfs", "/sbin/debugfs")
	if _, err := runCmd(ctx, 10*time.Second, debugfs, "-w", "-R", "rmdir lost+found", path); err != nil {
		log.Printf("[kata] remove lost+found from %s: %v", path, err)
	}
	return nil
}

func decompressZstdSparse(ctx context.Context, src, dst string, expectedSize int64) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	_ = os.Remove(dst)
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(cctx, "zstd", "-d", "-c", src)
	pr, err := cmd.StdoutPipe()
	if err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	buf := make([]byte, 1024*1024)
	var pos int64
	var total int64
	for {
		n, rerr := pr.Read(buf)
		if n > 0 {
			total += int64(n)
			allZero := true
			for i := 0; i < n; i++ {
				if buf[i] != 0 {
					allZero = false
					break
				}
			}
			if !allZero {
				if _, werr := out.WriteAt(buf[:n], pos); werr != nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					_ = out.Close()
					_ = os.Remove(dst)
					return werr
				}
			}
			pos += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			_ = out.Close()
			_ = os.Remove(dst)
			return fmt.Errorf("zstd -d %s: %w", src, rerr)
		}
	}
	if err := cmd.Wait(); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return fmt.Errorf("zstd -d %s: %v: %s", src, err, strings.TrimSpace(stderr.String()))
	}
	if expectedSize > 0 && total != expectedSize {
		_ = out.Close()
		_ = os.Remove(dst)
		return fmt.Errorf("decompressed %s size got=%d want=%d", src, total, expectedSize)
	}
	if err := out.Truncate(total); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return err
	}
	return out.Close()
}

func (d *KataDriver) launchQEMUInCgroup(ctx context.Context, holderPID int, cgroupPath string, args []string, workDir string) (int, error) {
	if d.launchProbe != nil {
		return d.launchProbe(ctx, holderPID, cgroupPath, args, workDir)
	}
	cgFile, err := os.Open(cgroupPath)
	if err != nil {
		return 0, fmt.Errorf("open cgroup %s: %w", cgroupPath, err)
	}
	defer cgFile.Close()
	nsenter := d.findExecutable("nsenter", "/usr/bin/nsenter", "/bin/nsenter")
	all := append([]string{"-t", strconv.Itoa(holderPID), "-n", "--"}, args...)
	logPath := filepath.Join(workDir, "qemu.log")
	lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}
	devNull, err := os.OpenFile("/dev/null", os.O_RDONLY, 0)
	if err != nil {
		_ = lf.Close()
		return 0, err
	}
	cmd := exec.Command(nsenter, all...)
	cmd.Stdin = devNull
	cmd.Stdout = lf
	cmd.Stderr = lf
	cmd.SysProcAttr = &syscall.SysProcAttr{
		UseCgroupFD: true,
		CgroupFD:    int(cgFile.Fd()),
		Setsid:      true,
	}
	if err := cmd.Start(); err != nil {
		_ = devNull.Close()
		_ = lf.Close()
		return 0, fmt.Errorf("start qemu: %w", err)
	}
	_ = devNull.Close()
	_ = lf.Close()
	pid := cmd.Process.Pid
	go func() { _ = cmd.Wait() }()
	for i := 0; i < 100; i++ {
		if err := verifyProcessCgroup(pid, cgroupPath); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := verifyProcessCgroup(pid, cgroupPath); err != nil {
		// nsenter may have forked; locate the actual QEMU process by name.
		if qp := findKataQemuPID(args); qp > 0 {
			pid = qp
		}
		if err := verifyProcessCgroup(pid, cgroupPath); err != nil {
			return pid, fmt.Errorf("qemu cgroup placement: %w", err)
		}
	}
	return pid, nil
}

// findKataQemuPID scans /proc for a QEMU process matching the given args
// (used to verify/discover the actual qemu PID after nsenter launch).
func findKataQemuPID(args []string) int {
	name := ""
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "-name" {
			name = args[i+1]
		}
	}
	if name == "" {
		return 0
	}
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil {
			continue
		}
		parts := strings.Split(string(raw), "\x00")
		if len(parts) < 2 {
			continue
		}
		if strings.Contains(filepath.Base(parts[0]), "qemu-system-x86_64") && strings.Contains(string(raw), name) {
			return pid
		}
	}
	return 0
}

func (d *KataDriver) qmpPath(id string) string {
	return filepath.Join(d.qmpDir, id+".qmp")
}

func (d *KataDriver) waitForSocket(ctx context.Context, path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if st, err := os.Stat(path); err == nil && st.Mode()&os.ModeSocket != 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	return fmt.Errorf("timeout waiting for %s", path)
}

func (d *KataDriver) waitHealthy(ctx context.Context, holderPID int, timeout time.Duration) error {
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
	return fmt.Errorf("kata sandbox health check timed out after %s: %v", timeout, lastErr)
}

func (d *KataDriver) quiesce(ctx context.Context, holderPID int) error {
	if !holderAlive(holderPID) {
		return fmt.Errorf("holder pod process %d is gone", holderPID)
	}
	if _, err := runInHolderNetns(ctx, holderPID, d.exePath, "quiesce", "http://"+FixedGuestIP+":8888/v1/runtime/quiesce"); err != nil {
		return fmt.Errorf("quiesce kata sandbox: %w", err)
	}
	time.Sleep(25 * time.Millisecond)
	return nil
}

func (d *KataDriver) fetchManifest(ctx context.Context, uri string) (*SnapshotManifest, error) {
	raw, err := d.s3.GetBytes(ctx, uri)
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

func (d *KataDriver) downloadArtifact(ctx context.Context, m *SnapshotManifest, name, dest string) (Artifact, error) {
	art, ok := findArtifact(m, name)
	if !ok {
		return Artifact{}, fmt.Errorf("%w: manifest missing artifact %s", ErrSnapshotNotFound, name)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return Artifact{}, err
	}
	if _, err := d.s3.GetFile(ctx, art.URI, dest, art.SHA256, art.SizeBytes); err != nil {
		return art, err
	}
	return art, nil
}

func (d *KataDriver) saveStateLocked() error {
	if d.stateStore == nil {
		return nil
	}
	for _, st := range d.states {
		if st != nil && st.RuntimeClass == "" {
			st.RuntimeClass = KataRuntimeClass
		}
	}
	return d.stateStore.ReplaceClass(KataRuntimeClass, d.states)
}

func (d *KataDriver) cleanupRuntime(ctx context.Context, rec *SandboxRecord, removeWorkdir bool) {
	if rec == nil {
		return
	}
	pid := rec.SandboxPID
	if rec.Kata != nil && rec.Kata.QEMUPID > 0 {
		pid = rec.Kata.QEMUPID
	}
	if pid > 0 && pidAlive(pid) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		for i := 0; i < 50; i++ {
			if !pidAlive(pid) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	// Also ensure any matching QEMU by name is gone.
	if rec.Kata != nil && rec.Kata.TapName != "" {
		tapState := &TapNetState{TapName: rec.Kata.TapName, HolderPID: rec.HolderPID, HolderPodIP: rec.Holder.PodIP, GuestIP: FixedGuestIP}
		cleanupFixedIPTapNetns(ctx, tapState)
	}
	cleanupCgroupPath(rec.CgroupPath)
	if rec.Kata != nil && rec.Kata.QMPSocket != "" {
		_ = os.Remove(rec.Kata.QMPSocket)
	}
	if rec.WorkDir != "" && removeWorkdir {
		_ = os.RemoveAll(rec.WorkDir)
	}
}

func (d *KataDriver) BootFresh(ctx context.Context, req BootFreshRequest) (SandboxResult, error) {
	start := time.Now()
	if strings.TrimSpace(req.RuntimeSandboxID) == "" {
		return SandboxResult{}, fmt.Errorf("runtime_sandbox_id is required")
	}
	rc := strings.TrimSpace(req.RuntimeClass)
	if rc == "" {
		rc = KataRuntimeClass
	}
	if rc != KataRuntimeClass {
		return SandboxResult{}, fmt.Errorf("runtime_class %q is not supported by KataDriver", rc)
	}
	if req.Holder.PodUID == "" || req.Holder.PodIP == "" {
		return SandboxResult{}, fmt.Errorf("holder pod uid/ip are required")
	}
	ver, _, _, ok := d.probeRuntimeVersion(ctx)
	if !ok {
		return SandboxResult{}, fmt.Errorf("%w: kata-qemu prerequisites unavailable", ErrUnsupported)
	}
	profile, err := d.buildHardwareProfile(ctx, req.SandboxConfig)
	if err != nil {
		return SandboxResult{}, err
	}
	holderPID, err := d.lookupHolderPID(req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	sliceDir, _, err := resolveHolderPodCgroup(d.cgroupRoot, holderPID, req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	cgroupPath := kataSandboxCgroupPath(sliceDir, req.RuntimeSandboxID)
	vcpus, memMB := profile.VCPUs, profile.MemoryMB
	if err := createKataCgroup(cgroupPath, sliceDir, memMB, vcpus, 0); err != nil {
		return SandboxResult{}, err
	}
	workDir := filepath.Join(d.cfg.WorkDir, req.RuntimeSandboxID)
	cleanup := func() {
		cleanupCgroupPath(cgroupPath)
		_ = os.RemoveAll(workDir)
	}
	if err := os.RemoveAll(workDir); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	if err := d.createSparseExt4(ctx, filepath.Join(workDir, "overlay-home.ext4"), d.cfg.KataOverlayDiskMB); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	if err := d.createSparseExt4(ctx, filepath.Join(workDir, "workspace.ext4"), d.cfg.KataWorkspaceDiskMB); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	if err := os.MkdirAll(d.qmpDir, 0o755); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	tapState, err := setupFixedIPTapNetns(ctx, holderPID, req.Holder.PodIP, req.RuntimeSandboxID)
	if err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	cleanupAll := func() {
		cleanupFixedIPTapNetns(context.Background(), tapState)
		cleanup()
	}
	dns, search, ndots := readHolderResolv(holderPID)
	envB64 := d.envListToB64(req.Env)
	args := d.qemuArgs(req.RuntimeSandboxID, workDir, tapState.TapName, dns, search, ndots, envB64, false, vcpus, memMB)
	qmp := d.qmpPath(req.RuntimeSandboxID)
	_ = os.Remove(qmp)
	qpid, err := d.launchQEMUInCgroup(ctx, holderPID, cgroupPath, args, workDir)
	if err != nil {
		cleanupAll()
		return SandboxResult{}, err
	}
	if err := d.waitForSocket(ctx, qmp, 10*time.Second); err != nil {
		_ = syscall.Kill(qpid, syscall.SIGKILL)
		cleanupAll()
		return SandboxResult{}, err
	}
	if err := d.waitHealthy(ctx, holderPID, 20*time.Second); err != nil {
		_ = syscall.Kill(qpid, syscall.SIGKILL)
		cleanupAll()
		return SandboxResult{}, err
	}
	now := time.Now().UTC()
	rec := &gvisorState{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     KataRuntimeClass,
		Fidelity:         req.Fidelity,
		WorkDir:          workDir,
		Holder:           req.Holder,
		HolderPID:        holderPID,
		Mounted:          false,
		RuntimeVersion:   ver,
		Arch:             runtime.GOARCH,
		ImageDigest:      d.readImageDigest(),
		BuildTag:         d.readBuildTag(),
		CgroupPath:       cgroupPath,
		SandboxPID:       qpid,
		CreatedAt:        now,
		UpdatedAt:        now,
		Kata: &KataState{
			QEMUPID: qpid, QMPSocket: qmp, TapName: tapState.TapName,
			OverlayDiskPath:   filepath.Join(workDir, "overlay-home.ext4"),
			WorkspaceDiskPath: filepath.Join(workDir, "workspace.ext4"),
			VCPUs:             vcpus, MemoryMB: memMB,
			MigrationMode:   d.migrationMode(),
			HardwareProfile: profile,
			DNS:             dns, Search: search, Ndots: ndots,
		},
	}
	d.mu.Lock()
	d.states[req.RuntimeSandboxID] = rec
	if d.stateStore != nil {
		if err := d.stateStore.Upsert(rec); err != nil {
			delete(d.states, req.RuntimeSandboxID)
			d.mu.Unlock()
			_ = syscall.Kill(qpid, syscall.SIGKILL)
			cleanupAll()
			return SandboxResult{}, fmt.Errorf("persist runtime state: %w", err)
		}
	}
	d.mu.Unlock()
	return SandboxResult{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     KataRuntimeClass,
		RuntimeVersion:   rec.RuntimeVersion,
		Arch:             rec.Arch,
		ImageDigest:      rec.ImageDigest,
		BuildTag:         rec.BuildTag,
		RootfsMode:       KataRootfsApplyMode,
		CacheHit:         false,
		DurationMs:       time.Since(start).Milliseconds(),
	}, nil
}

func (d *KataDriver) Restore(ctx context.Context, req RestoreRequest) (SandboxResult, error) {
	start := time.Now()
	if strings.TrimSpace(req.RuntimeSandboxID) == "" || strings.TrimSpace(req.ManifestURI) == "" {
		return SandboxResult{}, fmt.Errorf("runtime_sandbox_id and manifest_uri are required")
	}
	rc := strings.TrimSpace(req.RuntimeClass)
	if rc == "" {
		rc = KataRuntimeClass
	}
	if rc != KataRuntimeClass {
		return SandboxResult{}, fmt.Errorf("runtime_class %q is not supported by KataDriver", rc)
	}
	if req.Holder.PodUID == "" || req.Holder.PodIP == "" {
		return SandboxResult{}, fmt.Errorf("holder pod uid/ip are required")
	}
	manifest, err := d.fetchManifest(ctx, req.ManifestURI)
	if err != nil {
		return SandboxResult{}, err
	}
	if strings.TrimSpace(manifest.RuntimeClass) != "" && manifest.RuntimeClass != KataRuntimeClass {
		return SandboxResult{}, fmt.Errorf("%w: manifest runtime_class %q", ErrUnsupported, manifest.RuntimeClass)
	}
	wantProfile, err := d.buildHardwareProfile(ctx, req.SandboxConfig)
	if err != nil {
		return SandboxResult{}, err
	}
	if err := validateHardwareProfile(manifest, wantProfile); err != nil {
		return SandboxResult{}, err
	}
	ver, _, _, ok := d.probeRuntimeVersion(ctx)
	if !ok {
		return SandboxResult{}, fmt.Errorf("%w: kata-qemu prerequisites unavailable", ErrUnsupported)
	}
	if strings.TrimSpace(manifest.RuntimeVersion) != "" && strings.TrimSpace(manifest.RuntimeVersion) != ver {
		return SandboxResult{}, fmt.Errorf("runtime_version mismatch: manifest=%s node=%s", manifest.RuntimeVersion, ver)
	}
	holderPID, err := d.lookupHolderPID(req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	sliceDir, _, err := resolveHolderPodCgroup(d.cgroupRoot, holderPID, req.Holder.PodUID)
	if err != nil {
		return SandboxResult{}, err
	}
	cgroupPath := kataSandboxCgroupPath(sliceDir, req.RuntimeSandboxID)
	vcpus, memMB := wantProfile.VCPUs, wantProfile.MemoryMB
	if err := createKataCgroup(cgroupPath, sliceDir, memMB, vcpus, 0); err != nil {
		return SandboxResult{}, err
	}
	workDir := filepath.Join(d.cfg.WorkDir, req.RuntimeSandboxID)
	cleanup := func() {
		cleanupCgroupPath(cgroupPath)
		_ = os.RemoveAll(workDir)
	}
	if err := os.RemoveAll(workDir); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	for _, p := range []string{workDir, filepath.Join(workDir, "qemu"), filepath.Join(workDir, "dl")} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			cleanup()
			return SandboxResult{}, err
		}
		_ = os.Chmod(p, 0o755)
	}
	vmStateZst := filepath.Join(workDir, "qemu", "vm-state.zst")
	if _, err := d.downloadArtifact(ctx, manifest, "qemu/vm-state.zst", vmStateZst); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	overlayZst := filepath.Join(workDir, "dl", "overlay-home.ext4.zst")
	if _, err := d.downloadArtifact(ctx, manifest, "fs/overlay-home.ext4.zst", overlayZst); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	expectedOverlayBytes := int64(d.cfg.KataOverlayDiskMB) * 1024 * 1024
	if err := decompressZstdSparse(ctx, overlayZst, filepath.Join(workDir, "overlay-home.ext4"), expectedOverlayBytes); err != nil {
		cleanup()
		return SandboxResult{}, fmt.Errorf("decompress overlay-home: %w", err)
	}
	_ = os.Remove(overlayZst)
	if err := d.createSparseExt4(ctx, filepath.Join(workDir, "workspace.ext4"), d.cfg.KataWorkspaceDiskMB); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	if err := os.MkdirAll(d.qmpDir, 0o755); err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	tapState, err := setupFixedIPTapNetns(ctx, holderPID, req.Holder.PodIP, req.RuntimeSandboxID)
	if err != nil {
		cleanup()
		return SandboxResult{}, err
	}
	cleanupAll := func() {
		cleanupFixedIPTapNetns(context.Background(), tapState)
		cleanup()
	}
	envB64 := d.envListToB64(req.Env)
	dns, search, ndots := readHolderResolv(holderPID)
	args := d.qemuArgs(req.RuntimeSandboxID, workDir, tapState.TapName, dns, search, ndots, envB64, true, vcpus, memMB)
	qmpPath := d.qmpPath(req.RuntimeSandboxID)
	_ = os.Remove(qmpPath)
	qpid, err := d.launchQEMUInCgroup(ctx, holderPID, cgroupPath, args, workDir)
	if err != nil {
		cleanupAll()
		return SandboxResult{}, err
	}
	failCleanup := func() {
		_ = syscall.Kill(qpid, syscall.SIGKILL)
		cleanupAll()
	}
	if err := d.waitForSocket(ctx, qmpPath, 10*time.Second); err != nil {
		failCleanup()
		return SandboxResult{}, err
	}
	qc, err := DialQMP(ctx, qmpPath, 5*time.Second)
	if err != nil {
		failCleanup()
		return SandboxResult{}, err
	}
	mode := wantProfile.MigrationMode
	if mode == "" {
		mode = d.migrationMode()
	}
	if mode == KataMigrationMappedRAM {
		raw := filepath.Join(workDir, "qemu", "vm-state.bin")
		if err := decompressZstd(ctx, vmStateZst, raw); err != nil {
			_ = qc.Close()
			failCleanup()
			return SandboxResult{}, err
		}
		if err := qc.SetCapability(ctx, "mapped-ram", true, 5*time.Second); err != nil {
			_ = qc.Close()
			failCleanup()
			return SandboxResult{}, err
		}
		if err := qc.MigrateIncoming(ctx, "file:"+raw, 10*time.Second); err != nil {
			_ = qc.Close()
			failCleanup()
			return SandboxResult{}, err
		}
	} else {
		uri, uerr := zstdIncomingURI(vmStateZst)
		if uerr != nil {
			_ = qc.Close()
			failCleanup()
			return SandboxResult{}, uerr
		}
		if err := qc.MigrateIncoming(ctx, uri, 10*time.Second); err != nil {
			_ = qc.Close()
			failCleanup()
			return SandboxResult{}, err
		}
	}
	if _, err := qc.WaitMigrate(ctx, 30*time.Second); err != nil {
		_ = qc.Close()
		failCleanup()
		return SandboxResult{}, err
	}
	if err := qc.Cont(ctx, 5*time.Second); err != nil {
		_ = qc.Close()
		failCleanup()
		return SandboxResult{}, err
	}
	_ = qc.Close()
	if err := d.waitHealthy(ctx, holderPID, 10*time.Second); err != nil {
		failCleanup()
		return SandboxResult{}, err
	}
	_ = os.Remove(vmStateZst)
	now := time.Now().UTC()
	rec := &gvisorState{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     KataRuntimeClass,
		Fidelity:         req.Fidelity,
		WorkDir:          workDir,
		Holder:           req.Holder,
		HolderPID:        holderPID,
		Mounted:          false,
		RuntimeVersion:   ver,
		Arch:             runtime.GOARCH,
		ImageDigest:      d.readImageDigest(),
		BuildTag:         d.readBuildTag(),
		CgroupPath:       cgroupPath,
		SandboxPID:       qpid,
		CreatedAt:        now,
		UpdatedAt:        now,
		Kata: &KataState{
			QEMUPID: qpid, QMPSocket: qmpPath, TapName: tapState.TapName,
			OverlayDiskPath:   filepath.Join(workDir, "overlay-home.ext4"),
			WorkspaceDiskPath: filepath.Join(workDir, "workspace.ext4"),
			VCPUs:             vcpus, MemoryMB: memMB,
			MigrationMode:   mode,
			HardwareProfile: wantProfile,
			DNS:             dns, Search: search, Ndots: ndots,
		},
	}
	d.mu.Lock()
	d.states[req.RuntimeSandboxID] = rec
	if d.stateStore != nil {
		if err := d.stateStore.Upsert(rec); err != nil {
			delete(d.states, req.RuntimeSandboxID)
			d.mu.Unlock()
			failCleanup()
			return SandboxResult{}, fmt.Errorf("persist runtime state: %w", err)
		}
	}
	d.mu.Unlock()
	return SandboxResult{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     KataRuntimeClass,
		RuntimeVersion:   rec.RuntimeVersion,
		Arch:             rec.Arch,
		ImageDigest:      rec.ImageDigest,
		BuildTag:         rec.BuildTag,
		RootfsMode:       KataRootfsApplyMode,
		CacheHit:         false,
		DurationMs:       time.Since(start).Milliseconds(),
	}, nil
}

func (d *KataDriver) getRecord(id string) *gvisorState {
	d.mu.Lock()
	rec := d.states[id]
	d.mu.Unlock()
	if rec != nil {
		return rec
	}
	if d.stateStore != nil {
		if r, ok := d.stateStore.Get(id); ok && recordRuntimeClass(r) == KataRuntimeClass {
			d.mu.Lock()
			d.states[id] = r
			d.mu.Unlock()
			return r
		}
	}
	return nil
}

func (d *KataDriver) Checkpoint(ctx context.Context, req CheckpointRequest) (SandboxResult, error) {
	start := time.Now()
	if strings.TrimSpace(req.RuntimeSandboxID) == "" || strings.TrimSpace(req.SnapshotID) == "" {
		return SandboxResult{}, fmt.Errorf("runtime_sandbox_id and snapshot_id are required")
	}
	rec := d.getRecord(req.RuntimeSandboxID)
	if rec == nil || rec.Kata == nil {
		return SandboxResult{}, fmt.Errorf("unknown kata runtime sandbox %q", req.RuntimeSandboxID)
	}
	if err := d.quiesce(ctx, rec.HolderPID); err != nil {
		return SandboxResult{}, err
	}
	qc, err := DialQMP(ctx, rec.Kata.QMPSocket, 5*time.Second)
	if err != nil {
		return SandboxResult{}, err
	}
	defer qc.Close()
	if err := qc.Stop(ctx, 5*time.Second); err != nil {
		return SandboxResult{}, err
	}
	stagingRoot := filepath.Join(rec.WorkDir, "staging-"+req.SnapshotID)
	_ = os.RemoveAll(stagingRoot)
	outQ := filepath.Join(stagingRoot, "qemu")
	outFS := filepath.Join(stagingRoot, "fs")
	for _, p := range []string{outQ, outFS, filepath.Join(stagingRoot, "mnt-state")} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			_ = os.RemoveAll(stagingRoot)
			return SandboxResult{}, err
		}
	}
	fail := func(err error) (SandboxResult, error) {
		_ = os.RemoveAll(stagingRoot)
		return SandboxResult{}, err
	}
	vmStateZst := filepath.Join(outQ, "vm-state.zst")
	mode := d.migrationMode()
	if rec.Kata.MigrationMode != "" {
		mode = rec.Kata.MigrationMode
	}
	if mode == KataMigrationMappedRAM {
		raw := filepath.Join(outQ, "vm-state.bin")
		if err := qc.SetCapability(ctx, "mapped-ram", true, 5*time.Second); err != nil {
			return fail(err)
		}
		if err := qc.Migrate(ctx, "file:"+raw, 10*time.Second); err != nil {
			return fail(err)
		}
		if _, err := qc.WaitMigrate(ctx, 30*time.Second); err != nil {
			return fail(err)
		}
		if err := compressZstd(ctx, raw, vmStateZst); err != nil {
			return fail(err)
		}
		_ = os.Remove(raw)
	} else {
		uri, uerr := zstdMigrateURI(vmStateZst)
		if uerr != nil {
			return fail(uerr)
		}
		if err := qc.Migrate(ctx, uri, 10*time.Second); err != nil {
			return fail(err)
		}
		if _, err := qc.WaitMigrate(ctx, 30*time.Second); err != nil {
			return fail(err)
		}
	}
	overlayDisk := filepath.Join(rec.WorkDir, "overlay-home.ext4")
	if err := compressZstd(ctx, overlayDisk, filepath.Join(outFS, "overlay-home.ext4.zst")); err != nil {
		return fail(fmt.Errorf("compress overlay-home: %w", err))
	}
	ensureLoopDevices()
	mntState := filepath.Join(stagingRoot, "mnt-state")
	if _, err := runCmd(ctx, 15*time.Second, "mount", "-t", "ext4", "-o", "loop,ro,noload", overlayDisk, mntState); err != nil {
		return fail(fmt.Errorf("loop mount overlay-home: %w", err))
	}
	upperSrc := filepath.Join(mntState, "upper")
	if err := archiveTarZstd(ctx, upperSrc, filepath.Join(outFS, "rootfs-upper.tar.zst")); err != nil {
		_, _ = runCmd(ctx, 10*time.Second, "umount", "-l", mntState)
		return fail(fmt.Errorf("archive rootfs upper: %w", err))
	}
	ahSrc := filepath.Join(mntState, "agent-home")
	if st, serr := os.Stat(ahSrc); serr == nil && st.IsDir() {
		if err := archiveTarZstd(ctx, ahSrc, filepath.Join(outFS, "agent-home.tar.zst")); err != nil {
			log.Printf("[kata] archive agent-home backup: %v", err)
		}
	}
	_, _ = runCmd(ctx, 10*time.Second, "umount", "-l", mntState)
	_ = qc.Quit(ctx, 5*time.Second)
	_ = qc.Close()
	pid := rec.Kata.QEMUPID
	for i := 0; i < 50 && pidAlive(pid); i++ {
		time.Sleep(20 * time.Millisecond)
	}
	if pidAlive(pid) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	// Upload artifacts.
	baseKey := fmt.Sprintf("actor-snapshots/tenants/%s/actors/%s/%s",
		safeKeyPart(req.TenantID), safeKeyPart(req.ActorID), safeKeyPart(req.SnapshotID))
	locals := []struct{ name, path string }{
		{"qemu/vm-state.zst", vmStateZst},
		{"fs/overlay-home.ext4.zst", filepath.Join(outFS, "overlay-home.ext4.zst")},
		{"fs/rootfs-upper.tar.zst", filepath.Join(outFS, "rootfs-upper.tar.zst")},
	}
	if _, serr := os.Stat(filepath.Join(outFS, "agent-home.tar.zst")); serr == nil {
		locals = append(locals, struct{ name, path string }{"fs/agent-home.tar.zst", filepath.Join(outFS, "agent-home.tar.zst")})
	}
	var arts []Artifact
	var totalBytes int64
	for _, la := range locals {
		sha, sz, err := sha256File(la.path)
		if err != nil {
			return fail(err)
		}
		uri, _, err := d.s3.PutFile(ctx, baseKey+"/"+la.name, la.path)
		if err != nil {
			return fail(fmt.Errorf("upload %s: %w", la.name, err))
		}
		arts = append(arts, Artifact{Name: la.name, URI: uri, SizeBytes: sz, SHA256: sha})
		totalBytes += sz
	}
	profile := rec.Kata.HardwareProfile
	if profile == nil {
		profile, _ = d.buildHardwareProfile(ctx, SandboxConfig{})
	}
	profileMap, _ := hardwareProfileToMap(profile)
	manifest := SnapshotManifest{
		SchemaVersion: 1, SnapshotID: req.SnapshotID, Kind: "actor",
		TenantID: req.TenantID, ActorID: req.ActorID, SessionID: req.SessionID,
		Fidelity: req.Fidelity, RuntimeClass: KataRuntimeClass,
		RuntimeVersion: rec.RuntimeVersion, Arch: rec.Arch,
		ImageDigest: rec.ImageDigest, BuildTag: rec.BuildTag,
		SandboxConfigHash:          req.SandboxConfigHash,
		HardwareProfile:            profileMap,
		WorkspaceID:                req.WorkspaceID,
		WorkspaceVersionAtCapture:  req.WorkspaceVersionAtCapture,
		CheckpointVersionAtCapture: req.CheckpointVersionAtCapture,
		Compression:                "zstd", TotalBytes: totalBytes, Artifacts: arts,
		CreatedAt: time.Now().UTC(),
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
	// Per design §4.3.4, checkpoint terminates the VM and releases runtime state.
	cleanupFixedIPTapNetns(context.Background(), &TapNetState{TapName: rec.Kata.TapName, HolderPID: rec.HolderPID, HolderPodIP: rec.Holder.PodIP, GuestIP: FixedGuestIP})
	cleanupCgroupPath(rec.CgroupPath)
	if rec.Kata.QMPSocket != "" {
		_ = os.Remove(rec.Kata.QMPSocket)
	}
	d.mu.Lock()
	delete(d.states, req.RuntimeSandboxID)
	if d.stateStore != nil {
		_ = d.stateStore.Delete(req.RuntimeSandboxID)
	}
	d.mu.Unlock()
	_ = os.RemoveAll(rec.WorkDir)
	return SandboxResult{
		RuntimeSandboxID: req.RuntimeSandboxID,
		RuntimeClass:     KataRuntimeClass,
		RuntimeVersion:   rec.RuntimeVersion,
		Arch:             rec.Arch,
		ImageDigest:      rec.ImageDigest,
		BuildTag:         rec.BuildTag,
		RootfsMode:       KataRootfsApplyMode,
		CacheHit:         false,
		DurationMs:       time.Since(start).Milliseconds(),
		ManifestURI:      manifestURI,
		SizeBytes:        totalBytes,
		Artifacts:        arts,
	}, nil
}

func (d *KataDriver) Destroy(ctx context.Context, runtimeSandboxID string) error {
	if strings.TrimSpace(runtimeSandboxID) == "" {
		return nil
	}
	rec := d.getRecord(runtimeSandboxID)
	if rec != nil && rec.Kata != nil {
		d.cleanupRuntime(ctx, rec, true)
	} else {
		// Idempotent cleanup for a sandbox whose record was already removed by
		// Checkpoint (or after an agent restart): kill matching QEMU and remove
		// deterministic per-sandbox paths.
		if qpid := findKataQemuPID([]string{"-name", "ccs-" + runtimeSandboxID}); qpid > 0 {
			_ = syscall.Kill(qpid, syscall.SIGKILL)
		}
		_ = os.Remove(d.qmpPath(runtimeSandboxID))
		_ = os.RemoveAll(filepath.Join(d.cfg.WorkDir, runtimeSandboxID))
	}
	d.mu.Lock()
	delete(d.states, runtimeSandboxID)
	if d.stateStore != nil {
		_ = d.stateStore.Delete(runtimeSandboxID)
	}
	d.mu.Unlock()
	return nil
}

// findNativeKataRootfs locates the native Kata Pod container rootfs via the
// containerd-Kata shim/virtiofsd mount namespace (verified in M3-0): the host
// /run/kata-containers/.../mounts/<cid>/rootfs directory is empty; the actual
// overlay rootfs is reachable at /proc/<virtiofsd-pid>/root/<cid>/rootfs.
func findNativeKataRootfs(containerID string) (string, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil {
			continue
		}
		cmd := string(raw)
		if !strings.Contains(cmd, "virtiofsd") && !strings.Contains(cmd, "--shared-dir=/run/kata-containers/shared/sandboxes") {
			continue
		}
		p := filepath.Join("/proc", e.Name(), "root", containerID, "rootfs")
		if st, serr := os.Stat(filepath.Join(p, "opt", "claude", "server.mjs")); serr == nil && !st.IsDir() {
			return p, nil
		}
		if st, serr := os.Stat(filepath.Join(p, "etc")); serr == nil && st.IsDir() {
			if _, e := os.Stat(filepath.Join(p, "usr")); e == nil {
				return p, nil
			}
		}
	}
	return "", fmt.Errorf("native kata rootfs for container %s not found via virtiofsd mount namespace", containerID)
}

func (d *KataDriver) ApplyRootfsDiff(ctx context.Context, req ApplyRootfsDiffRequest) error {
	rc := strings.TrimSpace(req.RuntimeClass)
	if rc != "" && rc != KataRuntimeClass {
		return fmt.Errorf("%w: apply-rootfs-diff runtime_class %q", ErrUnsupported, rc)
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
	rootfs, err := findNativeKataRootfs(cid)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupported, err)
	}
	tmpDir := filepath.Join(d.cfg.WorkDir, ".apply-kata-"+cid[:min(8, len(cid))]+"-"+strconv.FormatInt(time.Now().UnixNano(), 36))
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)
	dl := filepath.Join(tmpDir, "rootfs-upper.tar.zst")
	if _, err := d.s3.GetFile(ctx, art.URI, dl, art.SHA256, art.SizeBytes); err != nil {
		return err
	}
	if err := applyRootfsDiffArchive(ctx, dl, rootfs, tmpDir); err != nil {
		return fmt.Errorf("apply rootfs-upper into native kata rootfs: %w", err)
	}
	return nil
}
