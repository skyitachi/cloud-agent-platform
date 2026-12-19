package main

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestKataQEMUArgsPinnedLayout(t *testing.T) {
	d := NewKataDriver(Config{
		WorkDir: t.TempDir(), KataQMPDir: filepath.Join(t.TempDir(), "qmp"),
		KataKernel: "/kernel/vmlinuz", KataInitrd: "/initrd/kata-initrd.img",
		KataBaseRootfs: "/base/image-rootfs.ext4", KataQEMUBin: "/opt/kata/bin/qemu-system-x86_64",
	}, nil)
	workDir := filepath.Join(d.cfg.WorkDir, "rsb-1")
	args := d.qemuArgs("rsb-1", workDir, "ccstap01234567", []string{"10.43.0.10"}, []string{"svc.cluster.local"}, 4, "ZW52", false, 2, 1024)
	joined := strings.Join(args, "\n")
	for _, want := range []string{
		"-name\nccs-rsb-1",
		"-machine\nq35,accel=kvm,usb=off,vmport=off",
		"-cpu\nhost,pmu=off",
		"-smp\n2",
		"-m\n1024M",
		"-kernel\n/kernel/vmlinuz",
		"-initrd\n/initrd/kata-initrd.img",
		"-netdev\ntap,id=net0,ifname=ccstap01234567,script=no,downscript=no",
		"virtio-net-pci,netdev=net0,mac=" + FixedGuestMAC + ",bus=pcie.0,addr=0x4",
		"file=/base/image-rootfs.ext4,if=none,id=drv_base,format=raw,readonly=on,cache=none,aio=threads",
		"virtio-blk-pci,drive=drv_base,bus=pcie.0,addr=0x5,serial=ccs-base",
		"file=" + filepath.Join(workDir, "overlay-home.ext4") + ",if=none,id=drv_state,format=raw,cache=none,aio=threads",
		"virtio-blk-pci,drive=drv_state,bus=pcie.0,addr=0x6,serial=ccs-state",
		"file=" + filepath.Join(workDir, "workspace.ext4") + ",if=none,id=drv_ws,format=raw,cache=none,aio=threads",
		"virtio-blk-pci,drive=drv_ws,bus=pcie.0,addr=0x7,serial=ccs-ws",
		"console=ttyS0 quiet panic=1 ccs.dns=10.43.0.10 ccs.search=svc.cluster.local ccs.ndots=4 ccs.env_b64=ZW52",
		"unix:" + filepath.Join(d.qmpDir, "rsb-1.qmp") + ",server=on,wait=off",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("qemu args missing %q:\n%s", want, joined)
		}
	}
	for _, forbidden := range []string{"virtio-serial", "vhost-vsock", "vhost-user-fs", "-incoming"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("qemu args must not contain %q", forbidden)
		}
	}
	incoming := d.qemuArgs("rsb-2", workDir, "tap", nil, nil, 4, "", true, 2, 1024)
	if got := incoming[len(incoming)-2]; got != "-incoming" || incoming[len(incoming)-1] != "defer" {
		t.Fatalf("incoming args tail = %v", incoming[len(incoming)-2:])
	}
}

func TestKataSizingEnvEncodingAndProbeUnavailable(t *testing.T) {
	d := NewKataDriver(Config{
		WorkDir: t.TempDir(), KataKernel: filepath.Join(t.TempDir(), "missing-kernel"),
		KataInitrd: filepath.Join(t.TempDir(), "missing-initrd"), KataBaseRootfs: filepath.Join(t.TempDir(), "missing-base"),
	}, nil)
	v, m := d.computeSizing(SandboxConfig{})
	if v != 2 || m != 1024 {
		t.Fatalf("default sizing = %d/%d", v, m)
	}
	v, m = d.computeSizing(SandboxConfig{CPULimit: "3.2", MemoryLimitMB: 8192})
	if v != 4 || m != 3584 {
		t.Fatalf("clamped sizing = %d/%d", v, m)
	}
	v, m = d.computeSizing(SandboxConfig{CPULimit: "0.5", MemoryLimitMB: 64})
	if v != 1 || m != 512 {
		t.Fatalf("min sizing = %d/%d", v, m)
	}
	b64 := d.envListToB64(map[string]string{"B": "2", "A": "1", "BAD\nKEY": "x"})
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || string(raw) != "A=1\nB=2\n" {
		t.Fatalf("env b64 = %q -> %q err=%v", b64, raw, err)
	}
	if d.envListToB64(nil) != "" {
		t.Fatal("empty env should encode empty string")
	}
	info, err := d.ProbeInfo(context.Background())
	if err != nil {
		t.Fatalf("ProbeInfo: %v", err)
	}
	if info.RuntimeClass != KataRuntimeClass || info.SupportsMemory || info.RootfsMode != KataRootfsApplyMode {
		t.Fatalf("probe info = %+v", info)
	}
	if _, err := d.buildHardwareProfile(context.Background(), SandboxConfig{}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("buildHardwareProfile without prerequisites err = %v", err)
	}
	if _, err := d.BootFresh(context.Background(), BootFreshRequest{RuntimeSandboxID: "rsb-1", RuntimeClass: "gvisor"}); err == nil {
		t.Fatal("BootFresh should reject wrong runtime_class")
	}
	if _, err := d.Restore(context.Background(), RestoreRequest{RuntimeSandboxID: "rsb-1", ManifestURI: "s3://x/m.json", RuntimeClass: "gvisor", Holder: HolderPod{PodUID: "p", PodIP: "10.0.0.2"}}); err == nil {
		t.Fatal("Restore should reject wrong runtime_class")
	}
	if err := d.Destroy(context.Background(), ""); err != nil {
		t.Fatalf("Destroy empty id: %v", err)
	}
}

func TestDecompressZstdSparseRoundTrip(t *testing.T) {
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skip("zstd not installed")
	}
	dir := t.TempDir()
	src := filepath.Join(dir, "sparse.bin")
	f, err := os.OpenFile(src, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	const size = 4 * 1024 * 1024
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("HEAD-DATA"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("TAIL-DATA"), size-9); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	zst := filepath.Join(dir, "sparse.bin.zst")
	if err := compressZstd(context.Background(), src, zst); err != nil {
		t.Fatalf("compressZstd: %v", err)
	}
	dst := filepath.Join(dir, "out.bin")
	if err := decompressZstdSparse(context.Background(), zst, dst, size); err != nil {
		t.Fatalf("decompressZstdSparse: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != size || string(got[:9]) != "HEAD-DATA" || string(got[size-9:]) != "TAIL-DATA" {
		t.Fatalf("roundtrip content mismatch len=%d", len(got))
	}
	if err := decompressZstdSparse(context.Background(), zst, filepath.Join(dir, "bad.bin"), size+1); err == nil {
		t.Fatal("expected size mismatch error")
	}
	if _, err := os.Stat(filepath.Join(dir, "bad.bin")); !os.IsNotExist(err) {
		t.Fatal("failed decompress should remove destination")
	}
}
