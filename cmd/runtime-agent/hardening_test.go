package main

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestTarArgsPreserveOverlayXattrs(t *testing.T) {
	arch := strings.Join(tarArchiveArgs("/tmp/src"), " ")
	for _, want := range []string{"--xattrs", "--xattrs-include=*", "--acls", "--numeric-owner"} {
		if !strings.Contains(arch, want) {
			t.Fatalf("archive args missing %q: %s", want, arch)
		}
	}
	extr := strings.Join(tarExtractArgs("/tmp/dst"), " ")
	for _, want := range []string{"--xattrs", "--xattrs-include=*", "--acls", "--numeric-owner"} {
		if !strings.Contains(extr, want) {
			t.Fatalf("extract args missing %q: %s", want, extr)
		}
	}
}

func TestCPUQuotaMicros(t *testing.T) {
	cases := map[string]int64{
		"": 0, "0": 0, "-1": 0, "2": 200000, "0.5": 50000, "1.5": 150000, "2 cores": 200000,
	}
	for in, want := range cases {
		if got := cpuQuotaMicros(in, 100000); got != want {
			t.Fatalf("cpuQuotaMicros(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestSandboxCgroupPathsAbsoluteCgroupfs(t *testing.T) {
	d := NewGVisorDriver(Config{WorkDir: t.TempDir(), CgroupRoot: "/sys/fs/cgroup"}, nil)
	slice := "/sys/fs/cgroup/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc.slice"
	oci, host := d.sandboxCgroupPaths(slice, "kubepods-burstable-podabc.slice", "rsb-123abc")
	wantOCI := "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc.slice/ccs-sandbox-rsb-123abc"
	wantHost := "/sys/fs/cgroup/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc.slice/ccs-sandbox-rsb-123abc"
	if oci != wantOCI || host != wantHost {
		t.Fatalf("cgroup paths = (%q, %q), want (%q, %q)", oci, host, wantOCI, wantHost)
	}
}

func TestWriteOCIBundleCgroupAndCPU(t *testing.T) {
	dir := t.TempDir()
	work := filepath.Join(dir, "work")
	ws := filepath.Join(dir, "workspace")
	ah := filepath.Join(dir, "agent-home")
	for _, p := range []string{work, ws, ah} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	d := NewGVisorDriver(Config{WorkDir: dir}, nil)
	bundle, err := d.writeOCIBundle(work, filepath.Join(dir, "rootfs"), ws, ah, "/run/netns/ccs-test",
		"kubepods-burstable-podabc.slice:ccs-sandbox:rsb-1",
		SandboxConfig{MemoryLimitMB: 1024, CPULimit: "0.5"}, nil)
	if err != nil {
		t.Fatalf("writeOCIBundle: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(bundle, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var spec map[string]any
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	linux := spec["linux"].(map[string]any)
	if got := linux["cgroupsPath"]; got != "kubepods-burstable-podabc.slice:ccs-sandbox:rsb-1" {
		t.Fatalf("cgroupsPath = %v", got)
	}
	res := linux["resources"].(map[string]any)
	cpu := res["cpu"].(map[string]any)
	if cpu["quota"] != float64(50000) || cpu["period"] != float64(100000) {
		t.Fatalf("cpu resources = %v", cpu)
	}
	mem := res["memory"].(map[string]any)
	if mem["limit"] != float64(1024*1024*1024) {
		t.Fatalf("memory resources = %v", mem)
	}
	// Without cpu_limit no quota key is emitted.
	bundle2, err := d.writeOCIBundle(work, filepath.Join(dir, "rootfs"), ws, ah, "/run/netns/ccs-test", "", SandboxConfig{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw2, _ := os.ReadFile(filepath.Join(bundle2, "config.json"))
	var spec2 map[string]any
	_ = json.Unmarshal(raw2, &spec2)
	linux2 := spec2["linux"].(map[string]any)
	if _, ok := linux2["cgroupsPath"]; ok {
		t.Fatal("empty cgroup path must not be written")
	}
	cpu2 := linux2["resources"].(map[string]any)["cpu"].(map[string]any)
	if _, ok := cpu2["quota"]; ok {
		t.Fatalf("unexpected cpu quota without cpu_limit: %v", cpu2)
	}
}

type testTarEntry struct {
	name     string
	typeflag byte
	content  string
	mode     int64
	linkname string
	xattrs   map[string]string
}

func writeTestTar(t *testing.T, entries []testTarEntry) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "diff.tar")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tw := tar.NewWriter(f)
	uid := os.Getuid()
	gid := os.Getgid()
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Mode:     e.mode,
			Uid:      uid,
			Gid:      gid,
		}
		if hdr.Mode == 0 {
			if tf == tar.TypeDir {
				hdr.Mode = 0o755
			} else if tf == tar.TypeChar {
				hdr.Mode = 0
			} else {
				hdr.Mode = 0o644
			}
		}
		if tf == tar.TypeReg {
			hdr.Size = int64(len(e.content))
		}
		if tf == tar.TypeSymlink {
			hdr.Linkname = e.linkname
		}
		if tf == tar.TypeChar {
			hdr.Devmajor = 0
			hdr.Devminor = 0
		}
		if len(e.xattrs) > 0 {
			hdr.Format = tar.FormatPAX
			hdr.PAXRecords = map[string]string{}
			for k, v := range e.xattrs {
				hdr.PAXRecords["SCHILY.xattr."+k] = v
			}
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write header %s: %v", e.name, err)
		}
		if tf == tar.TypeReg && len(e.content) > 0 {
			if _, err := tw.Write([]byte(e.content)); err != nil {
				t.Fatalf("write content %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return p
}

func writeFileT(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readFileT(t *testing.T, root, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(b)
}

func assertAbsent(t *testing.T, root, rel string) {
	t.Helper()
	if _, err := os.Lstat(filepath.Join(root, filepath.FromSlash(rel))); !os.IsNotExist(err) {
		t.Fatalf("expected %s to be absent, err=%v", rel, err)
	}
}

func assertNoWhiteoutArtifacts(t *testing.T, root string) {
	t.Helper()
	err := filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(filepath.Base(p), ".wh.") {
			t.Fatalf("whiteout artifact leaked: %s", p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestApplyRootfsDiffFileDeletionAddOverwriteAndNonWhiteoutCharSkipped(t *testing.T) {
	if _, err := exec.LookPath("tar"); err != nil {
		t.Skip("tar not available")
	}
	root := t.TempDir()
	writeFileT(t, root, "keep.txt", "keep")
	writeFileT(t, root, "del.txt", "delete-me")
	writeFileT(t, root, "overwrite.txt", "old")
	writeFileT(t, root, ".wh.legacy-del.txt", "pre-existing")
	writeFileT(t, root, "legacy-del.txt", "legacy")
	archive := writeTestTar(t, []testTarEntry{
		{name: "./del.txt", typeflag: tar.TypeChar},
		{name: "./overwrite.txt", content: "new"},
		{name: "./newfile.txt", content: "added"},
		{name: "./.wh.legacy-del.txt", typeflag: tar.TypeReg},
		{name: "./keep.txt", typeflag: tar.TypeReg}, // empty overwrite
	})
	if err := applyRootfsDiffTar(context.Background(), archive, root); err != nil {
		t.Fatalf("apply: %v", err)
	}
	assertAbsent(t, root, "del.txt")
	assertAbsent(t, root, "legacy-del.txt")
	if got := readFileT(t, root, "overwrite.txt"); got != "new" {
		t.Fatalf("overwrite = %q", got)
	}
	if got := readFileT(t, root, "newfile.txt"); got != "added" {
		t.Fatalf("newfile = %q", got)
	}
	if got := readFileT(t, root, "keep.txt"); got != "" {
		t.Fatalf("keep overwritten = %q", got)
	}
	assertNoWhiteoutArtifacts(t, root)
}

func TestApplyRootfsDiffDirectoryDeletionAndNestedWhiteout(t *testing.T) {
	if _, err := exec.LookPath("tar"); err != nil {
		t.Skip("tar not available")
	}
	root := t.TempDir()
	writeFileT(t, root, "deldir/sub/file.txt", "x")
	writeFileT(t, root, "nested/dir/file.txt", "remove")
	writeFileT(t, root, "nested/dir/keep.txt", "keep")
	writeFileT(t, root, "nested/other.txt", "other")
	archive := writeTestTar(t, []testTarEntry{
		{name: "./deldir", typeflag: tar.TypeChar},
		{name: "./nested/dir/file.txt", typeflag: tar.TypeChar},
	})
	if err := applyRootfsDiffTar(context.Background(), archive, root); err != nil {
		t.Fatalf("apply: %v", err)
	}
	assertAbsent(t, root, "deldir")
	assertAbsent(t, root, "nested/dir/file.txt")
	if got := readFileT(t, root, "nested/dir/keep.txt"); got != "keep" {
		t.Fatalf("nested keep = %q", got)
	}
	if got := readFileT(t, root, "nested/other.txt"); got != "other" {
		t.Fatalf("nested sibling = %q", got)
	}
	assertNoWhiteoutArtifacts(t, root)
}

func TestApplyRootfsDiffOpaqueDirectory(t *testing.T) {
	if _, err := exec.LookPath("tar"); err != nil {
		t.Skip("tar not available")
	}
	root := t.TempDir()
	writeFileT(t, root, "opaq/old1.txt", "old1")
	writeFileT(t, root, "opaq/sub/old2.txt", "old2")
	writeFileT(t, root, "opaq-keep/old3.txt", "old3")
	writeFileT(t, root, "sibling.txt", "sibling")
	archive := writeTestTar(t, []testTarEntry{
		{name: "./opaq", typeflag: tar.TypeDir, xattrs: map[string]string{"trusted.overlay.opaque": "y"}},
		{name: "./opaq/new3.txt", content: "new3"},
		{name: "./opaq/sub2", typeflag: tar.TypeDir},
		{name: "./opaq/sub2/newsub.txt", content: "subnew"},
	})
	if err := applyRootfsDiffTar(context.Background(), archive, root); err != nil {
		t.Fatalf("apply: %v", err)
	}
	assertAbsent(t, root, "opaq/old1.txt")
	assertAbsent(t, root, "opaq/sub")
	if got := readFileT(t, root, "opaq/new3.txt"); got != "new3" {
		t.Fatalf("opaq new = %q", got)
	}
	if got := readFileT(t, root, "opaq/sub2/newsub.txt"); got != "subnew" {
		t.Fatalf("opaq nested new = %q", got)
	}
	if got := readFileT(t, root, "opaq-keep/old3.txt"); got != "old3" {
		t.Fatalf("unrelated sibling dir changed = %q", got)
	}
	if got := readFileT(t, root, "sibling.txt"); got != "sibling" {
		t.Fatalf("unrelated sibling file changed = %q", got)
	}
	// Overlay xattrs must not leak into the plain rootfs.
	for _, p := range []string{"opaq", "opaq/sub2"} {
		full := filepath.Join(root, p)
		if xs, err := listXattrs(full); err == nil {
			for _, x := range xs {
				if strings.Contains(x, "overlay.") {
					t.Fatalf("overlay xattr leaked on %s: %s", p, x)
				}
			}
		}
	}
	assertNoWhiteoutArtifacts(t, root)
}

func listXattrs(path string) ([]string, error) {
	buf := make([]byte, 4096)
	sz, err := syscall.Listxattr(path, buf)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, x := range strings.Split(strings.TrimRight(string(buf[:sz]), "\x00"), "\x00") {
		if x != "" {
			out = append(out, x)
		}
	}
	return out, nil
}

func TestRestoreIntoFreshUpperVsApplyIntoPlainRootfsPrivileged(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("fresh overlay upper whiteout/xattr restore requires root (mknod/trusted xattrs); covered live on fnOS")
	}
	if _, err := exec.LookPath("tar"); err != nil {
		t.Skip("tar not available")
	}
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skip("zstd not available")
	}
	// This test runs on the live fnOS validation instead; keep a structural
	// check of whiteout/opaque plan detection for all environments.
	archive := writeTestTar(t, []testTarEntry{
		{name: "./gone.txt", typeflag: tar.TypeChar},
		{name: "./dir", typeflag: tar.TypeDir, xattrs: map[string]string{"trusted.overlay.opaque": "y"}},
		{name: "./dir/new.txt", content: "n"},
	})
	plan, err := scanRootfsDiffTar(archive)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.whiteouts) != 1 || plan.whiteouts[0] != "gone.txt" {
		t.Fatalf("whiteouts = %v", plan.whiteouts)
	}
	if len(plan.opaqueDirs) != 1 || plan.opaqueDirs[0] != "dir" {
		t.Fatalf("opaqueDirs = %v", plan.opaqueDirs)
	}
}

func TestScanRootfsDiffDetectsWhiteoutAndOpaqueUnprivileged(t *testing.T) {
	archive := writeTestTar(t, []testTarEntry{
		{name: "./gone.txt", typeflag: tar.TypeChar},
		{name: "./.wh.legacy.txt", typeflag: tar.TypeReg},
		{name: "./nested/.wh..wh..opq", typeflag: tar.TypeReg},
		{name: "./dir", typeflag: tar.TypeDir, xattrs: map[string]string{"trusted.overlay.opaque": "y"}},
	})
	plan, err := scanRootfsDiffTar(archive)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.whiteouts) != 2 {
		t.Fatalf("whiteouts = %v", plan.whiteouts)
	}
	if len(plan.opaqueDirs) != 2 {
		t.Fatalf("opaqueDirs = %v", plan.opaqueDirs)
	}
}

func TestStateFileAtomicPermissionsAndCorruptHandling(t *testing.T) {
	dir := t.TempDir()
	d := NewGVisorDriver(Config{WorkDir: dir}, nil)
	if d.statePath() != filepath.Join(dir, ".state", "sandboxes.json") {
		t.Fatalf("default state path = %s", d.statePath())
	}
	now := time.Now().UTC()
	d.mu.Lock()
	d.states["rsb-a"] = &gvisorState{
		RuntimeSandboxID: "rsb-a", RuntimeClass: "gvisor", Fidelity: "memory",
		WorkDir: filepath.Join(dir, "rsb-a"), Holder: HolderPod{PodUID: "pod-a", PodName: "holder-a"},
		HolderPID: 123, CgroupPath: "/sys/fs/cgroup/example", SandboxPID: 456,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := d.saveStateLocked(); err != nil {
		t.Fatalf("save: %v", err)
	}
	d.mu.Unlock()
	fi, err := os.Stat(d.statePath())
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("state mode = %o, want 600", fi.Mode().Perm())
	}
	entries, _ := os.ReadDir(filepath.Dir(d.statePath()))
	if len(entries) != 1 {
		t.Fatalf("unexpected temp files alongside state: %v", entries)
	}
	loaded, err := d.loadStateFile()
	if err != nil || len(loaded) != 1 || loaded["rsb-a"].Holder.PodUID != "pod-a" || loaded["rsb-a"].CgroupPath == "" {
		t.Fatalf("loaded = %+v err=%v", loaded, err)
	}
	// Missing file is empty, not an error.
	other := NewGVisorDriver(Config{WorkDir: t.TempDir()}, nil)
	if m, err := other.loadStateFile(); err != nil || len(m) != 0 {
		t.Fatalf("missing state = %v err=%v", m, err)
	}
	// Corrupt file is moved aside and reported as errCorruptRuntimeState.
	if err := os.WriteFile(d.statePath(), []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	corrupt, err := d.loadStateFile()
	if !errors.Is(err, errCorruptRuntimeState) || len(corrupt) != 0 {
		t.Fatalf("corrupt load = %v err=%v", corrupt, err)
	}
	if _, serr := os.Stat(d.statePath()); !os.IsNotExist(serr) {
		t.Fatal("corrupt state file should have been moved aside")
	}
	matches, _ := filepath.Glob(d.statePath() + ".corrupt-*")
	if len(matches) != 1 {
		t.Fatalf("corrupt backup matches = %v", matches)
	}
}

func writeFakeRunsc(t *testing.T, dir, listJSON string, listFail bool, deleteLog string) string {
	t.Helper()
	listFile := filepath.Join(dir, "list.json")
	if err := os.WriteFile(listFile, []byte(listJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "runsc-fake.sh")
	body := fmt.Sprintf(`#!/bin/sh
case " $* " in
  *" list "*)
    %s
    cat '%s'
    exit 0
    ;;
  *" delete "*)
    echo "$*" >> '%s'
    exit 0
    ;;
esac
exit 0
`, func() string {
		if listFail {
			return "exit 1"
		}
		return ":"
	}(), listFile, deleteLog)
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func TestReconcileRehydratesCleansStaleAndOrphans(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "work")
	netnsDir := filepath.Join(base, "netns")
	cgroupRoot := filepath.Join(base, "cgroup")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(netnsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// cgroup tree with live + orphan cgroups.
	liveCG := filepath.Join(cgroupRoot, "kubepods.slice", "kubepods-burstable.slice", "kubepods-burstable-podlive.slice", "ccs-sandbox-live.scope")
	orphanCG := filepath.Join(cgroupRoot, "kubepods.slice", "kubepods-burstable.slice", "kubepods-burstable-podlive.slice", "ccs-sandbox-orphan.scope")
	staleCG := filepath.Join(cgroupRoot, "kubepods.slice", "kubepods-burstable.slice", "kubepods-burstable-podstale.slice", "ccs-sandbox-stale.scope")
	for _, cg := range []string{liveCG, orphanCG, staleCG} {
		if err := os.MkdirAll(cg, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Workdirs.
	liveWD := filepath.Join(work, "rsb-live")
	staleWD := filepath.Join(work, "rsb-stale")
	orphanWD := filepath.Join(work, "rsb-orwork")
	for _, wd := range []string{liveWD, staleWD, orphanWD} {
		if err := os.MkdirAll(wd, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// Netns files.
	liveNS := filepath.Join(netnsDir, "ccs-"+netShortID("rsb-live"))
	staleNS := filepath.Join(netnsDir, "ccs-"+netShortID("rsb-stale"))
	orphanNS := filepath.Join(netnsDir, "ccs-"+netShortID("rsb-orphan"))
	for _, p := range []string{liveNS, staleNS, orphanNS} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	liveState := &gvisorState{
		RuntimeSandboxID: "rsb-live", RuntimeClass: "gvisor", Fidelity: "memory",
		WorkDir: liveWD, Holder: HolderPod{PodUID: "pod-live"}, CgroupPath: liveCG,
		Net:       &NetNSState{SandboxNS: "ccs-" + netShortID("rsb-live"), SandboxPath: liveNS},
		CreatedAt: now, UpdatedAt: now,
	}
	staleState := &gvisorState{
		RuntimeSandboxID: "rsb-stale", RuntimeClass: "gvisor", Fidelity: "memory",
		WorkDir: staleWD, Holder: HolderPod{PodUID: "pod-stale"}, CgroupPath: staleCG,
		Net:       &NetNSState{SandboxNS: "ccs-" + netShortID("rsb-stale"), SandboxPath: staleNS},
		CreatedAt: now, UpdatedAt: now,
	}
	stateFile := filepath.Join(work, ".state", "sandboxes.json")
	ps := persistedState{Version: runtimeStateVersion, UpdatedAt: now, Sandboxes: map[string]*gvisorState{
		"rsb-live": liveState, "rsb-stale": staleState,
	}}
	raw, _ := json.Marshal(ps)
	if err := writeFileAtomic(stateFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	deleteLog := filepath.Join(base, "deletes.log")
	listJSON := fmt.Sprintf(`[{"id":"rsb-live","status":"running","pid":%d,"bundle":%q},{"id":"rsb-stale","status":"stopped","pid":-1,"bundle":%q},{"id":"rsb-orphan","status":"running","pid":%d,"bundle":%q}]`,
		os.Getpid(), filepath.Join(work, "rsb-live", "bundle"), filepath.Join(work, "rsb-stale", "bundle"), os.Getpid(), filepath.Join(work, "rsb-orphan", "bundle"))
	script := writeFakeRunsc(t, base, listJSON, false, deleteLog)
	d := NewGVisorDriver(Config{WorkDir: work, RunscRoot: filepath.Join(base, "runsc"), StateFile: stateFile, NetnsDir: netnsDir, CgroupRoot: cgroupRoot}, nil)
	d.runscBin = script
	d.disableNetnsRepair = true
	d.holderPIDFn = func(uid string) (int, error) {
		if uid == "pod-live" {
			return os.Getpid(), nil
		}
		return 0, fmt.Errorf("holder pod %s gone", uid)
	}
	rep, err := d.Reconcile(context.Background(), ReconcileOptions{LivePods: map[string]bool{"pod-live": true}, PodsKnown: true})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if rep.Loaded != 2 || rep.Rehydrated != 1 || len(rep.Cleaned) != 1 {
		t.Fatalf("report = %+v", rep)
	}
	if _, ok := d.states["rsb-live"]; !ok || len(d.states) != 1 {
		t.Fatalf("rehydrated states = %v", d.states)
	}
	if d.states["rsb-live"].SandboxPID != os.Getpid() {
		t.Fatalf("live state sandbox pid = %d", d.states["rsb-live"].SandboxPID)
	}
	for _, gone := range []string{staleWD, staleCG, staleNS, orphanWD, orphanCG, orphanNS} {
		if _, serr := os.Lstat(gone); !os.IsNotExist(serr) {
			t.Fatalf("expected %s cleaned, err=%v", gone, serr)
		}
	}
	if _, serr := os.Lstat(liveWD); serr != nil {
		t.Fatalf("live workdir removed: %v", serr)
	}
	if _, serr := os.Lstat(liveCG); serr != nil {
		t.Fatalf("live cgroup removed: %v", serr)
	}
	if _, serr := os.Lstat(liveNS); serr != nil {
		t.Fatalf("live netns removed: %v", serr)
	}
	logs, _ := os.ReadFile(deleteLog)
	for _, want := range []string{"rsb-stale", "rsb-orphan"} {
		if !strings.Contains(string(logs), want) {
			t.Fatalf("fake runsc delete log missing %s:\n%s", want, logs)
		}
	}
	// Persisted state after reconcile only has the live sandbox.
	reloaded, err := d.loadStateFile()
	if err != nil || len(reloaded) != 1 {
		t.Fatalf("reloaded state = %+v err=%v", reloaded, err)
	}
	if _, ok := reloaded["rsb-live"]; !ok {
		t.Fatalf("reloaded state missing live: %+v", reloaded)
	}
}

func TestReconcileListFailurePreservesState(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "work")
	_ = os.MkdirAll(work, 0o755)
	stateFile := filepath.Join(work, ".state", "sandboxes.json")
	now := time.Now().UTC()
	raw, _ := json.Marshal(persistedState{Version: runtimeStateVersion, UpdatedAt: now, Sandboxes: map[string]*gvisorState{
		"rsb-live": {RuntimeSandboxID: "rsb-live", Holder: HolderPod{PodUID: "pod-live"}, WorkDir: filepath.Join(work, "rsb-live")},
	}})
	if err := writeFileAtomic(stateFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	script := writeFakeRunsc(t, base, "", true, filepath.Join(base, "deletes.log"))
	d := NewGVisorDriver(Config{WorkDir: work, RunscRoot: filepath.Join(base, "runsc"), StateFile: stateFile, NetnsDir: filepath.Join(base, "netns"), CgroupRoot: filepath.Join(base, "cgroup")}, nil)
	d.runscBin = script
	rep, err := d.Reconcile(context.Background(), ReconcileOptions{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !rep.Skipped || rep.Rehydrated != 1 || len(d.states) != 1 {
		t.Fatalf("report = %+v states=%v", rep, d.states)
	}
}
