package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPinnedRootfsModeConstant(t *testing.T) {
	if GVisorRootfsMode != "overlay2-none-host-overlayfs-tmpfs-tmp" {
		t.Fatalf("rootfs mode = %q", GVisorRootfsMode)
	}
	if GVisorOverlay2Flag != "none" {
		t.Fatalf("overlay2 flag = %q, want none (M2-0 Candidate 1)", GVisorOverlay2Flag)
	}
}

func TestBuildSandboxEnv(t *testing.T) {
	env := strings.Join(buildSandboxEnv(map[string]string{"CCS_ENABLE_MOCK_HARNESS": "1", "HOME": "/custom"}), "\n")
	for _, want := range []string{
		"CCS_INNER_SANDBOX=off", "HOME=/custom", "SANDBOX_BASE_DIR=/workspace",
		"SANDBOX_IDLE_TIMEOUT_SECONDS=0", "CCS_ENABLE_MOCK_HARNESS=1",
	} {
		if !strings.Contains(env, want) {
			t.Fatalf("env missing %q:\n%s", want, env)
		}
	}
}

func TestArchiveExtractTarZstdRoundTrip(t *testing.T) {
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skip("zstd binary not available")
	}
	if _, err := exec.LookPath("tar"); err != nil {
		t.Skip("tar binary not available")
	}
	dir := t.TempDir()
	src := filepath.Join(dir, "upper")
	if err := os.MkdirAll(filepath.Join(src, "var", "tmp", "m2-probe-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "var", "tmp", "m2-probe-dir", "root.txt"), []byte("root1"), 0o644); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(dir, "rootfs-upper.tar.zst")
	if err := archiveTarZstd(context.Background(), src, archive); err != nil {
		t.Fatalf("archive: %v", err)
	}
	dst := filepath.Join(dir, "fresh")
	if err := extractTarZstd(context.Background(), archive, dst); err != nil {
		t.Fatalf("extract: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dst, "var", "tmp", "m2-probe-dir", "root.txt"))
	if err != nil || string(got) != "root1" {
		t.Fatalf("extracted marker = %q err=%v", got, err)
	}
}

func TestFindArtifactAndSafeKeyPart(t *testing.T) {
	m := &SnapshotManifest{Artifacts: []Artifact{
		{Name: "gvisor/pages.img.zst", URI: "s3://b/k", SHA256: "abc", SizeBytes: 12},
		{Name: "fs/rootfs-upper.tar.zst", URI: "s3://b/k2", SHA256: "def", SizeBytes: 3},
	}}
	a, ok := findArtifact(m, "fs/rootfs-upper.tar.zst")
	if !ok || a.SHA256 != "def" {
		t.Fatalf("artifact lookup = %+v ok=%v", a, ok)
	}
	if _, ok := findArtifact(m, "missing"); ok {
		t.Fatal("unexpected artifact found")
	}
	if got := safeKeyPart("../a b"); strings.Contains(got, "/") || strings.Contains(got, "..") {
		t.Fatalf("unsafe key part = %q", got)
	}
}
