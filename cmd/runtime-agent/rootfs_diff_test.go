package main

import (
	"archive/tar"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestNormalizeAndJoinWithinRootSafety(t *testing.T) {
	if p, err := normalizeTarPath("./a/b/c"); err != nil || p != "a/b/c" {
		t.Fatalf("normalize = %q err=%v", p, err)
	}
	for _, bad := range []string{"/abs", "../escape", "a/../../b"} {
		if p, err := normalizeTarPath(bad); err == nil {
			t.Fatalf("normalizeTarPath(%q) = %q, want error", bad, p)
		}
	}
	if p, err := normalizeTarPath(""); err != nil || p != "." {
		t.Fatalf("normalizeTarPath(empty) = %q err=%v", p, err)
	}
	root := t.TempDir()
	if p, err := joinWithinRoot(root, "a/b"); err != nil || p != filepath.Join(root, "a/b") {
		t.Fatalf("joinWithinRoot = %q err=%v", p, err)
	}
	if _, err := joinWithinRoot(root, "../outside"); err == nil {
		t.Fatal("escape should be rejected")
	}
}

func TestOverlayXattrHelpers(t *testing.T) {
	hdr := &tar.Header{
		Xattrs: map[string]string{"trusted.overlay.opaque": "y"},
		PAXRecords: map[string]string{
			"SCHILY.xattr.trusted.overlay.opaque": "y",
			"SCHILY.xattr.user.keep":              "v",
		},
	}
	if !headerHasOpaqueXattr(hdr) {
		t.Fatal("opaque xattr not detected")
	}
	stripOverlayXattrs(hdr)
	if _, ok := hdr.Xattrs["trusted.overlay.opaque"]; ok {
		t.Fatal("Xattrs trusted.overlay.* was not stripped")
	}
	if _, ok := hdr.PAXRecords["SCHILY.xattr.trusted.overlay.opaque"]; ok {
		t.Fatal("PAX trusted.overlay.* was not stripped")
	}
	if hdr.PAXRecords["SCHILY.xattr.user.keep"] != "v" {
		t.Fatal("unrelated xattr should be preserved")
	}
	if !isZeroCharWhiteout(&tar.Header{Typeflag: tar.TypeChar, Devmajor: 0, Devminor: 0, Name: "a"}) {
		t.Fatal("0:0 char device should be a whiteout")
	}
	if isZeroCharWhiteout(&tar.Header{Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3, Name: "a"}) {
		t.Fatal("non-zero char device is not a whiteout")
	}
}

func TestZstdCompressDecompressRoundTrip(t *testing.T) {
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skip("zstd not installed")
	}
	dir := t.TempDir()
	in := filepath.Join(dir, "in.bin")
	data := []byte(strings.Repeat("overlay-whiteout-test-", 4096))
	if err := os.WriteFile(in, data, 0o600); err != nil {
		t.Fatal(err)
	}
	zst := filepath.Join(dir, "in.zst")
	if err := compressZstd(context.Background(), in, zst); err != nil {
		t.Fatalf("compressZstd: %v", err)
	}
	out := filepath.Join(dir, "out.bin")
	if err := decompressZstd(context.Background(), zst, out); err != nil {
		t.Fatalf("decompressZstd: %v", err)
	}
	got, err := os.ReadFile(out)
	if err != nil || string(got) != string(data) {
		t.Fatalf("roundtrip mismatch err=%v len=%d", err, len(got))
	}
}
