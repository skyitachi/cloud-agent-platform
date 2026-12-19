package main

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"time"
)

func decompressZstd(ctx context.Context, src, dst string) error {
	if _, err := runCmd(ctx, 2*time.Minute, "zstd", "-d", "-q", "-f", "-o", dst, src); err != nil {
		return fmt.Errorf("zstd decompress %s: %w", src, err)
	}
	return nil
}

func compressZstd(ctx context.Context, src, dst string) error {
	if _, err := runCmd(ctx, 2*time.Minute, "zstd", "-1", "-T2", "-q", "-f", "-o", dst, src); err != nil {
		return fmt.Errorf("zstd compress %s: %w", src, err)
	}
	return nil
}

// tarArchiveArgs captures host overlay upper/lower directory contents,
// including trusted.overlay.* xattrs (opaque/redirect markers) and char-dev
// whiteouts. Wildcard xattrs-include is required for the elevated trusted.*
// namespace; otherwise GNU tar silently drops opaque directory markers.
func tarArchiveArgs(src string) []string {
	return []string{"--xattrs", "--xattrs-include=*", "--acls", "--numeric-owner", "-cf", "-", "-C", src, "."}
}

// tarExtractArgs extracts an overlay upper archive preserving char-dev
// whiteouts, trusted.* xattrs and ACLs (used for memory restore into a fresh
// host ext4 overlay upperdir and for /agent-home tarballs).
func tarExtractArgs(dest string) []string {
	return []string{"--xattrs", "--xattrs-include=*", "--acls", "--numeric-owner", "-xf", "-", "-C", dest}
}

// extractTarZstd streams `zstd -dc <archive> | tar --xattrs --xattrs-include=* --acls -xf - -C dest`.
func extractTarZstd(ctx context.Context, archive, dest string) error {
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	z := exec.CommandContext(cctx, "zstd", "-dc", archive)
	t := exec.CommandContext(cctx, "tar", tarExtractArgs(dest)...)
	pipe, err := z.StdoutPipe()
	if err != nil {
		return err
	}
	t.Stdin = pipe
	var ze, te strings.Builder
	z.Stderr = &ze
	t.Stderr = &te
	if err := z.Start(); err != nil {
		return err
	}
	if err := t.Start(); err != nil {
		_ = z.Process.Kill()
		return err
	}
	terr := t.Wait()
	z.Wait()
	if z.ProcessState == nil || !z.ProcessState.Success() {
		return fmt.Errorf("zstd -dc %s failed: %s", archive, strings.TrimSpace(ze.String()))
	}
	if terr != nil {
		return fmt.Errorf("tar extract %s failed: %v: %s", archive, terr, strings.TrimSpace(te.String()))
	}
	return nil
}

// archiveTarZstd streams `tar --xattrs --xattrs-include=* --acls -cf - -C src . | zstd -1 -T2 -q -o out`.
func archiveTarZstd(ctx context.Context, src, out string) error {
	if _, err := os.Stat(src); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	t := exec.CommandContext(cctx, "tar", tarArchiveArgs(src)...)
	z := exec.CommandContext(cctx, "zstd", "-1", "-T2", "-q", "-f", "-o", out, "-")
	pipe, err := t.StdoutPipe()
	if err != nil {
		return err
	}
	z.Stdin = pipe
	var te, ze strings.Builder
	t.Stderr = &te
	z.Stderr = &ze
	if err := t.Start(); err != nil {
		return err
	}
	if err := z.Start(); err != nil {
		_ = t.Process.Kill()
		return err
	}
	zerr := z.Wait()
	terr := t.Wait()
	if terr != nil {
		return fmt.Errorf("tar archive %s failed: %v: %s", src, terr, strings.TrimSpace(te.String()))
	}
	if zerr != nil {
		return fmt.Errorf("zstd compress %s failed: %v: %s", out, zerr, strings.TrimSpace(ze.String()))
	}
	return nil
}

func normalizeTarPath(name string) (string, error) {
	n := strings.TrimSpace(name)
	n = strings.TrimPrefix(n, "./")
	n = path.Clean(n)
	if n == "." || n == "" {
		return ".", nil
	}
	if strings.HasPrefix(n, "/") || n == ".." || strings.HasPrefix(n, "../") {
		return "", fmt.Errorf("unsafe tar path %q", name)
	}
	return n, nil
}

func isZeroCharWhiteout(hdr *tar.Header) bool {
	return hdr.Typeflag == tar.TypeChar && hdr.Devmajor == 0 && hdr.Devminor == 0
}

func headerHasOpaqueXattr(hdr *tar.Header) bool {
	for k, v := range hdr.Xattrs {
		if (k == "trusted.overlay.opaque" || k == "user.overlay.opaque") && strings.EqualFold(strings.TrimSpace(v), "y") {
			return true
		}
	}
	for k, v := range hdr.PAXRecords {
		if (k == "SCHILY.xattr.trusted.overlay.opaque" || k == "SCHILY.xattr.user.overlay.opaque" ||
			k == "trusted.overlay.opaque" || k == "user.overlay.opaque") &&
			strings.EqualFold(strings.TrimSpace(v), "y") {
			return true
		}
	}
	return false
}

func stripOverlayXattrs(hdr *tar.Header) {
	for k := range hdr.Xattrs {
		if strings.HasPrefix(k, "trusted.overlay.") || strings.HasPrefix(k, "user.overlay.") {
			delete(hdr.Xattrs, k)
		}
	}
	for k := range hdr.PAXRecords {
		if strings.HasPrefix(k, "SCHILY.xattr.trusted.overlay.") || strings.HasPrefix(k, "SCHILY.xattr.user.overlay.") {
			delete(hdr.PAXRecords, k)
		}
	}
}

func joinWithinRoot(root, rel string) (string, error) {
	cleanRoot := filepath.Clean(root)
	full := filepath.Join(cleanRoot, filepath.FromSlash(rel))
	relCheck, err := filepath.Rel(cleanRoot, full)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("path %q escapes target root %s", rel, root)
	}
	return full, nil
}

type rootfsDiffPlan struct {
	whiteouts   []string
	opaqueDirs  []string
	markerPaths []string
	present     map[string]bool
	ancestors   map[string]bool
	entries     []rootfsDiffEntry
}

type rootfsDiffEntry struct {
	rel   string
	isDir bool
}

func scanRootfsDiffTar(tarPath string) (*rootfsDiffPlan, error) {
	f, err := os.Open(tarPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	plan := &rootfsDiffPlan{
		present:   map[string]bool{},
		ancestors: map[string]bool{},
	}
	tr := tar.NewReader(f)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("scan rootfs diff: %w", err)
		}
		rel, err := normalizeTarPath(hdr.Name)
		if err != nil {
			return nil, err
		}
		if rel == "." {
			continue
		}
		base := path.Base(rel)
		parent := path.Dir(rel)
		switch {
		case base == ".wh..wh..opq":
			plan.markerPaths = append(plan.markerPaths, rel)
			if parent != "." && parent != "" {
				plan.opaqueDirs = append(plan.opaqueDirs, parent)
			}
			continue
		case strings.HasPrefix(base, ".wh."):
			plan.markerPaths = append(plan.markerPaths, rel)
			target := strings.TrimPrefix(base, ".wh.")
			if target == "" || strings.HasPrefix(target, ".wh.") {
				continue
			}
			w := target
			if parent != "." && parent != "" {
				w = path.Join(parent, target)
			}
			plan.whiteouts = append(plan.whiteouts, w)
			continue
		case isZeroCharWhiteout(hdr):
			plan.whiteouts = append(plan.whiteouts, rel)
			continue
		}
		plan.present[rel] = true
		plan.entries = append(plan.entries, rootfsDiffEntry{rel: rel, isDir: hdr.Typeflag == tar.TypeDir})
		for p := parent; p != "." && p != ""; p = path.Dir(p) {
			plan.ancestors[p] = true
		}
		if hdr.Typeflag == tar.TypeDir && headerHasOpaqueXattr(hdr) {
			plan.opaqueDirs = append(plan.opaqueDirs, rel)
		}
	}
	return plan, nil
}

// applyRootfsDiffToPlainRootfs applies a host-overlay upper tar archive to a
// plain directory tree (native gVisor Pod rootfs). Unlike raw extraction into
// an overlay upperdir, whiteout entries (direct 0:0 char devices and legacy
// .wh.<name>/opaque markers) are interpreted as deletions and opaque dirs
// hide lower children, and overlay-internal xattrs are stripped so they never
// leak into the container rootfs.
func applyRootfsDiffTar(ctx context.Context, tarPath, targetRoot string) error {
	plan, err := scanRootfsDiffTar(tarPath)
	if err != nil {
		return err
	}
	if st, err := os.Stat(targetRoot); err != nil || !st.IsDir() {
		return fmt.Errorf("target rootfs %s is not a directory: %v", targetRoot, err)
	}
	// 0) Ensure any tar whiteout marker paths never remain in the plain rootfs.
	for _, rel := range plan.markerPaths {
		full, err := joinWithinRoot(targetRoot, rel)
		if err != nil {
			return err
		}
		if err := os.RemoveAll(full); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove whiteout marker %s: %w", rel, err)
		}
	}
	// 1) Apply whiteouts.
	for _, rel := range plan.whiteouts {
		full, err := joinWithinRoot(targetRoot, rel)
		if err != nil {
			return err
		}
		if err := os.RemoveAll(full); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("apply whiteout %s: %w", rel, err)
		}
	}
	// 2) Apply opaque directories: remove children of the target dir that
	// are not part of the upper snapshot (leaving unrelated siblings alone).
	seenOpaque := map[string]bool{}
	for _, rel := range plan.opaqueDirs {
		if seenOpaque[rel] {
			continue
		}
		seenOpaque[rel] = true
		full, err := joinWithinRoot(targetRoot, rel)
		if err != nil {
			return err
		}
		info, lerr := os.Lstat(full)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				continue
			}
			return lerr
		}
		if !info.IsDir() {
			if err := os.RemoveAll(full); err != nil {
				return fmt.Errorf("clear opaque non-dir %s: %w", rel, err)
			}
			continue
		}
		var prune func(dirFull, dirRel string) error
		prune = func(dirFull, dirRel string) error {
			entries, rerr := os.ReadDir(dirFull)
			if rerr != nil {
				if os.IsNotExist(rerr) {
					return nil
				}
				return rerr
			}
			for _, e := range entries {
				childRel := path.Join(dirRel, e.Name())
				childFull := filepath.Join(dirFull, e.Name())
				keep := plan.present[childRel] || plan.ancestors[childRel]
				if keep {
					if e.IsDir() {
						if err := prune(childFull, childRel); err != nil {
							return err
						}
					}
					continue
				}
				if err := os.RemoveAll(childFull); err != nil {
					return fmt.Errorf("prune opaque dir %s entry %s: %w", rel, childRel, err)
				}
			}
			return nil
		}
		if err := prune(full, rel); err != nil {
			return err
		}
	}
	// 3) Resolve type conflicts and blocked parent chains before extraction.
	for _, ent := range plan.entries {
		full, err := joinWithinRoot(targetRoot, ent.rel)
		if err != nil {
			return err
		}
		if info, lerr := os.Lstat(full); lerr == nil {
			if ent.isDir && !info.IsDir() {
				if err := os.RemoveAll(full); err != nil {
					return err
				}
			} else if !ent.isDir && info.IsDir() {
				if err := os.RemoveAll(full); err != nil {
					return err
				}
			}
		}
		parentRel := path.Dir(ent.rel)
		for parentRel != "." && parentRel != "" {
			parentFull, perr := joinWithinRoot(targetRoot, parentRel)
			if perr != nil {
				return perr
			}
			if pinfo, serr := os.Lstat(parentFull); serr == nil && !pinfo.IsDir() {
				if err := os.RemoveAll(parentFull); err != nil {
					return err
				}
			}
			parentRel = path.Dir(parentRel)
		}
	}
	// 4) Stream a filtered tar (no whiteouts, no overlay xattrs) into GNU tar
	// so modes, ownership, ACLs, regular xattrs and symlinks are preserved.
	in, err := os.Open(tarPath)
	if err != nil {
		return err
	}
	defer in.Close()
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	extract := exec.CommandContext(cctx, "tar", tarExtractArgs(targetRoot)...)
	stdin, err := extract.StdinPipe()
	if err != nil {
		return err
	}
	var te strings.Builder
	extract.Stderr = &te
	if err := extract.Start(); err != nil {
		return err
	}
	tw := tar.NewWriter(stdin)
	tr := tar.NewReader(in)
	writeErr := error(nil)
	for {
		hdr, nerr := tr.Next()
		if nerr == io.EOF {
			break
		}
		if nerr != nil {
			writeErr = fmt.Errorf("read rootfs diff: %w", nerr)
			break
		}
		rel, perr := normalizeTarPath(hdr.Name)
		if perr != nil {
			writeErr = perr
			break
		}
		base := path.Base(rel)
		if rel == "." {
			// Root directory entry: skip to avoid overlaying root metadata or
			// old overlay filesystem bookkeeping xattrs onto the native rootfs.
			continue
		}
		if base == ".wh..wh..opq" || strings.HasPrefix(base, ".wh.") || isZeroCharWhiteout(hdr) {
			continue
		}
		outHdr := *hdr
		outHdr.Name = rel
		stripOverlayXattrs(&outHdr)
		if werr := tw.WriteHeader(&outHdr); werr != nil {
			writeErr = fmt.Errorf("write filtered tar header %s: %w", rel, werr)
			break
		}
		if outHdr.Typeflag == tar.TypeReg || outHdr.Typeflag == tar.TypeRegA || outHdr.Typeflag == tar.TypeCont || outHdr.Typeflag == tar.TypeGNUSparse {
			if _, cerr := io.Copy(tw, tr); cerr != nil {
				writeErr = fmt.Errorf("copy filtered tar entry %s: %w", rel, cerr)
				break
			}
		}
	}
	if werr := tw.Close(); werr != nil && writeErr == nil {
		writeErr = fmt.Errorf("close filtered tar: %w", werr)
	}
	_ = stdin.Close()
	werr := extract.Wait()
	if writeErr != nil {
		return writeErr
	}
	if werr != nil {
		return fmt.Errorf("extract filtered rootfs diff: %v: %s", werr, strings.TrimSpace(te.String()))
	}
	return nil
}

// applyRootfsDiffArchive decompresses fs/rootfs-upper.tar.zst and applies it
// to a plain rootfs directory using overlay whiteout/opaque semantics.
func applyRootfsDiffArchive(ctx context.Context, archive, targetRoot, tmpDir string) error {
	tarPath := filepath.Join(tmpDir, "rootfs-upper.tar")
	if err := decompressZstd(ctx, archive, tarPath); err != nil {
		return err
	}
	defer os.Remove(tarPath)
	return applyRootfsDiffTar(ctx, tarPath, targetRoot)
}
