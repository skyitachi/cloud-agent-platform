package workspace

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var shaRe = regexp.MustCompile(`^[a-f0-9]{64}$`)

// Local stores manifests and content-addressed blobs under a local directory.
// The directory is mounted on a persistent volume so container and cluster
// restarts keep workspace data.
type Local struct {
	dir string
}

func NewLocal(dir string) (*Local, error) {
	if dir == "" {
		dir = "/tmp/ccs-workspaces"
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, err
	}
	return &Local{dir: abs}, nil
}

func (l *Local) blobPath(tenantID, sha string) (string, error) {
	if !shaRe.MatchString(sha) {
		return "", fmt.Errorf("workspace: invalid sha %q", sha)
	}
	if tenantID == "" || strings.ContainsAny(tenantID, `/\`) || tenantID == "." || tenantID == ".." {
		return "", fmt.Errorf("workspace: invalid tenant %q", tenantID)
	}
	return filepath.Join(l.dir, "tenants", tenantID, "blobs", sha[:2], sha), nil
}

func (l *Local) PutBlob(_ context.Context, tenantID, sha string, r io.Reader) error {
	full, err := l.blobPath(tenantID, sha)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(full), ".blob-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()

	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(tmp, h), r); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != sha {
		return fmt.Errorf("workspace: blob sha mismatch: got %s want %s", got, sha)
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return err
	}
	return os.Rename(tmpName, full)
}

func (l *Local) OpenBlob(_ context.Context, tenantID, sha string) (io.ReadCloser, int64, error) {
	full, err := l.blobPath(tenantID, sha)
	if err != nil {
		return nil, 0, err
	}
	f, err := os.Open(full)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, ErrNotFound
		}
		return nil, 0, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return f, st.Size(), nil
}

func (l *Local) HasBlob(_ context.Context, tenantID, sha string) (bool, error) {
	full, err := l.blobPath(tenantID, sha)
	if err != nil {
		return false, err
	}
	_, err = os.Stat(full)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

func (l *Local) manifestPath(tenantID, workspaceID string, version int64) (string, error) {
	if tenantID == "" || strings.ContainsAny(tenantID, `/\`) || tenantID == "." || tenantID == ".." {
		return "", fmt.Errorf("workspace: invalid tenant %q", tenantID)
	}
	if workspaceID == "" || strings.ContainsAny(workspaceID, `/\`) || workspaceID == "." || workspaceID == ".." {
		return "", fmt.Errorf("workspace: invalid workspace %q", workspaceID)
	}
	var suffix [6]byte
	if _, err := cryptorand.Read(suffix[:]); err != nil {
		return "", err
	}
	name := fmt.Sprintf("v%d-%s.json", version, hex.EncodeToString(suffix[:]))
	return filepath.Join(l.dir, "tenants", tenantID, "workspaces", workspaceID, "manifests", name), nil
}

func (l *Local) PutManifest(_ context.Context, tenantID, workspaceID string, version int64, m Manifest) (string, error) {
	full, err := l.manifestPath(tenantID, workspaceID, version)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return "", err
	}
	m.Version = version
	m.WorkspaceID = workspaceID
	if m.UpdatedAt.IsZero() {
		m.UpdatedAt = time.Now().UTC()
	}
	if m.Entries == nil {
		m.Entries = []Entry{}
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return "", err
	}
	tmp := full + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, full); err != nil {
		return "", err
	}
	return "file://" + full, nil
}

func (l *Local) GetManifest(_ context.Context, uri string) (Manifest, error) {
	var m Manifest
	const prefix = "file://"
	if !strings.HasPrefix(uri, prefix) {
		return m, fmt.Errorf("workspace: unsupported manifest uri %q", uri)
	}
	full, err := filepath.Abs(strings.TrimPrefix(uri, prefix))
	if err != nil {
		return m, err
	}
	if full != l.dir && !strings.HasPrefix(full, l.dir+string(os.PathSeparator)) {
		return m, fmt.Errorf("workspace: manifest uri escapes root")
	}
	data, err := os.ReadFile(full)
	if err != nil {
		if os.IsNotExist(err) {
			return m, ErrNotFound
		}
		return m, err
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return m, err
	}
	if m.Entries == nil {
		m.Entries = []Entry{}
	}
	return m, nil
}

func (l *Local) DeleteManifest(_ context.Context, uri string) error {
	const prefix = "file://"
	if !strings.HasPrefix(uri, prefix) {
		return fmt.Errorf("workspace: unsupported manifest uri %q", uri)
	}
	full, err := filepath.Abs(strings.TrimPrefix(uri, prefix))
	if err != nil {
		return err
	}
	if full != l.dir && !strings.HasPrefix(full, l.dir+string(os.PathSeparator)) {
		return fmt.Errorf("workspace: manifest uri escapes root")
	}
	if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (l *Local) collectReferenced(tenantDir string) map[string]bool {
	referenced := map[string]bool{}
	manifestRoot := filepath.Join(tenantDir, "workspaces")
	_ = filepath.WalkDir(manifestRoot, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".json") {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return nil
		}
		var m Manifest
		if json.Unmarshal(data, &m) != nil {
			return nil
		}
		for _, e := range m.Entries {
			if e.SHA256 != "" {
				referenced[e.SHA256] = true
			}
		}
		return nil
	})
	return referenced
}

// Sweep deletes blobs that are not referenced by any manifest on disk and are
// older than minAge. The age guard protects blobs uploaded by an in-flight
// turn that has not written its manifest yet.
func (l *Local) Sweep(_ context.Context, minAge time.Duration) (int, error) {
	tenantsDir := filepath.Join(l.dir, "tenants")
	tenants, err := os.ReadDir(tenantsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	deleted := 0
	cutoff := time.Now().Add(-minAge)
	for _, t := range tenants {
		if !t.IsDir() {
			continue
		}
		tenantDir := filepath.Join(tenantsDir, t.Name())
		referenced := l.collectReferenced(tenantDir)
		blobRoot := filepath.Join(tenantDir, "blobs")
		_ = filepath.WalkDir(blobRoot, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			name := d.Name()
			if referenced[name] {
				return nil
			}
			info, err := d.Info()
			if err != nil || info.ModTime().After(cutoff) {
				return nil
			}
			if os.Remove(p) == nil {
				deleted++
			}
			return nil
		})
	}
	return deleted, nil
}

// RemoveUnreferencedBlobs immediately removes specific blobs when no manifest
// in the tenant references them (used after failed/aborted turns and erasure).
func (l *Local) RemoveUnreferencedBlobs(_ context.Context, tenantID string, shas []string) (int, error) {
	if len(shas) == 0 {
		return 0, nil
	}
	tenantDir := filepath.Join(l.dir, "tenants", tenantID)
	if _, err := os.Stat(tenantDir); os.IsNotExist(err) {
		return 0, nil
	}
	referenced := l.collectReferenced(tenantDir)
	seen := map[string]bool{}
	deleted := 0
	for _, sha := range shas {
		if sha == "" || seen[sha] || referenced[sha] {
			continue
		}
		seen[sha] = true
		full, err := l.blobPath(tenantID, sha)
		if err != nil {
			continue
		}
		if err := os.Remove(full); err == nil {
			deleted++
		}
	}
	return deleted, nil
}
