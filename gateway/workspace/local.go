package workspace

import (
	"context"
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
	return filepath.Join(l.dir, "tenants", tenantID, "workspaces", workspaceID, "manifests", fmt.Sprintf("v%d.json", version)), nil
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
