// Package snapshot stores immutable workspace/checkpoint tarballs. P0 uses a
// local directory; the Store interface is the seam for S3/OSS later.
package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type Store interface {
	Put(ctx context.Context, key string, data []byte) (uri string, err error)
	Get(ctx context.Context, uri string) ([]byte, error)
	Delete(ctx context.Context, uri string) error
}

// Local stores snapshots under a directory on the control-plane host.
type Local struct {
	dir string
}

func NewLocal(dir string) (*Local, error) {
	if dir == "" {
		dir = "/tmp/ccs-snapshots"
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

func (l *Local) Put(_ context.Context, key string, data []byte) (string, error) {
	clean := filepath.Clean(key)
	if clean == "." || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("snapshot: invalid key %q", key)
	}
	full := filepath.Join(l.dir, clean)
	if !strings.HasPrefix(full, l.dir+string(os.PathSeparator)) {
		return "", fmt.Errorf("snapshot: key escapes root")
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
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

func (l *Local) Get(_ context.Context, uri string) ([]byte, error) {
	const prefix = "file://"
	if !strings.HasPrefix(uri, prefix) {
		return nil, fmt.Errorf("snapshot: unsupported uri %q", uri)
	}
	full, err := filepath.Abs(strings.TrimPrefix(uri, prefix))
	if err != nil {
		return nil, err
	}
	if full != l.dir && !strings.HasPrefix(full, l.dir+string(os.PathSeparator)) {
		return nil, fmt.Errorf("snapshot: uri escapes root")
	}
	return os.ReadFile(full)
}

func (l *Local) Delete(_ context.Context, uri string) error {
	const prefix = "file://"
	if !strings.HasPrefix(uri, prefix) {
		return fmt.Errorf("snapshot: unsupported uri %q", uri)
	}
	full, err := filepath.Abs(strings.TrimPrefix(uri, prefix))
	if err != nil {
		return err
	}
	if full != l.dir && !strings.HasPrefix(full, l.dir+string(os.PathSeparator)) {
		return fmt.Errorf("snapshot: uri escapes root")
	}
	if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
