// Package snapshot stores immutable workspace/checkpoint tarballs. P0 uses a
// local directory; the Store interface is the seam for S3/OSS later.
package snapshot

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type Store interface {
	Put(ctx context.Context, key string, data []byte) (uri string, err error)
	PutStream(ctx context.Context, key string, r io.Reader) (uri string, err error)
	Get(ctx context.Context, uri string) ([]byte, error)
	GetStream(ctx context.Context, uri string) (io.ReadCloser, error)
	Delete(ctx context.Context, uri string) error
}

// PrefixDeleter is implemented by snapshot stores that can remove all objects
// under a directory-style URI prefix (used by actor snapshot GC).
type PrefixDeleter interface {
	DeletePrefix(ctx context.Context, prefixURI string) error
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

func (l *Local) Put(ctx context.Context, key string, data []byte) (string, error) {
	return l.PutStream(ctx, key, bytes.NewReader(data))
}

func (l *Local) PutStream(_ context.Context, key string, r io.Reader) (string, error) {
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
	tmp, err := os.CreateTemp(filepath.Dir(full), ".snapshot-*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()
	if _, err := io.Copy(tmp, r); err != nil {
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return "", err
	}
	if err := os.Rename(tmpName, full); err != nil {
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

func (l *Local) GetStream(_ context.Context, uri string) (io.ReadCloser, error) {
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
	f, err := os.Open(full)
	if err != nil {
		return nil, err
	}
	return f, nil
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

// DeletePrefix removes every object under prefixURI (a file:// directory URI).
func (l *Local) DeletePrefix(_ context.Context, prefixURI string) error {
	const prefix = "file://"
	if !strings.HasPrefix(prefixURI, prefix) {
		return fmt.Errorf("snapshot: unsupported uri %q", prefixURI)
	}
	full, err := filepath.Abs(strings.TrimPrefix(prefixURI, prefix))
	if err != nil {
		return err
	}
	if full != l.dir && !strings.HasPrefix(full, l.dir+string(os.PathSeparator)) {
		return fmt.Errorf("snapshot: uri escapes root")
	}
	if err := os.RemoveAll(full); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
