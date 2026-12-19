package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3Config configures the RustFS/S3 snapshot store shared with the gateway.
type S3Config struct {
	Endpoint         string
	AccessKey        string
	SecretKey        string
	Region           string
	Bucket           string
	Prefix           string
	UseSSL           bool
	AutoCreateBucket bool
}

func (c S3Config) normalizedPrefix() string {
	return strings.Trim(strings.TrimSpace(c.Prefix), "/")
}

var (
	ErrCorruptSnapshot  = errors.New("snapshot artifact checksum mismatch")
	ErrSnapshotNotFound = errors.New("snapshot artifact not found")
)

// S3Store streams snapshot artifacts to/from RustFS/S3. Keys are relative to
// the configured prefix (e.g. "actor-snapshots/tenants/...").
type S3Store struct {
	client *minio.Client
	bucket string
	prefix string
}

func NewS3Store(ctx context.Context, cfg S3Config) (*S3Store, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		return nil, fmt.Errorf("s3: endpoint is required")
	}
	if strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://") {
		u, err := url.Parse(endpoint)
		if err != nil {
			return nil, err
		}
		cfg.UseSSL = u.Scheme == "https"
		endpoint = u.Host
	}
	bucket := strings.Trim(strings.TrimSpace(cfg.Bucket), "/")
	if bucket == "" {
		return nil, fmt.Errorf("s3: bucket is required")
	}
	client, err := minio.New(endpoint, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:       cfg.UseSSL,
		Region:       strings.TrimSpace(cfg.Region),
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return nil, err
	}
	if cfg.AutoCreateBucket {
		exists, err := client.BucketExists(ctx, bucket)
		if err != nil {
			return nil, err
		}
		if !exists {
			if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: cfg.Region}); err != nil {
				return nil, err
			}
		}
	}
	return &S3Store{client: client, bucket: bucket, prefix: cfg.normalizedPrefix()}, nil
}

func (s *S3Store) fullKey(k string) (string, error) {
	clean := path.Clean(strings.TrimPrefix(k, "/"))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || path.IsAbs(clean) {
		return "", fmt.Errorf("s3: invalid key %q", k)
	}
	if s.prefix != "" {
		return s.prefix + "/" + clean, nil
	}
	return clean, nil
}

func (s *S3Store) uri(key string) string {
	return "s3://" + s.bucket + "/" + key
}

// KeyFromURI validates a snapshot URI against this store and returns the full
// object key (including the configured prefix).
func (s *S3Store) KeyFromURI(uri string) (string, error) {
	const scheme = "s3://"
	if !strings.HasPrefix(uri, scheme) {
		return "", fmt.Errorf("s3: unsupported uri %q", uri)
	}
	rest := strings.TrimPrefix(uri, scheme)
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] != s.bucket {
		return "", fmt.Errorf("s3: uri bucket mismatch")
	}
	key := strings.TrimPrefix(parts[1], "/")
	if s.prefix != "" && !strings.HasPrefix(key, s.prefix+"/") {
		return "", fmt.Errorf("s3: uri escapes prefix")
	}
	clean := path.Clean(key)
	if clean != key || strings.Contains(key, "/../") {
		return "", fmt.Errorf("s3: invalid uri key")
	}
	return key, nil
}

func (s *S3Store) PutFile(ctx context.Context, key, filePath string) (uri string, size int64, err error) {
	full, err := s.fullKey(key)
	if err != nil {
		return "", 0, err
	}
	f, err := os.Open(filePath)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	_, err = s.client.PutObject(ctx, s.bucket, full, f, st.Size(), minio.PutObjectOptions{
		ContentType: "application/octet-stream",
	})
	if err != nil {
		return "", 0, err
	}
	return s.uri(full), st.Size(), nil
}

func (s *S3Store) PutBytes(ctx context.Context, key string, data []byte) (string, error) {
	full, err := s.fullKey(key)
	if err != nil {
		return "", err
	}
	_, err = s.client.PutObject(ctx, s.bucket, full, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{
		ContentType: "application/json",
	})
	if err != nil {
		return "", err
	}
	return s.uri(full), nil
}

func (s *S3Store) GetBytes(ctx context.Context, uri string) ([]byte, error) {
	key, err := s.KeyFromURI(uri)
	if err != nil {
		return nil, err
	}
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer obj.Close()
	data, err := io.ReadAll(obj)
	if err != nil {
		if isNoSuchKey(err) {
			return nil, fmt.Errorf("%w: %s", ErrSnapshotNotFound, uri)
		}
		return nil, err
	}
	return data, nil
}

// GetFile downloads an object to destPath, verifying the compressed size and
// SHA-256 checksum while streaming. A mismatch returns ErrCorruptSnapshot.
func (s *S3Store) GetFile(ctx context.Context, uri, destPath, expectSHA string, expectSize int64) (int64, error) {
	key, err := s.KeyFromURI(uri)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrCorruptSnapshot, err)
	}
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return 0, err
	}
	defer obj.Close()
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return 0, err
	}
	tmp := destPath + ".dl"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, err
	}
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(out, h), obj)
	closeErr := out.Close()
	if copyErr != nil {
		_ = os.Remove(tmp)
		if isNoSuchKey(copyErr) {
			return 0, fmt.Errorf("%w: %s", ErrSnapshotNotFound, uri)
		}
		return 0, fmt.Errorf("%w: download %s: %v", ErrCorruptSnapshot, uri, copyErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return 0, closeErr
	}
	got := hex.EncodeToString(h.Sum(nil))
	if expectSize > 0 && n != expectSize {
		_ = os.Remove(tmp)
		return 0, fmt.Errorf("%w: %s size got=%d want=%d", ErrCorruptSnapshot, uri, n, expectSize)
	}
	if expectSHA != "" && !strings.EqualFold(expectSHA, got) {
		_ = os.Remove(tmp)
		return 0, fmt.Errorf("%w: %s sha256 got=%s want=%s", ErrCorruptSnapshot, uri, got, expectSHA)
	}
	if err := os.Rename(tmp, destPath); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	return n, nil
}

func isNoSuchKey(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	if resp.Code == "NoSuchKey" || resp.Code == "NoSuchObject" || resp.StatusCode == 404 {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "NoSuchKey") || strings.Contains(msg, "Status: 404")
}

func sha256File(p string) (string, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}
