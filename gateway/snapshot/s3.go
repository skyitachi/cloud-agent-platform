package snapshot

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3Config configures an S3/MinIO-compatible checkpoint store.
type S3Config struct {
	Endpoint         string
	AccessKey        string
	SecretKey        string
	SessionToken     string
	Region           string
	Bucket           string
	Prefix           string
	UseSSL           bool
	AutoCreateBucket bool
}

type S3 struct {
	client *minio.Client
	bucket string
	prefix string
}

func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		return nil, fmt.Errorf("snapshot s3: endpoint is required")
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
		return nil, fmt.Errorf("snapshot s3: bucket is required")
	}
	client, err := minio.New(endpoint, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, cfg.SessionToken),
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
	return &S3{client: client, bucket: bucket, prefix: strings.Trim(cfg.Prefix, "/")}, nil
}

func (s *S3) key(k string) (string, error) {
	clean := path.Clean(strings.TrimPrefix(k, "/"))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || path.IsAbs(clean) {
		return "", fmt.Errorf("snapshot s3: invalid key %q", k)
	}
	if s.prefix != "" {
		return s.prefix + "/" + clean, nil
	}
	return clean, nil
}

func (s *S3) uri(key string) string { return "s3://" + s.bucket + "/" + key }

func (s *S3) keyFromURI(uri string) (string, error) {
	const prefix = "s3://"
	if !strings.HasPrefix(uri, prefix) {
		return "", fmt.Errorf("snapshot s3: unsupported uri %q", uri)
	}
	rest := strings.TrimPrefix(uri, prefix)
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] != s.bucket {
		return "", fmt.Errorf("snapshot s3: uri bucket mismatch")
	}
	key := strings.TrimPrefix(parts[1], "/")
	if s.prefix != "" && !strings.HasPrefix(key, s.prefix+"/") {
		return "", fmt.Errorf("snapshot s3: uri escapes prefix")
	}
	clean := path.Clean(key)
	if clean != key || strings.Contains(key, "/../") {
		return "", fmt.Errorf("snapshot s3: invalid uri key")
	}
	return key, nil
}

func (s *S3) Put(ctx context.Context, keyStr string, data []byte) (string, error) {
	return s.PutStream(ctx, keyStr, bytes.NewReader(data))
}

func (s *S3) PutStream(ctx context.Context, keyStr string, r io.Reader) (string, error) {
	key, err := s.key(keyStr)
	if err != nil {
		return "", err
	}
	if _, err := s.client.PutObject(ctx, s.bucket, key, r, -1, minio.PutObjectOptions{
		ContentType:           "application/gzip",
		PartSize:              16 << 20,
		ConcurrentStreamParts: false,
		NumThreads:            1,
	}); err != nil {
		return "", err
	}
	return s.uri(key), nil
}

func (s *S3) Get(ctx context.Context, uri string) ([]byte, error) {
	rc, err := s.GetStream(ctx, uri)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

func (s *S3) GetStream(ctx context.Context, uri string) (io.ReadCloser, error) {
	key, err := s.keyFromURI(uri)
	if err != nil {
		return nil, err
	}
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	if _, err := obj.Stat(); err != nil {
		_ = obj.Close()
		if resp := minio.ToErrorResponse(err); resp.Code == "NoSuchKey" || resp.Code == "NoSuchObject" {
			return nil, fmt.Errorf("snapshot s3: %w", os.ErrNotExist)
		}
		return nil, err
	}
	return obj, nil
}

// deleteKeyFromURI accepts both legacy snapshot-prefix URIs (ccs/snapshots/...)
// and sibling actor/golden snapshot URIs (ccs/actor-snapshots/...,
// ccs/golden-snapshots/...) sharing the same S3 bucket/root.
func (s *S3) deleteKeyFromURI(uri string) (string, error) {
	if key, err := s.keyFromURI(uri); err == nil {
		return key, nil
	}
	const scheme = "s3://"
	if !strings.HasPrefix(uri, scheme) {
		return "", fmt.Errorf("snapshot s3: unsupported uri %q", uri)
	}
	rest := strings.TrimPrefix(uri, scheme)
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] != s.bucket {
		return "", fmt.Errorf("snapshot s3: uri bucket mismatch")
	}
	key := strings.TrimPrefix(parts[1], "/")
	clean := path.Clean(key)
	if key == "" || clean != key || strings.Contains(key, "/../") || strings.HasPrefix(key, "../") || strings.HasPrefix(key, "/") {
		return "", fmt.Errorf("snapshot s3: invalid uri key")
	}
	root := strings.TrimSuffix(s.prefix, "/snapshots")
	root = strings.TrimSuffix(root, "/")
	for _, sub := range []string{"actor-snapshots/", "golden-snapshots/"} {
		allowed := sub
		if root != "" {
			allowed = root + "/" + sub
		}
		if strings.HasPrefix(key, allowed) {
			return key, nil
		}
	}
	return "", fmt.Errorf("snapshot s3: uri escapes prefix")
}

func (s *S3) Delete(ctx context.Context, uri string) error {
	key, err := s.deleteKeyFromURI(uri)
	if err != nil {
		return err
	}
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
}

// DeletePrefix removes all S3 objects under the directory-style URI prefix.
func (s *S3) DeletePrefix(ctx context.Context, prefixURI string) error {
	base := strings.TrimRight(prefixURI, "/")
	key, err := s.deleteKeyFromURI(base)
	if err != nil {
		return err
	}
	prefix := key + "/"
	for obj := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			return obj.Err
		}
		if err := s.client.RemoveObject(ctx, s.bucket, obj.Key, minio.RemoveObjectOptions{}); err != nil {
			return err
		}
	}
	return nil
}
