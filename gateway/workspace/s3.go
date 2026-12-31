package workspace

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3Config configures an S3/MinIO-compatible workspace store.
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

// S3 stores workspace manifests and CAS blobs in an S3-compatible bucket.
type S3 struct {
	client *minio.Client
	bucket string
	prefix string
}

func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		return nil, errors.New("workspace s3: endpoint is required")
	}
	if strings.HasPrefix(endpoint, "http://") || strings.HasPrefix(endpoint, "https://") {
		u, err := url.Parse(endpoint)
		if err != nil {
			return nil, fmt.Errorf("workspace s3: endpoint: %w", err)
		}
		cfg.UseSSL = u.Scheme == "https"
		endpoint = u.Host
	}
	bucket := strings.Trim(strings.TrimSpace(cfg.Bucket), "/")
	if bucket == "" {
		return nil, errors.New("workspace s3: bucket is required")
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
			return nil, fmt.Errorf("workspace s3: bucket exists: %w", err)
		}
		if !exists {
			if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: cfg.Region}); err != nil {
				return nil, fmt.Errorf("workspace s3: make bucket: %w", err)
			}
		}
	}
	return &S3{client: client, bucket: bucket, prefix: strings.Trim(cfg.Prefix, "/")}, nil
}

func (s *S3) key(parts ...string) string {
	all := make([]string, 0, len(parts)+1)
	if s.prefix != "" {
		all = append(all, s.prefix)
	}
	all = append(all, parts...)
	return path.Join(all...)
}

func validSegment(v string) bool {
	return v != "" && v != "." && v != ".." && !strings.ContainsAny(v, `/\`)
}

func (s *S3) blobKey(tenantID, sha string) (string, error) {
	if !shaRe.MatchString(sha) {
		return "", fmt.Errorf("workspace: invalid sha %q", sha)
	}
	if !validSegment(tenantID) {
		return "", fmt.Errorf("workspace: invalid tenant %q", tenantID)
	}
	return s.key("tenants", tenantID, "blobs", sha[:2], sha), nil
}

func (s *S3) manifestKey(tenantID, workspaceID string, version int64) (string, error) {
	if !validSegment(tenantID) {
		return "", fmt.Errorf("workspace: invalid tenant %q", tenantID)
	}
	if !validSegment(workspaceID) {
		return "", fmt.Errorf("workspace: invalid workspace %q", workspaceID)
	}
	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", err
	}
	name := fmt.Sprintf("v%d-%s.json", version, hex.EncodeToString(suffix[:]))
	return s.key("tenants", tenantID, "workspaces", workspaceID, "manifests", name), nil
}

func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	switch resp.Code {
	case "NoSuchKey", "NoSuchObject", "NotFound", "NoSuchBucket":
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "does not exist")
}

func (s *S3) PutBlob(ctx context.Context, tenantID, sha string, r io.Reader) error {
	key, err := s.blobKey(tenantID, sha)
	if err != nil {
		return err
	}
	h := sha256.New()
	tr := io.TeeReader(r, h)
	if _, err := s.client.PutObject(ctx, s.bucket, key, tr, -1, minio.PutObjectOptions{
		ContentType:           "application/octet-stream",
		PartSize:              16 << 20,
		ConcurrentStreamParts: false,
		NumThreads:            1,
	}); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sha {
		_ = s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
		return fmt.Errorf("workspace: blob sha mismatch: got %s want %s", got, sha)
	}
	return nil
}

func (s *S3) OpenBlob(ctx context.Context, tenantID, sha string) (io.ReadCloser, int64, error) {
	key, err := s.blobKey(tenantID, sha)
	if err != nil {
		return nil, 0, err
	}
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		if isNotFound(err) {
			return nil, 0, ErrNotFound
		}
		return nil, 0, err
	}
	stat, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		if isNotFound(err) {
			return nil, 0, ErrNotFound
		}
		return nil, 0, err
	}
	return obj, stat.Size, nil
}

func (s *S3) HasBlob(ctx context.Context, tenantID, sha string) (bool, error) {
	key, err := s.blobKey(tenantID, sha)
	if err != nil {
		return false, err
	}
	if _, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{}); err != nil {
		if isNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// PresignGetBlob issues a short-lived SigV4 GET URL for direct sandbox download.
func (s *S3) PresignGetBlob(ctx context.Context, tenantID, sha string, ttl time.Duration) (string, error) {
	key, err := s.blobKey(tenantID, sha)
	if err != nil {
		return "", err
	}
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	u, err := s.client.PresignedGetObject(ctx, s.bucket, key, ttl, nil)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

// PresignPutBlob issues a short-lived SigV4 PUT URL for direct sandbox upload.
func (s *S3) PresignPutBlob(ctx context.Context, tenantID, sha string, ttl time.Duration) (string, error) {
	key, err := s.blobKey(tenantID, sha)
	if err != nil {
		return "", err
	}
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	u, err := s.client.PresignedPutObject(ctx, s.bucket, key, ttl)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

func (s *S3) PutManifest(ctx context.Context, tenantID, workspaceID string, version int64, m Manifest) (string, error) {
	key, err := s.manifestKey(tenantID, workspaceID, version)
	if err != nil {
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
	if _, err := s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{
		ContentType: "application/json",
	}); err != nil {
		return "", err
	}
	return "s3://" + s.bucket + "/" + key, nil
}

func (s *S3) manifestURI(uri string) (key string, err error) {
	const prefix = "s3://"
	if !strings.HasPrefix(uri, prefix) {
		return "", fmt.Errorf("workspace: unsupported manifest uri %q", uri)
	}
	rest := strings.TrimPrefix(uri, prefix)
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] != s.bucket {
		return "", fmt.Errorf("workspace: manifest uri bucket mismatch")
	}
	key = strings.TrimPrefix(parts[1], "/")
	base := s.key()
	if base != "" && !strings.HasPrefix(key, base+"/") {
		return "", fmt.Errorf("workspace: manifest uri escapes prefix")
	}
	clean := path.Clean(key)
	if clean != key || strings.HasPrefix(clean, "../") || strings.Contains(key, "/../") {
		return "", fmt.Errorf("workspace: invalid manifest key")
	}
	return key, nil
}

func (s *S3) GetManifest(ctx context.Context, uri string) (Manifest, error) {
	var m Manifest
	key, err := s.manifestURI(uri)
	if err != nil {
		return m, err
	}
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		if isNotFound(err) {
			return m, ErrNotFound
		}
		return m, err
	}
	defer obj.Close()
	data, err := io.ReadAll(obj)
	if err != nil {
		if isNotFound(err) {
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

func (s *S3) DeleteManifest(ctx context.Context, uri string) error {
	key, err := s.manifestURI(uri)
	if err != nil {
		return err
	}
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
}

func (s *S3) listKeys(ctx context.Context, prefix string) ([]minio.ObjectInfo, error) {
	var out []minio.ObjectInfo
	for obj := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{
		Prefix:    prefix,
		Recursive: true,
	}) {
		if obj.Err != nil {
			return nil, obj.Err
		}
		out = append(out, obj)
	}
	return out, nil
}

func (s *S3) collectReferenced(ctx context.Context, tenantID string) (map[string]bool, error) {
	referenced := map[string]bool{}
	prefix := s.key("tenants", tenantID, "workspaces") + "/"
	objs, err := s.listKeys(ctx, prefix)
	if err != nil {
		return referenced, err
	}
	for _, obj := range objs {
		if !strings.HasSuffix(obj.Key, ".json") {
			continue
		}
		uri := "s3://" + s.bucket + "/" + obj.Key
		m, err := s.GetManifest(ctx, uri)
		if err != nil {
			continue
		}
		for _, e := range m.Entries {
			if e.SHA256 != "" {
				referenced[e.SHA256] = true
			}
		}
	}
	return referenced, nil
}

func (s *S3) RemoveUnreferencedBlobs(ctx context.Context, tenantID string, shas []string) (int, error) {
	if len(shas) == 0 {
		return 0, nil
	}
	referenced, err := s.collectReferenced(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	seen := map[string]bool{}
	deleted := 0
	for _, sha := range shas {
		if sha == "" || seen[sha] || referenced[sha] {
			continue
		}
		seen[sha] = true
		key, err := s.blobKey(tenantID, sha)
		if err != nil {
			continue
		}
		if err := s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{}); err == nil {
			deleted++
		}
	}
	return deleted, nil
}

func (s *S3) Sweep(ctx context.Context, minAge time.Duration) (int, error) {
	prefix := s.key("tenants") + "/"
	objs, err := s.listKeys(ctx, prefix)
	if err != nil {
		return 0, err
	}
	// Build referenced sets per tenant by reading manifests.
	refs := map[string]map[string]bool{}
	blobObjs := []minio.ObjectInfo{}
	for _, obj := range objs {
		key := obj.Key
		if strings.Contains(key, "/workspaces/") && strings.HasSuffix(key, ".json") && strings.Contains(key, "/manifests/") {
			parts := strings.Split(key, "/")
			// Find "tenants/<tenant>/..." relative to prefix.
			rel := strings.TrimPrefix(key, s.key("tenants")+"/")
			tenant := strings.SplitN(rel, "/", 2)[0]
			if refs[tenant] == nil {
				refs[tenant] = map[string]bool{}
			}
			m, err := s.GetManifest(ctx, "s3://"+s.bucket+"/"+key)
			if err == nil {
				for _, e := range m.Entries {
					if e.SHA256 != "" {
						refs[tenant][e.SHA256] = true
					}
				}
			}
			_ = parts
		} else if strings.Contains(key, "/blobs/") {
			blobObjs = append(blobObjs, obj)
		}
	}
	cutoff := time.Now().Add(-minAge)
	deleted := 0
	for _, obj := range blobObjs {
		rel := strings.TrimPrefix(obj.Key, s.key("tenants")+"/")
		parts := strings.SplitN(rel, "/", 2)
		if len(parts) != 2 {
			continue
		}
		tenant := parts[0]
		sha := path.Base(obj.Key)
		if refs[tenant][sha] {
			continue
		}
		if obj.LastModified.After(cutoff) {
			continue
		}
		if err := s.client.RemoveObject(ctx, s.bucket, obj.Key, minio.RemoveObjectOptions{}); err == nil {
			deleted++
		}
	}
	return deleted, nil
}
