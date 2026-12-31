// Package workspace implements the persistent workspace CAS store:
// content-addressed blobs plus immutable per-version manifests.
package workspace

import (
	"context"
	"errors"
	"io"
	"time"
)

var ErrNotFound = errors.New("workspace: not found")

// Entry is one filesystem object in a workspace manifest.
type Entry struct {
	Path   string `json:"path"`
	Type   string `json:"type"` // file | dir | symlink
	Size   int64  `json:"size,omitempty"`
	Mode   uint32 `json:"mode,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
	Target string `json:"target,omitempty"`
}

// Manifest is the full directory tree for one workspace version.
type Manifest struct {
	Version     int64     `json:"version"`
	WorkspaceID string    `json:"workspace_id"`
	Entries     []Entry   `json:"entries"`
	UpdatedAt   time.Time `json:"updated_at,omitempty"`
}

// Store is the object store abstraction. P0 uses a local directory; S3 can
// implement the same interface later.
type Store interface {
	// PutBlob streams content into the store and verifies its sha256.
	PutBlob(ctx context.Context, tenantID, sha string, r io.Reader) error
	// OpenBlob opens a blob and returns its size.
	OpenBlob(ctx context.Context, tenantID, sha string) (io.ReadCloser, int64, error)
	// HasBlob reports whether the blob is already stored.
	HasBlob(ctx context.Context, tenantID, sha string) (bool, error)
	// PutManifest stores an immutable manifest version and returns its URI.
	PutManifest(ctx context.Context, tenantID, workspaceID string, version int64, m Manifest) (string, error)
	// GetManifest loads a manifest by the URI returned from PutManifest.
	GetManifest(ctx context.Context, uri string) (Manifest, error)
	// DeleteManifest removes a manifest object (used by version GC/erasure).
	DeleteManifest(ctx context.Context, uri string) error
	// RemoveUnreferencedBlobs deletes the given blobs from the tenant pool
	// only if no remaining manifest in that tenant references them.
	RemoveUnreferencedBlobs(ctx context.Context, tenantID string, shas []string) (int, error)
}

// Backend is a Store that also supports background GC sweeps.
type Backend interface {
	Store
	Sweep(ctx context.Context, minAge time.Duration) (int, error)
}

// BlobPresigner is an optional interface implemented by object-storage backends
// (such as S3/RustFS) to offload blob transfers directly between sandboxes and
// object storage using short-lived presigned URLs.
type BlobPresigner interface {
	PresignGetBlob(ctx context.Context, tenantID, sha string, ttl time.Duration) (string, error)
	PresignPutBlob(ctx context.Context, tenantID, sha string, ttl time.Duration) (string, error)
}

// Hydrate/Dehydrate request/response shapes exchanged with the sandbox
// runtime. The runtime calls the gateway's internal workspace endpoints using
// BaseURL + Token.
type SyncRequest struct {
	Workspace   string `json:"workspace"`
	BaseURL     string `json:"base_url"`
	Token       string `json:"token"`
	WorkspaceID string `json:"workspace_id"`
	Incremental bool   `json:"incremental,omitempty"`
}

type HydrateResponse struct {
	OK         bool   `json:"ok"`
	Entries    int    `json:"entries"`
	Bytes      int64  `json:"bytes"`
	Downloaded int    `json:"downloaded,omitempty"`
	Skipped    int    `json:"skipped,omitempty"`
	Removed    int    `json:"removed,omitempty"`
	Error      string `json:"error,omitempty"`
}

type DehydrateResponse struct {
	OK        bool    `json:"ok"`
	Entries   []Entry `json:"entries"`
	SizeBytes int64   `json:"size_bytes"`
	FileCount int     `json:"file_count"`
	Uploaded  int     `json:"uploaded"`
	Error     string  `json:"error,omitempty"`
}
