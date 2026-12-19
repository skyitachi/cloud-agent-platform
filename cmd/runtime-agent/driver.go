package main

import (
	"context"
	"errors"
	"time"
)

var (
	ErrHardwareProfileMismatch = errors.New("hardware_profile_mismatch")
	ErrUnsupported             = errors.New("unsupported")
)

// SandboxConfig mirrors gateway/contracts.SandboxConfig over the JSON wire.
type SandboxConfig struct {
	CPULimit       string `json:"cpu_limit,omitempty"`
	MemoryLimitMB  int    `json:"memory_limit_mb,omitempty"`
	IdleTTLSeconds *int   `json:"idle_ttl_seconds,omitempty"`
	AllowFallback  *bool  `json:"allow_fallback,omitempty"`
	PoolOverride   string `json:"pool_override,omitempty"`
}

// HolderPod identifies the claimed Holder Pod hosting a gVisor sandbox.
type HolderPod struct {
	Namespace string `json:"namespace"`
	PodName   string `json:"pod_name"`
	PodUID    string `json:"pod_uid"`
	PodIP     string `json:"pod_ip"`
	NodeName  string `json:"node_name"`
}

type BootFreshRequest struct {
	RuntimeSandboxID string            `json:"runtime_sandbox_id"`
	RuntimeClass     string            `json:"runtime_class"`
	Fidelity         string            `json:"fidelity"`
	TenantID         string            `json:"tenant_id"`
	ActorID          string            `json:"actor_id"`
	SessionID        string            `json:"session_id"`
	SandboxConfig    SandboxConfig     `json:"sandbox_config"`
	Holder           HolderPod         `json:"holder"`
	Env              map[string]string `json:"env,omitempty"`
}

type CheckpointRequest struct {
	RuntimeSandboxID           string    `json:"runtime_sandbox_id"`
	RuntimeClass               string    `json:"runtime_class"`
	Fidelity                   string    `json:"fidelity"`
	TenantID                   string    `json:"tenant_id"`
	ActorID                    string    `json:"actor_id"`
	SessionID                  string    `json:"session_id"`
	SnapshotID                 string    `json:"snapshot_id"`
	SandboxConfigHash          string    `json:"sandbox_config_hash"`
	WorkspaceID                string    `json:"workspace_id"`
	WorkspaceVersionAtCapture  int64     `json:"workspace_version_at_capture"`
	CheckpointVersionAtCapture int64     `json:"checkpoint_version_at_capture"`
	Holder                     HolderPod `json:"holder,omitempty"`
}

type RestoreRequest struct {
	RuntimeSandboxID           string            `json:"runtime_sandbox_id"`
	RuntimeClass               string            `json:"runtime_class"`
	Fidelity                   string            `json:"fidelity"`
	TenantID                   string            `json:"tenant_id"`
	ActorID                    string            `json:"actor_id"`
	SessionID                  string            `json:"session_id"`
	SnapshotID                 string            `json:"snapshot_id"`
	ManifestURI                string            `json:"manifest_uri"`
	WorkspaceID                string            `json:"workspace_id"`
	WorkspaceVersionAtCapture  int64             `json:"workspace_version_at_capture"`
	CheckpointVersionAtCapture int64             `json:"checkpoint_version_at_capture"`
	SandboxConfig              SandboxConfig     `json:"sandbox_config"`
	Holder                     HolderPod         `json:"holder"`
	Env                        map[string]string `json:"env,omitempty"`
}

type ApplyRootfsDiffRequest struct {
	RuntimeClass string `json:"runtime_class"`
	ContainerID  string `json:"container_id"`
	ManifestURI  string `json:"manifest_uri"`
	SnapshotID   string `json:"snapshot_id"`
	TenantID     string `json:"tenant_id"`
	ActorID      string `json:"actor_id"`
	PodUID       string `json:"pod_uid,omitempty"`
	PodName      string `json:"pod_name,omitempty"`
	Namespace    string `json:"namespace,omitempty"`
}

type DestroyRequest struct {
	RuntimeSandboxID string `json:"runtime_sandbox_id"`
	RuntimeClass     string `json:"runtime_class,omitempty"`
}

// SandboxResult is returned by boot/checkpoint/restore.
type SandboxResult struct {
	RuntimeSandboxID string     `json:"runtime_sandbox_id"`
	RuntimeClass     string     `json:"runtime_class"`
	RuntimeVersion   string     `json:"runtime_version"`
	Arch             string     `json:"arch"`
	ImageDigest      string     `json:"image_digest"`
	BuildTag         string     `json:"build_tag"`
	RootfsMode       string     `json:"rootfs_mode,omitempty"`
	CacheHit         bool       `json:"cache_hit"`
	DurationMs       int64      `json:"duration_ms"`
	ManifestURI      string     `json:"manifest_uri,omitempty"`
	SizeBytes        int64      `json:"size_bytes,omitempty"`
	Artifacts        []Artifact `json:"artifacts,omitempty"`
}

// NodeRuntimeInfo advertises the pinned runtime envelope for compatibility.
type NodeRuntimeInfo struct {
	NodeName        string            `json:"node_name"`
	Arch            string            `json:"arch"`
	RuntimeVersions map[string]string `json:"runtime_versions"`
	RootfsMode      string            `json:"rootfs_mode"`
	ImageDigest     string            `json:"image_digest"`
	BuildTag        string            `json:"build_tag"`
	SupportsMemory  map[string]bool   `json:"supports_memory"`
}

// Artifact describes one immutable compressed snapshot object.
type Artifact struct {
	Name              string `json:"name"`
	URI               string `json:"uri"`
	SizeBytes         int64  `json:"size_bytes"`
	UncompressedBytes int64  `json:"uncompressed_bytes,omitempty"`
	SHA256            string `json:"sha256"`
}

// SnapshotManifest is the manifest.json schema from design §4.4.2.
type SnapshotManifest struct {
	SchemaVersion              int            `json:"schema_version"`
	SnapshotID                 string         `json:"snapshot_id"`
	Kind                       string         `json:"kind"`
	TenantID                   string         `json:"tenant_id"`
	ActorID                    string         `json:"actor_id"`
	SessionID                  string         `json:"session_id"`
	ParentSnapshotID           string         `json:"parent_snapshot_id,omitempty"`
	Fidelity                   string         `json:"fidelity"`
	RuntimeClass               string         `json:"runtime_class"`
	RuntimeVersion             string         `json:"runtime_version"`
	Arch                       string         `json:"arch"`
	ImageDigest                string         `json:"image_digest"`
	BuildTag                   string         `json:"build_tag"`
	SandboxConfigHash          string         `json:"sandbox_config_hash"`
	HardwareProfile            map[string]any `json:"hardware_profile,omitempty"`
	WorkspaceID                string         `json:"workspace_id,omitempty"`
	WorkspaceVersionAtCapture  int64          `json:"workspace_version_at_capture"`
	CheckpointVersionAtCapture int64          `json:"checkpoint_version_at_capture"`
	Compression                string         `json:"compression"`
	TotalBytes                 int64          `json:"total_bytes"`
	Artifacts                  []Artifact     `json:"artifacts"`
	CreatedAt                  time.Time      `json:"created_at"`
}

// DriverInfo is the per-driver probe result merged into /v1/runtime/info.
type DriverInfo struct {
	RuntimeClass   string
	RuntimeVersion string
	RootfsMode     string
	ImageDigest    string
	BuildTag       string
	SupportsMemory bool
}

// Driver is the runtime driver boundary (gVisor M2+, Kata M3+).
type Driver interface {
	Class() string
	ProbeInfo(ctx context.Context) (DriverInfo, error)
	BootFresh(ctx context.Context, req BootFreshRequest) (SandboxResult, error)
	Checkpoint(ctx context.Context, req CheckpointRequest) (SandboxResult, error)
	Restore(ctx context.Context, req RestoreRequest) (SandboxResult, error)
	Destroy(ctx context.Context, runtimeSandboxID string) error
	ApplyRootfsDiff(ctx context.Context, req ApplyRootfsDiffRequest) error
}
