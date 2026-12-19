package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"gateway/contracts"
)

// Pinned M2-0 rootfs mode and runtime_version for gVisor. See
// docs/agent-substrate-m2-preflight-notes.md.
const (
	RootfsModeOverlay2NoneHostOverlayfsTmpfsTmp = "overlay2-none-host-overlayfs-tmpfs-tmp"
	GVisorPinnedRuntimeVersion                  = "runsc-release-20261214.0+spec=1.2.1+platform=systrap+rootfs_mode=" + RootfsModeOverlay2NoneHostOverlayfsTmpfsTmp
	// KataPinnedRuntimeVersion is the M3-0 pinned Kata/QEMU runtime_version.
	KataPinnedRuntimeVersion = "kata=3.14.0+qemu=9.1.2+machine=q35+kernel=2023def758f3+initrd=7c6379b9eef0+cpu=host+mig=exec-zstd+pci=v1"
)

var (
	ErrVersionMismatch         = errors.New("runtime: version mismatch")
	ErrHardwareProfileMismatch = errors.New("runtime: hardware profile mismatch")
	ErrCorruptSnapshot         = errors.New("runtime: corrupt snapshot")
	ErrTimeout                 = errors.New("runtime: node agent timeout")
	ErrAgentUnavailable        = errors.New("runtime: node agent unavailable")
)

// NodeRuntimeInfo is returned by ccs-runtime-agent /v1/runtime/info.
type NodeRuntimeInfo struct {
	NodeName        string            `json:"node_name"`
	Arch            string            `json:"arch"`
	RuntimeVersions map[string]string `json:"runtime_versions"`
	RootfsMode      string            `json:"rootfs_mode"`
	ImageDigest     string            `json:"image_digest"`
	BuildTag        string            `json:"build_tag"`
	SupportsMemory  map[string]bool   `json:"supports_memory"`
}

func (n NodeRuntimeInfo) Version(runtimeClass string) string {
	if n.RuntimeVersions == nil {
		return ""
	}
	return strings.TrimSpace(n.RuntimeVersions[runtimeClass])
}

// HolderPod identifies the claimed Holder Pod that hosts a memory sandbox.
type HolderPod struct {
	Namespace string `json:"namespace"`
	PodName   string `json:"pod_name"`
	PodUID    string `json:"pod_uid"`
	PodIP     string `json:"pod_ip"`
	NodeName  string `json:"node_name"`
}

type BootFreshRequest struct {
	RuntimeSandboxID string                  `json:"runtime_sandbox_id"`
	RuntimeClass     string                  `json:"runtime_class"`
	Fidelity         string                  `json:"fidelity"`
	TenantID         string                  `json:"tenant_id"`
	ActorID          string                  `json:"actor_id"`
	SessionID        string                  `json:"session_id"`
	SandboxConfig    contracts.SandboxConfig `json:"sandbox_config"`
	Holder           HolderPod               `json:"holder"`
	Env              map[string]string       `json:"env,omitempty"`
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
	RuntimeSandboxID           string                  `json:"runtime_sandbox_id"`
	RuntimeClass               string                  `json:"runtime_class"`
	Fidelity                   string                  `json:"fidelity"`
	TenantID                   string                  `json:"tenant_id"`
	ActorID                    string                  `json:"actor_id"`
	SessionID                  string                  `json:"session_id"`
	SnapshotID                 string                  `json:"snapshot_id"`
	ManifestURI                string                  `json:"manifest_uri"`
	WorkspaceID                string                  `json:"workspace_id"`
	WorkspaceVersionAtCapture  int64                   `json:"workspace_version_at_capture"`
	CheckpointVersionAtCapture int64                   `json:"checkpoint_version_at_capture"`
	SandboxConfig              contracts.SandboxConfig `json:"sandbox_config"`
	Holder                     HolderPod               `json:"holder"`
	Env                        map[string]string       `json:"env,omitempty"`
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

type Artifact struct {
	Name              string `json:"name"`
	URI               string `json:"uri"`
	SizeBytes         int64  `json:"size_bytes"`
	UncompressedBytes int64  `json:"uncompressed_bytes,omitempty"`
	SHA256            string `json:"sha256"`
}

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

// SandboxConfigHash returns the canonical compatibility hash of an actor's
// SandboxConfig.
func SandboxConfigHash(cfg contracts.SandboxConfig) string {
	raw, _ := json.Marshal(cfg)
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// SnapshotCompatInput is the subset of store.ActorSnapshot / GoldenSnapshot
// validated before a memory restore.
type SnapshotCompatInput struct {
	Status                     string
	Fidelity                   string
	RuntimeClass               string
	RuntimeVersion             string
	Arch                       string
	ImageDigest                string
	BuildTag                   string
	SandboxConfigHash          string
	CheckpointVersionAtCapture int64
}

func normalizeArch(a string) string {
	a = strings.TrimSpace(a)
	if a == "" {
		return "amd64"
	}
	return a
}

func snapshotRootfsMode(ver string) string {
	const key = "rootfs_mode="
	i := strings.Index(ver, key)
	if i < 0 {
		return ""
	}
	rest := ver[i+len(key):]
	if j := strings.IndexByte(rest, '+'); j >= 0 {
		rest = rest[:j]
	}
	return rest
}

// CheckMemorySnapshotCompat validates the compatibility envelope (design §5.3).
// It returns (true, "") when a memory restore may be attempted; otherwise a
// stable fallback reason. expectedImageDigest/expectedBuildTag may be empty to
// inherit node runtime info; poolSpec.ImageDigest takes precedence when set.
func CheckMemorySnapshotCompat(
	s SnapshotCompatInput,
	node NodeRuntimeInfo,
	expectedRuntimeClass string,
	expectedCheckpointVersion int64,
	poolImageDigest string,
	expectedConfigHash string,
) (bool, string) {
	if s.Status != "ready" {
		return false, "snapshot_not_ready"
	}
	rcCheck := strings.TrimSpace(expectedRuntimeClass)
	if node.SupportsMemory != nil && !node.SupportsMemory[rcCheck] {
		return false, "memory_unsupported"
	}
	if s.CheckpointVersionAtCapture != expectedCheckpointVersion {
		return false, "snapshot_stale"
	}
	if s.Fidelity != "" && strings.TrimSpace(s.Fidelity) != contracts.FidelityMemory {
		return false, "fidelity_mismatch"
	}
	if normalizeArch(s.Arch) != normalizeArch(node.Arch) {
		return false, "arch_mismatch"
	}
	rc := strings.TrimSpace(expectedRuntimeClass)
	if strings.TrimSpace(s.RuntimeClass) != rc {
		return false, "runtime_class_changed"
	}
	if rc == contracts.RuntimeClassGVisor {
		if node.RootfsMode != RootfsModeOverlay2NoneHostOverlayfsTmpfsTmp {
			return false, "rootfs_mode_mismatch"
		}
		if mode := snapshotRootfsMode(s.RuntimeVersion); mode != "" && mode != RootfsModeOverlay2NoneHostOverlayfsTmpfsTmp {
			return false, "rootfs_mode_mismatch"
		}
	}
	nodeVer := node.Version(rc)
	if nodeVer == "" || strings.TrimSpace(s.RuntimeVersion) != nodeVer {
		return false, "runtime_version_mismatch"
	}
	expectedDigest := strings.TrimSpace(poolImageDigest)
	if expectedDigest == "" {
		expectedDigest = strings.TrimSpace(node.ImageDigest)
	}
	if expectedDigest != "" && strings.TrimSpace(s.ImageDigest) != expectedDigest {
		return false, "image_changed"
	}
	expectedTag := strings.TrimSpace(node.BuildTag)
	if expectedTag != "" && strings.TrimSpace(s.BuildTag) != expectedTag {
		return false, "build_tag_mismatch"
	}
	if expectedConfigHash != "" && strings.TrimSpace(s.SandboxConfigHash) != expectedConfigHash {
		return false, "sandbox_config_changed"
	}
	return true, ""
}

// NodeAgentClient is the gateway-side RPC boundary to ccs-runtime-agent.
type NodeAgentClient interface {
	RuntimeInfo(ctx context.Context, nodeName string) (NodeRuntimeInfo, error)
	BootFresh(ctx context.Context, nodeName string, req BootFreshRequest) (SandboxResult, error)
	Checkpoint(ctx context.Context, nodeName string, req CheckpointRequest) (SandboxResult, error)
	Restore(ctx context.Context, nodeName string, req RestoreRequest) (SandboxResult, error)
	Destroy(ctx context.Context, nodeName string, runtimeSandboxID string) error
	EvictCache(ctx context.Context, nodeName string, snapshotID string) error
}

// RootfsDiffApplier is an optional NodeAgentClient capability used by the
// memory -> rootfs fallback (design §5.2.1 marks ApplyRootfsDiff optional).
type RootfsDiffApplier interface {
	ApplyRootfsDiff(ctx context.Context, nodeName string, req ApplyRootfsDiffRequest) error
}

// DestroyRequest is the runtime-agent destroy payload. RuntimeClass is
// optional; runtime-agent resolves it from persisted state when omitted.
type DestroyRequest struct {
	RuntimeSandboxID string `json:"runtime_sandbox_id"`
	RuntimeClass     string `json:"runtime_class,omitempty"`
}

// ClassDestroyer is an optional NodeAgentClient capability that passes the
// owning runtime class on Destroy so multi-driver agents can route directly.
type ClassDestroyer interface {
	DestroyWithClass(ctx context.Context, nodeName, runtimeSandboxID, runtimeClass string) error
}

// PodInfo is the subset of Pod metadata the actor manager needs for Holder and
// native sandboxes.
type PodInfo struct {
	Namespace   string
	Name        string
	UID         string
	IP          string
	NodeName    string
	Phase       string
	ContainerID string
}

// PodResolver looks up a Pod through the Kubernetes API (gateway already has
// pods get/list RBAC).
type PodResolver interface {
	GetPod(ctx context.Context, namespace, name string) (PodInfo, error)
}

// KubePodResolver implements PodResolver with client-go.
type KubePodResolver struct {
	Client kubernetes.Interface
}

func NewKubePodResolver(client kubernetes.Interface) *KubePodResolver {
	return &KubePodResolver{Client: client}
}

func (r *KubePodResolver) GetPod(ctx context.Context, namespace, name string) (PodInfo, error) {
	if r == nil || r.Client == nil {
		return PodInfo{}, fmt.Errorf("kubernetes client not configured")
	}
	pod, err := r.Client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return PodInfo{}, err
	}
	info := PodInfo{
		Namespace: pod.Namespace,
		Name:      pod.Name,
		UID:       string(pod.UID),
		IP:        pod.Status.PodIP,
		NodeName:  pod.Spec.NodeName,
		Phase:     string(pod.Status.Phase),
	}
	for _, cs := range pod.Status.ContainerStatuses {
		cid := cs.ContainerID
		if cid == "" {
			continue
		}
		if cs.Name == "claude-runtime" || info.ContainerID == "" {
			info.ContainerID = cid
		}
		if cs.Name == "claude-runtime" {
			break
		}
	}
	return info, nil
}

// HTTPNodeAgentOptions configures HTTPNodeAgentClient.
type HTTPNodeAgentOptions struct {
	BaseURL    string
	Port       int
	Token      string
	Kube       kubernetes.Interface
	HTTPClient *http.Client
}

type HTTPNodeAgentClient struct {
	opts HTTPNodeAgentOptions
	hc   *http.Client

	mu    sync.Mutex
	cache map[string]string
}

func NewHTTPNodeAgentClient(opts HTTPNodeAgentOptions) *HTTPNodeAgentClient {
	if opts.Port <= 0 {
		opts.Port = 9443
	}
	opts.BaseURL = strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/")
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Transport: &http.Transport{
			Proxy:               nil,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     30 * time.Second,
		}}
	}
	return &HTTPNodeAgentClient{opts: opts, hc: hc, cache: map[string]string{}}
}

func (c *HTTPNodeAgentClient) baseURL(ctx context.Context, nodeName string) (string, error) {
	if c.opts.BaseURL != "" {
		return c.opts.BaseURL, nil
	}
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" {
		return "", fmt.Errorf("%w: nodeName is required", ErrAgentUnavailable)
	}
	c.mu.Lock()
	if u, ok := c.cache[nodeName]; ok {
		c.mu.Unlock()
		return u, nil
	}
	c.mu.Unlock()
	if c.opts.Kube == nil {
		return "", fmt.Errorf("%w: no node resolver configured for %s", ErrAgentUnavailable, nodeName)
	}
	node, err := c.opts.Kube.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("%w: node %s: %v", ErrAgentUnavailable, nodeName, err)
	}
	ip := ""
	for _, a := range node.Status.Addresses {
		if a.Type == "InternalIP" && strings.TrimSpace(a.Address) != "" {
			ip = strings.TrimSpace(a.Address)
			break
		}
	}
	if ip == "" {
		return "", fmt.Errorf("%w: node %s has no InternalIP", ErrAgentUnavailable, nodeName)
	}
	u := fmt.Sprintf("http://%s:%d", ip, c.opts.Port)
	c.mu.Lock()
	c.cache[nodeName] = u
	c.mu.Unlock()
	return u, nil
}

func (c *HTTPNodeAgentClient) doJSON(ctx context.Context, nodeName, method, path string, in any, out any) error {
	base, err := c.baseURL(ctx, nodeName)
	if err != nil {
		return err
	}
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.opts.Token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("%w: %s %s: %v", ErrTimeout, method, path, err)
		}
		return fmt.Errorf("%w: %s %s: %v", ErrAgentUnavailable, method, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		msg := strings.TrimSpace(string(raw))
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &e) == nil && e.Error != "" {
			msg = e.Error
		}
		if strings.Contains(strings.ToLower(msg), "hardware_profile_mismatch") || strings.Contains(strings.ToLower(msg), "hardware profile mismatch") {
			return fmt.Errorf("%w: HTTP %d: %s", ErrHardwareProfileMismatch, resp.StatusCode, msg)
		}
		if strings.Contains(strings.ToLower(msg), "checksum mismatch") || strings.Contains(strings.ToLower(msg), "corrupt") {
			return fmt.Errorf("%w: HTTP %d: %s", ErrCorruptSnapshot, resp.StatusCode, msg)
		}
		if strings.Contains(strings.ToLower(msg), "version") && strings.Contains(strings.ToLower(msg), "mismatch") {
			return fmt.Errorf("%w: HTTP %d: %s", ErrVersionMismatch, resp.StatusCode, msg)
		}
		return fmt.Errorf("runtime-agent HTTP %d: %s", resp.StatusCode, msg)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out)
}

func (c *HTTPNodeAgentClient) RuntimeInfo(ctx context.Context, nodeName string) (NodeRuntimeInfo, error) {
	var out NodeRuntimeInfo
	err := c.doJSON(ctx, nodeName, http.MethodGet, "/v1/runtime/info", nil, &out)
	return out, err
}

func (c *HTTPNodeAgentClient) BootFresh(ctx context.Context, nodeName string, req BootFreshRequest) (SandboxResult, error) {
	var out SandboxResult
	err := c.doJSON(ctx, nodeName, http.MethodPost, "/v1/sandboxes/boot", req, &out)
	return out, err
}

func (c *HTTPNodeAgentClient) Checkpoint(ctx context.Context, nodeName string, req CheckpointRequest) (SandboxResult, error) {
	var out SandboxResult
	err := c.doJSON(ctx, nodeName, http.MethodPost, "/v1/sandboxes/checkpoint", req, &out)
	return out, err
}

func (c *HTTPNodeAgentClient) Restore(ctx context.Context, nodeName string, req RestoreRequest) (SandboxResult, error) {
	var out SandboxResult
	err := c.doJSON(ctx, nodeName, http.MethodPost, "/v1/sandboxes/restore", req, &out)
	return out, err
}

func (c *HTTPNodeAgentClient) Destroy(ctx context.Context, nodeName string, runtimeSandboxID string) error {
	return c.DestroyWithClass(ctx, nodeName, runtimeSandboxID, "")
}

func (c *HTTPNodeAgentClient) DestroyWithClass(ctx context.Context, nodeName, runtimeSandboxID, runtimeClass string) error {
	if strings.TrimSpace(runtimeSandboxID) == "" {
		return nil
	}
	req := DestroyRequest{RuntimeSandboxID: runtimeSandboxID, RuntimeClass: strings.TrimSpace(runtimeClass)}
	return c.doJSON(ctx, nodeName, http.MethodPost, "/v1/sandboxes/destroy", req, nil)
}

func (c *HTTPNodeAgentClient) ApplyRootfsDiff(ctx context.Context, nodeName string, req ApplyRootfsDiffRequest) error {
	return c.doJSON(ctx, nodeName, http.MethodPost, "/v1/sandboxes/apply-rootfs-diff", req, nil)
}

func (c *HTTPNodeAgentClient) EvictCache(ctx context.Context, nodeName string, snapshotID string) error {
	err := c.doJSON(ctx, nodeName, http.MethodPost, "/v1/sandboxes/evict-cache", map[string]string{
		"snapshot_id": snapshotID,
	}, nil)
	if err != nil && strings.Contains(err.Error(), "HTTP 404") {
		return nil // node-local cache is deferred (Decision #3)
	}
	return err
}

// FakeNodeAgentClient is an in-process fake with injectable failure modes for
// actor state-machine and fallback unit tests.
type FakeNodeAgentClient struct {
	Info               NodeRuntimeInfo
	RuntimeInfoErr     error
	BootErr            error
	CheckpointErr      error
	RestoreErr         error
	DestroyErr         error
	ApplyRootfsDiffErr error
	EvictCacheErr      error
	BootResult         SandboxResult
	CheckpointResult   SandboxResult
	RestoreResult      SandboxResult
	Latency            time.Duration

	OnRuntimeInfo func(nodeName string) (NodeRuntimeInfo, error)
	OnBoot        func(req BootFreshRequest) (SandboxResult, error)
	OnCheckpoint  func(req CheckpointRequest) (SandboxResult, error)
	OnRestore     func(req RestoreRequest) (SandboxResult, error)
	OnDestroy     func(id string) error
	OnApply       func(req ApplyRootfsDiffRequest) error

	mu                   sync.Mutex
	RuntimeInfoCalls     []string
	BootCalls            []BootFreshRequest
	CheckpointCalls      []CheckpointRequest
	RestoreCalls         []RestoreRequest
	DestroyCalls         []string
	DestroyClassCalls    []DestroyRequest
	ApplyRootfsDiffCalls []ApplyRootfsDiffRequest
	EvictCacheCalls      []string
}

func defaultFakeInfo() NodeRuntimeInfo {
	return NodeRuntimeInfo{
		NodeName: "test-node",
		Arch:     "amd64",
		RuntimeVersions: map[string]string{
			contracts.RuntimeClassGVisor:   GVisorPinnedRuntimeVersion,
			contracts.RuntimeClassKataQemu: KataPinnedRuntimeVersion,
		},
		RootfsMode:     RootfsModeOverlay2NoneHostOverlayfsTmpfsTmp,
		ImageDigest:    "sha256:test-image",
		BuildTag:       "test-build",
		SupportsMemory: map[string]bool{contracts.RuntimeClassGVisor: true, contracts.RuntimeClassKataQemu: true},
	}
}

func (f *FakeNodeAgentClient) info() NodeRuntimeInfo {
	info := f.Info
	def := defaultFakeInfo()
	if info.NodeName == "" {
		info.NodeName = def.NodeName
	}
	if info.Arch == "" {
		info.Arch = def.Arch
	}
	if info.RuntimeVersions == nil {
		info.RuntimeVersions = def.RuntimeVersions
	}
	if info.RootfsMode == "" {
		info.RootfsMode = def.RootfsMode
	}
	if info.ImageDigest == "" {
		info.ImageDigest = def.ImageDigest
	}
	if info.BuildTag == "" {
		info.BuildTag = def.BuildTag
	}
	if info.SupportsMemory == nil {
		info.SupportsMemory = def.SupportsMemory
	}
	return info
}

func (f *FakeNodeAgentClient) sleep(ctx context.Context) error {
	if f.Latency <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return fmt.Errorf("%w: %v", ErrTimeout, ctx.Err())
	case <-time.After(f.Latency):
		return nil
	}
}

func (f *FakeNodeAgentClient) RuntimeInfo(ctx context.Context, nodeName string) (NodeRuntimeInfo, error) {
	f.mu.Lock()
	f.RuntimeInfoCalls = append(f.RuntimeInfoCalls, nodeName)
	f.mu.Unlock()
	if err := f.sleep(ctx); err != nil {
		return NodeRuntimeInfo{}, err
	}
	if f.OnRuntimeInfo != nil {
		return f.OnRuntimeInfo(nodeName)
	}
	if f.RuntimeInfoErr != nil {
		return NodeRuntimeInfo{}, f.RuntimeInfoErr
	}
	return f.info(), nil
}

func (f *FakeNodeAgentClient) BootFresh(ctx context.Context, nodeName string, req BootFreshRequest) (SandboxResult, error) {
	f.mu.Lock()
	f.BootCalls = append(f.BootCalls, req)
	f.mu.Unlock()
	if err := f.sleep(ctx); err != nil {
		return SandboxResult{}, err
	}
	if f.OnBoot != nil {
		return f.OnBoot(req)
	}
	if f.BootErr != nil {
		return SandboxResult{}, f.BootErr
	}
	res := f.BootResult
	info := f.info()
	if res.RuntimeSandboxID == "" {
		res.RuntimeSandboxID = req.RuntimeSandboxID
	}
	if res.RuntimeClass == "" {
		res.RuntimeClass = req.RuntimeClass
	}
	if res.RuntimeVersion == "" {
		res.RuntimeVersion = info.Version(req.RuntimeClass)
	}
	if res.Arch == "" {
		res.Arch = info.Arch
	}
	if res.ImageDigest == "" {
		res.ImageDigest = info.ImageDigest
	}
	if res.BuildTag == "" {
		res.BuildTag = info.BuildTag
	}
	if res.RootfsMode == "" {
		res.RootfsMode = info.RootfsMode
	}
	return res, nil
}

func (f *FakeNodeAgentClient) Checkpoint(ctx context.Context, nodeName string, req CheckpointRequest) (SandboxResult, error) {
	f.mu.Lock()
	f.CheckpointCalls = append(f.CheckpointCalls, req)
	f.mu.Unlock()
	if err := f.sleep(ctx); err != nil {
		return SandboxResult{}, err
	}
	if f.OnCheckpoint != nil {
		return f.OnCheckpoint(req)
	}
	if f.CheckpointErr != nil {
		return SandboxResult{}, f.CheckpointErr
	}
	res := f.CheckpointResult
	info := f.info()
	if res.RuntimeSandboxID == "" {
		res.RuntimeSandboxID = req.RuntimeSandboxID
	}
	if res.RuntimeClass == "" {
		res.RuntimeClass = req.RuntimeClass
	}
	if res.RuntimeVersion == "" {
		res.RuntimeVersion = info.Version(req.RuntimeClass)
	}
	if res.Arch == "" {
		res.Arch = info.Arch
	}
	if res.ImageDigest == "" {
		res.ImageDigest = info.ImageDigest
	}
	if res.BuildTag == "" {
		res.BuildTag = info.BuildTag
	}
	if res.RootfsMode == "" {
		res.RootfsMode = info.RootfsMode
	}
	if res.ManifestURI == "" {
		res.ManifestURI = fmt.Sprintf("s3://test-bucket/ccs/actor-snapshots/%s/%s/manifest.json", req.ActorID, req.SnapshotID)
	}
	if res.SizeBytes == 0 {
		res.SizeBytes = 1024
	}
	return res, nil
}

func (f *FakeNodeAgentClient) Restore(ctx context.Context, nodeName string, req RestoreRequest) (SandboxResult, error) {
	f.mu.Lock()
	f.RestoreCalls = append(f.RestoreCalls, req)
	f.mu.Unlock()
	if err := f.sleep(ctx); err != nil {
		return SandboxResult{}, err
	}
	if f.OnRestore != nil {
		return f.OnRestore(req)
	}
	if f.RestoreErr != nil {
		return SandboxResult{}, f.RestoreErr
	}
	res := f.RestoreResult
	info := f.info()
	if res.RuntimeSandboxID == "" {
		res.RuntimeSandboxID = req.RuntimeSandboxID
	}
	if res.RuntimeClass == "" {
		res.RuntimeClass = req.RuntimeClass
	}
	if res.RuntimeVersion == "" {
		res.RuntimeVersion = info.Version(req.RuntimeClass)
	}
	if res.Arch == "" {
		res.Arch = info.Arch
	}
	if res.ImageDigest == "" {
		res.ImageDigest = info.ImageDigest
	}
	if res.BuildTag == "" {
		res.BuildTag = info.BuildTag
	}
	if res.RootfsMode == "" {
		res.RootfsMode = info.RootfsMode
	}
	return res, nil
}

func (f *FakeNodeAgentClient) Destroy(ctx context.Context, nodeName string, runtimeSandboxID string) error {
	return f.DestroyWithClass(ctx, nodeName, runtimeSandboxID, "")
}

func (f *FakeNodeAgentClient) DestroyWithClass(ctx context.Context, nodeName, runtimeSandboxID, runtimeClass string) error {
	f.mu.Lock()
	f.DestroyCalls = append(f.DestroyCalls, runtimeSandboxID)
	f.DestroyClassCalls = append(f.DestroyClassCalls, DestroyRequest{RuntimeSandboxID: runtimeSandboxID, RuntimeClass: runtimeClass})
	f.mu.Unlock()
	if err := f.sleep(ctx); err != nil {
		return err
	}
	if f.OnDestroy != nil {
		return f.OnDestroy(runtimeSandboxID)
	}
	return f.DestroyErr
}

func (f *FakeNodeAgentClient) ApplyRootfsDiff(ctx context.Context, nodeName string, req ApplyRootfsDiffRequest) error {
	f.mu.Lock()
	f.ApplyRootfsDiffCalls = append(f.ApplyRootfsDiffCalls, req)
	f.mu.Unlock()
	if err := f.sleep(ctx); err != nil {
		return err
	}
	if f.OnApply != nil {
		return f.OnApply(req)
	}
	return f.ApplyRootfsDiffErr
}

func (f *FakeNodeAgentClient) EvictCache(ctx context.Context, nodeName string, snapshotID string) error {
	f.mu.Lock()
	f.EvictCacheCalls = append(f.EvictCacheCalls, snapshotID)
	f.mu.Unlock()
	if err := f.sleep(ctx); err != nil {
		return err
	}
	return f.EvictCacheErr
}

// FakePodResolver is a helper for actor manager unit tests.
type FakePodResolver struct {
	Pods map[string]PodInfo
	Err  error
}

func (f *FakePodResolver) GetPod(ctx context.Context, namespace, name string) (PodInfo, error) {
	if f.Err != nil {
		return PodInfo{}, f.Err
	}
	if p, ok := f.Pods[namespace+"/"+name]; ok {
		return p, nil
	}
	if p, ok := f.Pods[name]; ok {
		return p, nil
	}
	return PodInfo{Namespace: namespace, Name: name, UID: "uid-" + name, IP: "10.42.0.99", NodeName: "test-node", Phase: "Running", ContainerID: "containerd://fakecontainer"}, nil
}
