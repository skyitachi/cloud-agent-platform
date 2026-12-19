package contracts

// Supported sandbox runtime classes.
const (
	RuntimeClassGVisor   = "gvisor"
	RuntimeClassKataQemu = "kata-qemu"
	RuntimeClassRunc     = "runc" // dev-only
)

// SandboxConfig defines resource, lifecycle, and fallback settings pinned to
// an Agent (ActorTemplate) or Actor.
type SandboxConfig struct {
	CPULimit       string `json:"cpu_limit,omitempty"`        // e.g. "2"
	MemoryLimitMB  int    `json:"memory_limit_mb,omitempty"`  // e.g. 2048
	IdleTTLSeconds *int   `json:"idle_ttl_seconds,omitempty"` // nil = gateway default
	AllowFallback  *bool  `json:"allow_fallback,omitempty"`   // nil = true
	PoolOverride   string `json:"pool_override,omitempty"`    // optional explicit WarmPool name
}

// RuntimeCompatibility captures the binary compatibility envelope of a snapshot.
type RuntimeCompatibility struct {
	RuntimeClass      string `json:"runtime_class"`
	RuntimeVersion    string `json:"runtime_version"`
	Arch              string `json:"arch"`
	ImageDigest       string `json:"image_digest"`
	BuildTag          string `json:"build_tag,omitempty"`
	SandboxConfigHash string `json:"sandbox_config_hash"`
}
