// Package runtime owns runtime-class selection and the mapping from
// (runtime_class, harness_type, mode) to SandboxWarmPool names.
package runtime

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"sigs.k8s.io/yaml"

	"gateway/contracts"
)

const (
	ModeNative = "native"
	ModeHolder = "holder"
)

// PoolSpec describes one SandboxWarmPool and the runtime/harness it serves.
type PoolSpec struct {
	Name                   string `json:"name" yaml:"name"`
	TemplateName           string `json:"template_name,omitempty" yaml:"template_name,omitempty"`
	Namespace              string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	RuntimeClass           string `json:"runtime_class" yaml:"runtime_class"`
	HarnessType            string `json:"harness_type,omitempty" yaml:"harness_type,omitempty"`
	Mode                   string `json:"mode,omitempty" yaml:"mode,omitempty"`
	ImageDigest            string `json:"image_digest,omitempty" yaml:"image_digest,omitempty"`
	SupportsMemorySnapshot bool   `json:"supports_memory_snapshot,omitempty" yaml:"supports_memory_snapshot,omitempty"`
}

// Options configures a PoolRegistry.
type Options struct {
	Namespace           string
	LegacyPool          string
	DefaultRuntimeClass string
	DefaultFidelity     string
	AllowRunc           bool
}

// PoolRegistry resolves runtime classes and harnesses to WarmPools.
type PoolRegistry struct {
	pools               []PoolSpec
	namespace           string
	defaultRuntimeClass string
	defaultFidelity     string
	allowRunc           bool
}

// ValidRuntimeClass reports whether rc is one of the supported classes.
func ValidRuntimeClass(rc string) bool {
	switch strings.TrimSpace(rc) {
	case contracts.RuntimeClassGVisor, contracts.RuntimeClassKataQemu, contracts.RuntimeClassRunc:
		return true
	default:
		return false
	}
}

// ValidFidelity reports whether fidelity is one of the supported levels.
func ValidFidelity(fidelity string) bool {
	switch strings.TrimSpace(fidelity) {
	case contracts.FidelityVolumes, contracts.FidelityRootfs, contracts.FidelityMemory:
		return true
	default:
		return false
	}
}

// ResolveRuntimeClass applies precedence request -> agent -> platform default.
func ResolveRuntimeClass(request, agent, platform string) string {
	if v := strings.TrimSpace(request); v != "" {
		return v
	}
	if v := strings.TrimSpace(agent); v != "" {
		return v
	}
	if v := strings.TrimSpace(platform); v != "" {
		return v
	}
	return contracts.RuntimeClassGVisor
}

// ResolveFidelity applies precedence request -> agent -> platform default.
func ResolveFidelity(request, agent, platform string) string {
	if v := strings.TrimSpace(request); v != "" {
		return v
	}
	if v := strings.TrimSpace(agent); v != "" {
		return v
	}
	if v := strings.TrimSpace(platform); v != "" {
		return v
	}
	return contracts.FidelityRootfs
}

// NewPoolRegistry validates and constructs a registry. Pools with an unknown
// runtime class, empty name, duplicate name, invalid mode, or runc when
// AllowRunc is false are rejected.
func NewPoolRegistry(pools []PoolSpec, opts Options) (*PoolRegistry, error) {
	ns := strings.TrimSpace(opts.Namespace)
	if ns == "" {
		ns = "default"
	}
	defRC := strings.TrimSpace(opts.DefaultRuntimeClass)
	if defRC == "" {
		defRC = contracts.RuntimeClassGVisor
	}
	defFid := strings.TrimSpace(opts.DefaultFidelity)
	if defFid == "" {
		defFid = contracts.FidelityRootfs
	}
	if !ValidRuntimeClass(defRC) {
		return nil, fmt.Errorf("unknown default runtime class %q", defRC)
	}
	if defRC == contracts.RuntimeClassRunc && !opts.AllowRunc {
		return nil, fmt.Errorf("default runtime class runc is disabled (set -allow-runc=true to permit)")
	}
	if !ValidFidelity(defFid) {
		return nil, fmt.Errorf("unknown default fidelity %q", defFid)
	}
	seen := map[string]bool{}
	normalized := make([]PoolSpec, 0, len(pools))
	for i, p := range pools {
		p.Name = strings.TrimSpace(p.Name)
		if p.Name == "" {
			return nil, fmt.Errorf("pool[%d]: name is required", i)
		}
		if seen[p.Name] {
			return nil, fmt.Errorf("duplicate pool name %q", p.Name)
		}
		seen[p.Name] = true
		p.RuntimeClass = strings.TrimSpace(p.RuntimeClass)
		p.Mode = strings.TrimSpace(p.Mode)
		if p.Mode == "" {
			p.Mode = ModeNative
		}
		if p.Mode != ModeNative && p.Mode != ModeHolder {
			return nil, fmt.Errorf("pool %q: unknown mode %q (want native|holder)", p.Name, p.Mode)
		}
		if p.Mode == ModeHolder {
			// Holder pools are runtime-class agnostic and may be declared as
			// "*" (or empty) so one Holder WarmPool serves gvisor and kata-qemu.
			if p.RuntimeClass == "" {
				p.RuntimeClass = "*"
			}
			if p.RuntimeClass != "*" && !ValidRuntimeClass(p.RuntimeClass) {
				return nil, fmt.Errorf("pool %q: unknown runtime_class %q", p.Name, p.RuntimeClass)
			}
			if p.RuntimeClass == contracts.RuntimeClassRunc && !opts.AllowRunc {
				return nil, fmt.Errorf("pool %q uses runtime_class runc but -allow-runc=false", p.Name)
			}
		} else {
			if !ValidRuntimeClass(p.RuntimeClass) {
				return nil, fmt.Errorf("pool %q: unknown runtime_class %q", p.Name, p.RuntimeClass)
			}
			if p.RuntimeClass == contracts.RuntimeClassRunc && !opts.AllowRunc {
				return nil, fmt.Errorf("pool %q uses runtime_class runc but -allow-runc=false", p.Name)
			}
		}
		p.HarnessType = strings.TrimSpace(p.HarnessType)
		if p.HarnessType == "" {
			p.HarnessType = "*"
		}
		if strings.TrimSpace(p.Namespace) == "" {
			p.Namespace = ns
		}
		if p.Mode == ModeHolder {
			p.SupportsMemorySnapshot = true
		}
		normalized = append(normalized, p)
	}
	return &PoolRegistry{
		pools:               normalized,
		namespace:           ns,
		defaultRuntimeClass: defRC,
		defaultFidelity:     defFid,
		allowRunc:           opts.AllowRunc,
	}, nil
}

// LegacyRegistry synthesizes the single-pool fallback used when -worker-pools
// is omitted: one native pool from -pool + -default-runtime-class.
func LegacyRegistry(opts Options) (*PoolRegistry, error) {
	poolName := strings.TrimSpace(opts.LegacyPool)
	if poolName == "" {
		poolName = "claude-sandbox-pool"
	}
	rc := strings.TrimSpace(opts.DefaultRuntimeClass)
	if rc == "" {
		rc = contracts.RuntimeClassGVisor
	}
	return NewPoolRegistry([]PoolSpec{{
		Name:         poolName,
		Namespace:    opts.Namespace,
		RuntimeClass: rc,
		HarnessType:  "*",
		Mode:         ModeNative,
	}}, opts)
}

// ParseWorkerPools loads -worker-pools. spec may be inline JSON, a JSON file,
// or a YAML file. The document is either {"pools": [PoolSpec...]} or a top-level
// array of PoolSpec. An empty spec returns LegacyRegistry(opts).
func ParseWorkerPools(spec string, opts Options) (*PoolRegistry, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return LegacyRegistry(opts)
	}
	var raw []byte
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		raw = []byte(trimmed)
	} else {
		b, err := os.ReadFile(trimmed)
		if err != nil {
			return nil, fmt.Errorf("read -worker-pools %q: %w", trimmed, err)
		}
		raw = b
	}
	j, err := yaml.YAMLToJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("parse -worker-pools: %w", err)
	}
	jtrim := strings.TrimSpace(string(j))
	var pools []PoolSpec
	if strings.HasPrefix(jtrim, "[") {
		if err := json.Unmarshal(j, &pools); err != nil {
			return nil, fmt.Errorf("parse -worker-pools array: %w", err)
		}
	} else {
		var file struct {
			Pools []PoolSpec `json:"pools"`
		}
		if err := json.Unmarshal(j, &file); err != nil {
			return nil, fmt.Errorf("parse -worker-pools: %w", err)
		}
		pools = file.Pools
	}
	if len(pools) == 0 {
		return nil, fmt.Errorf("-worker-pools must define at least one pool")
	}
	return NewPoolRegistry(pools, opts)
}

// DefaultRuntimeClass returns the platform default runtime class.
func (r *PoolRegistry) DefaultRuntimeClass() string {
	if r == nil || r.defaultRuntimeClass == "" {
		return contracts.RuntimeClassGVisor
	}
	return r.defaultRuntimeClass
}

// DefaultFidelity returns the platform default snapshot fidelity.
func (r *PoolRegistry) DefaultFidelity() string {
	if r == nil || r.defaultFidelity == "" {
		return contracts.FidelityRootfs
	}
	return r.defaultFidelity
}

// AllowRunc reports whether the dev-only runc runtime class is permitted.
func (r *PoolRegistry) AllowRunc() bool { return r != nil && r.allowRunc }

// Namespace returns the default namespace for pools.
func (r *PoolRegistry) Namespace() string {
	if r == nil || r.namespace == "" {
		return "default"
	}
	return r.namespace
}

// Pools returns a copy of all configured pool specs.
func (r *PoolRegistry) Pools() []PoolSpec {
	if r == nil {
		return nil
	}
	out := make([]PoolSpec, len(r.pools))
	copy(out, r.pools)
	return out
}

// ValidateRuntimeClass checks that rc is known and allowed by -allow-runc.
func (r *PoolRegistry) ValidateRuntimeClass(rc string) error {
	rc = strings.TrimSpace(rc)
	if !ValidRuntimeClass(rc) {
		return fmt.Errorf("unknown runtime_class %q (supported: %s, %s, %s)",
			rc, contracts.RuntimeClassGVisor, contracts.RuntimeClassKataQemu, contracts.RuntimeClassRunc)
	}
	if rc == contracts.RuntimeClassRunc && !r.AllowRunc() {
		return fmt.Errorf("runtime_class %q is disabled (set -allow-runc=true to permit)", rc)
	}
	return nil
}

// ValidateFidelity checks that fidelity is known and available. In M1 memory
// fidelity requires a holder pool that advertises memory snapshot support;
// without one it is rejected instead of silently degrading.
func (r *PoolRegistry) ValidateFidelity(fidelity string) error {
	fidelity = strings.TrimSpace(fidelity)
	if !ValidFidelity(fidelity) {
		return fmt.Errorf("unknown fidelity %q (supported: volumes, rootfs, memory)", fidelity)
	}
	if fidelity == contracts.FidelityMemory {
		if _, err := r.ResolveHolder(); err != nil {
			return fmt.Errorf("fidelity memory is not available: %v", err)
		}
	}
	return nil
}

// ResolveNative resolves a native (non-holder) pool for a runtime class and
// harness. Exact harness matches take precedence over wildcard ("*") matches.
func (r *PoolRegistry) ResolveNative(runtimeClass, harness string) (PoolSpec, error) {
	runtimeClass = strings.TrimSpace(runtimeClass)
	harness = strings.TrimSpace(harness)
	if err := r.ValidateRuntimeClass(runtimeClass); err != nil {
		return PoolSpec{}, err
	}
	if r == nil {
		return PoolSpec{}, fmt.Errorf("no pool registry configured")
	}
	bestScore := 0
	var best PoolSpec
	for _, p := range r.pools {
		if p.Mode != ModeNative || p.RuntimeClass != runtimeClass {
			continue
		}
		score := 0
		if p.HarnessType == harness && harness != "" {
			score = 2
		} else if p.HarnessType == "*" || p.HarnessType == "" {
			score = 1
		}
		if score > bestScore {
			bestScore = score
			best = p
		}
	}
	if bestScore == 0 {
		return PoolSpec{}, fmt.Errorf("no native warm pool configured for runtime_class=%q harness=%q", runtimeClass, harness)
	}
	return best, nil
}

// ResolveHolder resolves a holder pool used for memory-fidelity restores.
func (r *PoolRegistry) ResolveHolder() (PoolSpec, error) {
	if r == nil {
		return PoolSpec{}, fmt.Errorf("no pool registry configured")
	}
	var fallback *PoolSpec
	for i := range r.pools {
		p := r.pools[i]
		if p.Mode != ModeHolder {
			continue
		}
		if p.SupportsMemorySnapshot {
			return p, nil
		}
		if fallback == nil {
			cp := p
			fallback = &cp
		}
	}
	if fallback != nil {
		return *fallback, nil
	}
	return PoolSpec{}, fmt.Errorf("no holder warm pool configured")
}

// ResolveHolderFor selects a holder pool for a specific runtime class: an
// exact runtime_class holder pool first, else a wildcard ("*" or empty) holder
// pool so gvisor and kata-qemu share the same Holder WarmPool.
func (r *PoolRegistry) ResolveHolderFor(runtimeClass string) (PoolSpec, error) {
	if r == nil {
		return PoolSpec{}, fmt.Errorf("no pool registry configured")
	}
	runtimeClass = strings.TrimSpace(runtimeClass)
	var exact, wildcard *PoolSpec
	for i := range r.pools {
		p := r.pools[i]
		if p.Mode != ModeHolder {
			continue
		}
		if runtimeClass != "" && p.RuntimeClass == runtimeClass {
			if p.SupportsMemorySnapshot {
				return p, nil
			}
			if exact == nil {
				cp := p
				exact = &cp
			}
		}
		if p.RuntimeClass == "*" || p.RuntimeClass == "" {
			if p.SupportsMemorySnapshot {
				if wildcard == nil {
					cp := p
					wildcard = &cp
				}
			} else if wildcard == nil {
				cp := p
				wildcard = &cp
			}
		}
	}
	// Prefer exact SupportsMemory pool already returned above; check exact and
	// wildcard candidates (prefer wildcard with SupportsMemory).
	if wildcard != nil && wildcard.SupportsMemorySnapshot {
		return *wildcard, nil
	}
	if exact != nil {
		return *exact, nil
	}
	if wildcard != nil {
		return *wildcard, nil
	}
	return PoolSpec{}, fmt.Errorf("no holder warm pool configured for runtime_class=%q", runtimeClass)
}

// ByName looks up a pool by SandboxWarmPool name.
func (r *PoolRegistry) ByName(poolName string) (PoolSpec, bool) {
	if r == nil {
		return PoolSpec{}, false
	}
	poolName = strings.TrimSpace(poolName)
	for _, p := range r.pools {
		if p.Name == poolName {
			return p, true
		}
	}
	return PoolSpec{}, false
}
