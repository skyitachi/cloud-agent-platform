package runtime

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gateway/contracts"
)

func testPools() []PoolSpec {
	return []PoolSpec{
		{Name: "pool-gvisor", TemplateName: "tpl-gvisor", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "claude-agent-sdk", Mode: ModeNative},
		{Name: "pool-gvisor-wild", TemplateName: "tpl-gvisor", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: ModeNative},
		{Name: "pool-kata", TemplateName: "tpl-kata", RuntimeClass: contracts.RuntimeClassKataQemu, HarnessType: "*", Mode: ModeNative},
	}
}

func TestResolvePrecedence(t *testing.T) {
	if got := ResolveRuntimeClass("kata-qemu", "gvisor", "runc"); got != "kata-qemu" {
		t.Fatalf("request override = %q", got)
	}
	if got := ResolveRuntimeClass("", "kata-qemu", "gvisor"); got != "kata-qemu" {
		t.Fatalf("agent override = %q", got)
	}
	if got := ResolveRuntimeClass("", "", "kata-qemu"); got != "kata-qemu" {
		t.Fatalf("platform default = %q", got)
	}
	if got := ResolveRuntimeClass("", "", ""); got != contracts.RuntimeClassGVisor {
		t.Fatalf("hard default = %q, want gvisor", got)
	}
	if got := ResolveFidelity("volumes", "rootfs", "rootfs"); got != "volumes" {
		t.Fatalf("fidelity request override = %q", got)
	}
	if got := ResolveFidelity("", "volumes", "rootfs"); got != "volumes" {
		t.Fatalf("fidelity agent override = %q", got)
	}
	if got := ResolveFidelity("", "", ""); got != contracts.FidelityRootfs {
		t.Fatalf("fidelity hard default = %q, want rootfs", got)
	}
}

func TestPoolRegistryResolveNativeAndHolder(t *testing.T) {
	reg, err := NewPoolRegistry(testPools(), Options{Namespace: "ns", DefaultRuntimeClass: "gvisor", DefaultFidelity: "rootfs", AllowRunc: false})
	if err != nil {
		t.Fatalf("NewPoolRegistry: %v", err)
	}
	if reg.DefaultRuntimeClass() != "gvisor" || reg.DefaultFidelity() != "rootfs" || reg.AllowRunc() {
		t.Fatalf("defaults wrong: %q %q %v", reg.DefaultRuntimeClass(), reg.DefaultFidelity(), reg.AllowRunc())
	}
	spec, err := reg.ResolveNative("gvisor", "claude-agent-sdk")
	if err != nil {
		t.Fatalf("resolve exact: %v", err)
	}
	if spec.Name != "pool-gvisor" {
		t.Fatalf("exact harness should win, got %q", spec.Name)
	}
	spec, err = reg.ResolveNative("gvisor", "mock")
	if err != nil {
		t.Fatalf("resolve wildcard: %v", err)
	}
	if spec.Name != "pool-gvisor-wild" {
		t.Fatalf("wildcard pool = %q", spec.Name)
	}
	if _, err := reg.ResolveNative("kata-qemu", "claude-agent-sdk"); err != nil {
		t.Fatalf("resolve kata: %v", err)
	}
	if _, err := reg.ResolveNative("runc", "claude-agent-sdk"); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("runc should be rejected, got %v", err)
	}
	if _, err := reg.ResolveNative("bogus", "claude-agent-sdk"); err == nil {
		t.Fatalf("unknown runtime should fail")
	}
	if _, err := reg.ResolveHolder(); err == nil {
		t.Fatalf("holder should not resolve without holder pool")
	}
	if err := reg.ValidateFidelity(contracts.FidelityMemory); err == nil {
		t.Fatalf("memory fidelity should be rejected without holder pool")
	}
	if err := reg.ValidateFidelity(contracts.FidelityRootfs); err != nil {
		t.Fatalf("rootfs fidelity: %v", err)
	}
	if err := reg.ValidateFidelity("bogus"); err == nil {
		t.Fatalf("unknown fidelity should fail")
	}
	if got, ok := reg.ByName("pool-kata"); !ok || got.RuntimeClass != "kata-qemu" {
		t.Fatalf("ByName = %+v %v", got, ok)
	}
	if _, ok := reg.ByName("nope"); ok {
		t.Fatalf("ByName unknown should fail")
	}

	// Holder pool resolves and advertises memory support.
	pools := append(testPools(), PoolSpec{Name: "pool-holder", RuntimeClass: "gvisor", HarnessType: "*", Mode: ModeHolder})
	reg2, err := NewPoolRegistry(pools, Options{AllowRunc: false})
	if err != nil {
		t.Fatalf("NewPoolRegistry holder: %v", err)
	}
	holder, err := reg2.ResolveHolder()
	if err != nil || holder.Name != "pool-holder" || !holder.SupportsMemorySnapshot {
		t.Fatalf("ResolveHolder = %+v, %v", holder, err)
	}
	if err := reg2.ValidateFidelity(contracts.FidelityMemory); err != nil {
		t.Fatalf("memory fidelity with holder: %v", err)
	}
}

func TestPoolRegistryValidation(t *testing.T) {
	cases := []struct {
		name  string
		pools []PoolSpec
		opts  Options
		want  string
	}{
		{"empty name", []PoolSpec{{RuntimeClass: "gvisor"}}, Options{}, "name is required"},
		{"dup name", []PoolSpec{{Name: "a", RuntimeClass: "gvisor"}, {Name: "a", RuntimeClass: "kata-qemu"}}, Options{}, "duplicate"},
		{"unknown class", []PoolSpec{{Name: "a", RuntimeClass: "firecracker"}}, Options{}, "unknown runtime_class"},
		{"invalid mode", []PoolSpec{{Name: "a", RuntimeClass: "gvisor", Mode: "weird"}}, Options{}, "unknown mode"},
		{"runc pool disabled", []PoolSpec{{Name: "a", RuntimeClass: "runc"}}, Options{AllowRunc: false}, "allow-runc=false"},
		{"unknown default class", nil, Options{DefaultRuntimeClass: "firecracker"}, "unknown default runtime class"},
		{"runc default disabled", nil, Options{DefaultRuntimeClass: "runc", AllowRunc: false}, "disabled"},
		{"unknown default fidelity", nil, Options{DefaultFidelity: "weird"}, "unknown default fidelity"},
		{"multiple errors first", []PoolSpec{{Name: "a", RuntimeClass: "gvisor"}}, Options{AllowRunc: true}, ""},
	}
	for _, tc := range cases {
		_, err := NewPoolRegistry(tc.pools, tc.opts)
		if tc.want == "" {
			if err != nil {
				t.Fatalf("%s: unexpected error %v", tc.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err = %v, want contains %q", tc.name, err, tc.want)
		}
	}
}

func TestLegacyRegistryAndParseWorkerPools(t *testing.T) {
	reg, err := LegacyRegistry(Options{Namespace: "default", LegacyPool: "legacy-pool", DefaultRuntimeClass: "gvisor", DefaultFidelity: "rootfs"})
	if err != nil {
		t.Fatalf("LegacyRegistry: %v", err)
	}
	spec, err := reg.ResolveNative("gvisor", "anything")
	if err != nil || spec.Name != "legacy-pool" || spec.Mode != ModeNative {
		t.Fatalf("legacy resolve = %+v, %v", spec, err)
	}
	if _, err := LegacyRegistry(Options{LegacyPool: "p", DefaultRuntimeClass: "runc", AllowRunc: false}); err == nil {
		t.Fatalf("legacy runc default without allow-runc should fail")
	}
	if _, err := LegacyRegistry(Options{LegacyPool: "p", DefaultRuntimeClass: "runc", AllowRunc: true}); err != nil {
		t.Fatalf("legacy runc default with allow-runc: %v", err)
	}
	if _, err := ParseWorkerPools("", Options{LegacyPool: "legacy-pool", DefaultRuntimeClass: "gvisor"}); err != nil {
		t.Fatalf("empty spec legacy fallback: %v", err)
	}

	yamlSpec := `
pools:
  - name: pool-gvisor
    template_name: tpl-gvisor
    runtime_class: gvisor
    harness_type: "*"
    mode: native
  - name: pool-kata
    template_name: tpl-kata
    runtime_class: kata-qemu
    harness_type: claude-agent-sdk
    mode: native
`
	file := filepath.Join(t.TempDir(), "pools.yaml")
	if err := os.WriteFile(file, []byte(yamlSpec), 0o600); err != nil {
		t.Fatal(err)
	}
	reg, err = ParseWorkerPools(file, Options{AllowRunc: false})
	if err != nil {
		t.Fatalf("ParseWorkerPools yaml file: %v", err)
	}
	if len(reg.Pools()) != 2 {
		t.Fatalf("pools = %+v", reg.Pools())
	}
	// Inline JSON array.
	reg, err = ParseWorkerPools(`[{"name":"g","runtime_class":"gvisor","mode":"native"}]`, Options{AllowRunc: false})
	if err != nil || len(reg.Pools()) != 1 {
		t.Fatalf("inline array = %v, %v", reg, err)
	}
	// Inline JSON object.
	reg, err = ParseWorkerPools(`{"pools":[{"name":"k","runtime_class":"kata-qemu","harness_type":"*"}]}`, Options{AllowRunc: false})
	if err != nil || len(reg.Pools()) != 1 {
		t.Fatalf("inline object = %v, %v", reg, err)
	}
	if _, err := ParseWorkerPools("[]", Options{}); err == nil {
		t.Fatalf("empty pool array should fail")
	}
	if _, err := ParseWorkerPools(filepath.Join(t.TempDir(), "missing.yaml"), Options{}); err == nil {
		t.Fatalf("missing file should fail")
	}
}
