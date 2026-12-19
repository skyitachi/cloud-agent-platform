package runtime

import (
	"testing"

	"gateway/contracts"
)

func validCompatInput() SnapshotCompatInput {
	return SnapshotCompatInput{
		Status:                     "ready",
		Fidelity:                   contracts.FidelityMemory,
		RuntimeClass:               contracts.RuntimeClassGVisor,
		RuntimeVersion:             GVisorPinnedRuntimeVersion,
		Arch:                       "amd64",
		ImageDigest:                "sha256:image",
		BuildTag:                   "build-1",
		SandboxConfigHash:          SandboxConfigHash(contracts.SandboxConfig{MemoryLimitMB: 2048}),
		CheckpointVersionAtCapture: 7,
	}
}

func validNodeInfo() NodeRuntimeInfo {
	return NodeRuntimeInfo{
		NodeName: "fnos", Arch: "amd64",
		RuntimeVersions: map[string]string{
			contracts.RuntimeClassGVisor:   GVisorPinnedRuntimeVersion,
			contracts.RuntimeClassKataQemu: "kata-3.14.0+qemu-9.1.2+cpu=host",
		},
		RootfsMode:     RootfsModeOverlay2NoneHostOverlayfsTmpfsTmp,
		ImageDigest:    "sha256:image",
		BuildTag:       "build-1",
		SupportsMemory: map[string]bool{contracts.RuntimeClassGVisor: true},
	}
}

func TestCheckMemorySnapshotCompatAllFields(t *testing.T) {
	base := validCompatInput()
	node := validNodeInfo()
	cfgHash := base.SandboxConfigHash
	if ok, reason := CheckMemorySnapshotCompat(base, node, contracts.RuntimeClassGVisor, 7, "", cfgHash); !ok || reason != "" {
		t.Fatalf("valid snapshot rejected: ok=%v reason=%q", ok, reason)
	}
	cases := []struct {
		name   string
		mutate func(*SnapshotCompatInput, *NodeRuntimeInfo)
		want   string
	}{
		{"not_ready", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.Status = "creating" }, "snapshot_not_ready"},
		{"stale", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.CheckpointVersionAtCapture = 6 }, "snapshot_stale"},
		{"arch", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.Arch = "arm64" }, "arch_mismatch"},
		{"runtime_class", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.RuntimeClass = contracts.RuntimeClassKataQemu }, "runtime_class_changed"},
		{"runtime_version", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.RuntimeVersion = "runsc-old" }, "runtime_version_mismatch"},
		{"rootfs_mode_node", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { n.RootfsMode = "overlay2-all-self" }, "rootfs_mode_mismatch"},
		{"rootfs_mode_snapshot", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) {
			s.RuntimeVersion = "runsc-release-20261214.0+spec=1.2.1+platform=systrap+rootfs_mode=overlay2-all-self"
		}, "rootfs_mode_mismatch"},
		{"image_digest", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.ImageDigest = "sha256:other" }, "image_changed"},
		{"build_tag", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.BuildTag = "other-build" }, "build_tag_mismatch"},
		{"sandbox_config", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.SandboxConfigHash = "sha256:changed" }, "sandbox_config_changed"},
		{"fidelity", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { s.Fidelity = contracts.FidelityRootfs }, "fidelity_mismatch"},
		{"node_version_missing", func(s *SnapshotCompatInput, n *NodeRuntimeInfo) { n.RuntimeVersions = map[string]string{} }, "runtime_version_mismatch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			n := node
			if n.RuntimeVersions != nil {
				cp := map[string]string{}
				for k, v := range n.RuntimeVersions {
					cp[k] = v
				}
				n.RuntimeVersions = cp
			}
			tc.mutate(&s, &n)
			ok, reason := CheckMemorySnapshotCompat(s, n, contracts.RuntimeClassGVisor, 7, "", cfgHash)
			if ok || reason != tc.want {
				t.Fatalf("got ok=%v reason=%q, want reason=%q", ok, reason, tc.want)
			}
		})
	}
}

func TestCheckMemorySnapshotCompatPoolImageOverrideAndConfigHash(t *testing.T) {
	s := validCompatInput()
	node := validNodeInfo()
	if ok, _ := CheckMemorySnapshotCompat(s, node, contracts.RuntimeClassGVisor, 7, "sha256:pool-image", s.SandboxConfigHash); ok {
		t.Fatalf("pool image override mismatch must reject")
	}
	if ok, reason := CheckMemorySnapshotCompat(s, node, contracts.RuntimeClassGVisor, 7, "", "sha256:different"); ok || reason != "sandbox_config_changed" {
		t.Fatalf("config hash mismatch = ok=%v reason=%q", ok, reason)
	}
	if SandboxConfigHash(contracts.SandboxConfig{MemoryLimitMB: 2048}) == SandboxConfigHash(contracts.SandboxConfig{MemoryLimitMB: 1024}) {
		t.Fatal("SandboxConfigHash should differ for different configs")
	}
}

func TestFakeNodeAgentDefaults(t *testing.T) {
	f := &FakeNodeAgentClient{}
	info, err := f.RuntimeInfo(t.Context(), "node")
	if err != nil || info.RuntimeVersions[contracts.RuntimeClassGVisor] != GVisorPinnedRuntimeVersion {
		t.Fatalf("default info = %+v, %v", info, err)
	}
	res, err := f.BootFresh(t.Context(), "node", BootFreshRequest{RuntimeSandboxID: "rsb-1", RuntimeClass: contracts.RuntimeClassGVisor, Fidelity: contracts.FidelityMemory})
	if err != nil || res.RuntimeSandboxID != "rsb-1" || res.RootfsMode != RootfsModeOverlay2NoneHostOverlayfsTmpfsTmp {
		t.Fatalf("default boot = %+v, %v", res, err)
	}
}
