# Agent Substrate Runtime Design: Dual Isolation (`gvisor` + `kata-qemu`) and Multi-Fidelity Snapshot/Restore

> **Status**: M0, M1, M2, and M2 Hardening Complete & Approved (2026-12-19) — Design Revised for M3 (M3 NEXT: mandatory **M3-0 preflight gate** first, then implement M3, stop-and-review gate before M4)  
> **Target Repo**: `cloud-agent-platform` (branch `skyitachi/actor-abstraction`, based on `e167ebf`)  
> **Target Environments**: Local Linux KVM dev + fnOS single-node k3s (`192.168.0.112`, Debian 12, kernel `6.18.18.c1186-trim`, x86_64, 16C / 30GiB, `/dev/kvm`, k3s `v1.37.3+k3s1`, containerd `2.3.7-k3s1`, `/vol2` btrfs `trimacl`)  
> **Companion Docs**: `docs/agent-substrate-m0-probe-notes.md`, `docs/agent-substrate-m1-validation-notes.md`, `docs/agent-substrate-m2-validation-notes.md`, `docs/agent-substrate-m2-hardening-notes.md`, `docs/actor-abstraction.md`, `docs/sandbox-isolation.md`, `docs/fnos-deployment.md`, `k8s/microvm/README.md`, `docs/rustfs.md`

---

## 1. Goals, Non-Goals, and Agent Substrate Concept Mapping

### 1.1 Goals

1. **Dual single-tenant isolation**: Support both **gVisor (`runsc`)** and **Kata Containers + QEMU (`kata-qemu`)** as first-class sandbox runtime classes alongside dev-only `runc`, selectable per Agent (`ActorTemplate`) and optionally per Session/Actor within policy.
2. **Three-tier snapshot fidelity (`volumes`, `rootfs`, `memory`)**:
   - Preserve the existing shared-workspace CAS + fencing model so multiple sessions sharing a `/workspace` always observe the latest committed files.
   - Add container writable-layer (`rootfs`) and full process/RAM/kernel (`memory`) checkpoint/restore for both `gvisor` and `kata-qemu`.
3. **Fast resume & request-driven activation**: Combine `SandboxWarmPool` pre-warmed workers (sub-second warm reuse), direct RustFS/S3 snapshot streaming (`memory`/`rootfs` restore within the existing `20Gi` PVC budget), and template-level **golden snapshots** to minimize Cold-Turn First-Interaction (CTFI) latency while maintaining high resident actor density on single-node 30GiB hardware. (An optional node-local snapshot cache to reach sub-second memory restore is deferred per Decision #3 and documented as a future expansion path in §4.4.4.)
4. **Runtime-version-aware restore & graceful degradation**: Pin exact runtime/hypervisor/image compatibility metadata into every snapshot manifest; automatically fall back along `memory → rootfs → volumes → cold` on version upgrade, snapshot corruption, or node restore failure without breaking user turns.
5. **Multi-replica gateway & crash-recovery safety**: Preserve PostgreSQL CAS state transitions, leader-reaper ownership, claim adoption across 2 gateway replicas, workspace fencing tokens, and zero-secret sandbox boundaries.

### 1.2 Non-Goals

- **Live mid-turn migration**: Snapshots are only taken at turn boundaries (quiesced idle actors or template bake time), never while an LLM call or tool subprocess is actively executing.
- **Multi-actor per session**: This design preserves the `1 Session <-> 1 Actor` (`actors.session_id UNIQUE`) invariant from `0011_actors.sql`. Future branching/multi-actor support is kept unblocked by scoping snapshots to `actor_id`.
- **GPU / SR-IOV / PCI passthrough**: Not required for coding-agent sandboxes and incompatible with portable VM/gVisor memory snapshots.
- **Replacing PostgreSQL, RustFS, or Agent Sandbox CRDs**: Reuse the existing control-plane stack (`sigs.k8s.io/agent-sandbox v1.0.13`, PG, RustFS S3).
- **Cross-architecture memory snapshots**: Snapshots are strictly same-architecture (`amd64` → `amd64`); cross-arch restores fall back to `rootfs`/`volumes`.
- **Node-local snapshot cache (deferred — Decision #3)**: No dedicated `10Gi` node-local cache is provisioned on fnOS in M1–M4; RustFS PVC stays at `20Gi` and all snapshot restores fetch directly from RustFS/S3 (or local dev filesystem). See §4.4.4 for the future cache/PVC expansion path.

### 1.3 Mapping to Google Agent Substrate Concepts

| Agent Substrate Concept | Cloud Agent Platform Equivalent | Authoritative Store / Owner | Notes & Changes in This Design |
|---|---|---|---|
| **atespace** | `tenant_id` + K8s Namespace (`default` in P0; per-tenant namespace optional later) + tenant S3 prefix `tenants/{tenant_id}/` | PostgreSQL (`tenants`) + K8s RBAC/NetworkPolicy | All actor snapshots and golden snapshots are strictly tenant-scoped. |
| **Actor** | `actors` row (`act_...`, 1:1 with `sessions`) | PostgreSQL (`actors`) | Extended with `runtime_class`, `fidelity`, `runtime_config_json`, `last_snapshot_id`, `last_snapshot_fidelity`, `last_workspace_version`. |
| **ActorTemplate** | `agents` row (`agent_...`: harness, model, prompt, policy) + bound `SandboxTemplate` | PostgreSQL (`agents`) + K8s `SandboxTemplate` | Extended with `runtime_class`, `default_fidelity`, `sandbox_config_json`, `golden_snapshot_id`. |
| **SandboxConfig** | Canonicalized runtime/resource/network/image descriptor hashed into `sandbox_config_hash` | PostgreSQL (`agents.sandbox_config_json`, `actors.runtime_config_json`) + Snapshot `manifest.json` | Governs binary compatibility of `memory` snapshots and golden snapshot invalidation. |
| **Worker** | `workers` row (`wrk_...`) backed by a claimed `SandboxClaim` / Pod from a `SandboxWarmPool` | PostgreSQL (`workers`) + K8s `SandboxClaim`/`Sandbox` | Extended with `runtime_class`, `runtime_version`, `runtime_mode` (`native`\|`holder`), `node_name`, `runtime_sandbox_id`, `hydrated_workspace_version`. |
| **WorkerPool** | K8s `SandboxWarmPool` + `SandboxTemplate` per `(runtime_class, harness_type, mode)` | K8s CRDs + Gateway `PoolRegistry` | Separate pools for `gvisor` (default), `kata-qemu` (opt-in), and `holder` (for memory restore). |
| **Snapshot Fidelity (`VOLUMES` / `ROOTFS` / `MEMORY`)** | `actors.fidelity` & `actor_snapshots.fidelity` (`volumes` \| `rootfs` \| `memory`) | PostgreSQL (`actor_snapshots`) + RustFS/S3 (node-local cache deferred) | Clarifies P0 MVP (`volumes`-equivalent) vs true `rootfs` (writable upper layer) vs `memory` (live process/VM RAM). |
| **Golden Snapshot** | Pre-baked immutable template snapshot (`golden_snapshots` table) | PostgreSQL + RustFS/S3 | Captures warmed `server.mjs` + harness module init before first user turn; eliminates cold Node.js boot. |
| **Router / Request-Driven Activation** | `gateway/sandbox.Manager` + `gateway/actor.Manager.ResumeForTurn` + `AfterTurn` + Leader `Reap` | 2 stateless Gateway replicas | Routes turn to warm worker (via claim adoption), restores from memory/golden/rootfs snapshot, or falls back cold. |
| **Node Runtime Control Plane** | **`ccs-runtime-agent`** (new K8s DaemonSet on sandbox nodes; APPROVED) | Host DaemonSet (Unix/mTLS API) | Executes `runsc checkpoint/restore`, QEMU QMP `stop/migrate/-incoming`, streams snapshots to/from RustFS/S3 via ephemeral staging, and configures Pod-netns 1:1 NAT. |

---

## 2. Runtime Abstraction & Selection

### 2.1 Supported Runtime Classes

| `runtime_class` | Isolation Mechanism | K8s `RuntimeClass` | Containerd Handler | Memory Snapshot Support | Intended Use |
|---|---|---|---|---|---|
| `gvisor` | User-space Linux kernel (Sentry, `systrap` platform) | `gvisor` | `runsc` (`io.containerd.runsc.v1`) | Yes (`runsc checkpoint` / `runsc restore`) | High-density multi-tenant agents, fast startup (~200ms), lowest memory overhead (~40–80MiB). |
| `kata-qemu` | Hardware-virtualized microVM (KVM + QEMU) | `kata-qemu` | `kata-qemu` (`io.containerd.kata-qemu.v2`) | Yes (QEMU QMP `migrate` / `-incoming`) | Strongest hardware kernel isolation, full Linux syscall compatibility (e.g., Docker/eBPF/unusual tools inside guest). |
| `runc` | Shared host kernel (Linux namespaces + seccomp) | *(empty / default)* | `runc` | No (`volumes` / `rootfs` fallback only) | Local `kind` dev and CI without KVM/`runsc`. Disabled by default in production (`-allow-runc=false`). |

### 2.2 Selection Granularity and Precedence

Runtime class and snapshot fidelity follow a strict, predictable precedence chain:

1. **Platform defaults** (gateway flags, per Decisions #1 & #6): `-default-runtime-class=gvisor` (`kata-qemu` is opt-in per Agent), `-default-fidelity=rootfs` (upgraded to `memory` once M2/M3 are verified), and `allow_fallback=true`.
2. **ActorTemplate (`agents` table)**: Each `Agent` defines:
   - `runtime_class` (`""` = inherit platform default, or `"gvisor"`, `"kata-qemu"`, `"runc"`).
   - `default_fidelity` (`""` = inherit platform default, or `"volumes"`, `"rootfs"`, `"memory"`).
   - `sandbox_config_json`: `{ "cpu_limit": "2", "memory_limit_mb": 2048, "idle_ttl_seconds": 120, "allow_fallback": true, "pool_override": "" }`.
3. **Session / Actor creation override (optional)**: `POST /v1/sessions` accepts optional `runtime_class` and `fidelity` fields. They are validated against:
   - Tenant/platform allowlist (e.g., `runc` rejected unless `-allow-runc=true`);
   - Available pools in `PoolRegistry` (reject `400 Bad Request` if requested class has no configured pool).
4. **Frozen on `Actor` at creation**: Once resolved, `actors.runtime_class`, `actors.fidelity`, and `actors.runtime_config_json` are written to the `actors` row.
   - **If an admin edits `agents.runtime_class` later**:
     - New sessions inherit the updated `runtime_class`.
     - Existing actors remain on their frozen `actors.runtime_class` by default. An explicit `PATCH /v1/sessions/{id}/actor` endpoint (**implemented & live-validated in M2** — see §6.4.2 and §8.1) allows tenant `owner`/`admin` or session `owner` to mutate an individual actor's `runtime_class`, `fidelity`, or `runtime_config` when no turn is active (rejecting active turns with `409 Conflict`, suspending any warm idle worker cleanly before mutating, invalidating prior `memory` snapshots when `runtime_class` changes so the next turn falls back to `rootfs`/`volumes` on the new runtime class, emitting an `actor.update` audit event, and making zero silent changes to unrelated actors or the parent `Agent`).

### 2.3 Mapping to `SandboxTemplate`, `SandboxWarmPool`, `RuntimeClass`, and Containerd

Because `SandboxWarmPool` members are homogeneous pre-warmed Pods and Agent Sandbox forbids overriding `runtimeClassName` or PVC templates at `SandboxClaim` time, **each `(runtime_class, harness_type, mode)` tuple maps to its own `SandboxTemplate` + `SandboxWarmPool`**:

```text
Agent (ActorTemplate)
  ├─ harness_type: "claude-agent-sdk"
  ├─ runtime_class: "gvisor" | "kata-qemu"
  └─ fidelity: "volumes" | "rootfs" | "memory"
         │
         ▼
Gateway PoolRegistry
  ├─ (gvisor,    claude-agent-sdk, native) ──► SandboxWarmPool: claude-sandbox-pool-gvisor
  │                                              └─ SandboxTemplate: claude-sandbox-template-gvisor (runtimeClassName: gvisor)
  ├─ (kata-qemu, claude-agent-sdk, native) ──► SandboxWarmPool: claude-sandbox-pool-kata
  │                                              └─ SandboxTemplate: claude-sandbox-template-kata   (runtimeClassName: kata-qemu)
  └─ (*,         *,                holder) ──► SandboxWarmPool: claude-sandbox-pool-holder
                                                 └─ SandboxTemplate: claude-sandbox-template-holder (netns/cgroup/emptyDir holder for memory restore)
```

> **Why a separate `holder` pool? (Approved — Decision #2)** (Detailed in Section 4.2 & 4.3.) Neither gVisor (`runsc restore`) nor QEMU (`-incoming`) can overwrite an already-running Sentry or QEMU process in-place inside a running native Pod without fighting kubelet PLEG (verified in M0-2). A pre-warmed **Holder Pod** gives `ccs-runtime-agent` an already-scheduled K8s Pod with IP, headless Service DNS, NetworkPolicy, cgroup quota, and `/workspace` + `/agent-home` `emptyDir` mounts in <100ms, into which `runsc restore` or `qemu-system-x86_64 -incoming` launches immediately. Untrusted agent code **never** executes in the holder container itself (it runs `sleep infinity` as UID 65534, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`).

Backwards compatibility: if `-worker-pools` is omitted, gateway synthesizes a single default pool entry from legacy `-pool` (`claude-sandbox-pool`) + `-default-runtime-class`, keeping existing dev and `kind` deployments working unchanged.

### 2.4 Runtime Version Pinning and `SandboxConfig` Metadata

Memory snapshots are binary state dumps tightly coupled to the runtime/hypervisor ABI. Every worker and every snapshot records a deterministic compatibility envelope:

```json
{
  "runtime_class": "gvisor",
  "runtime_version": "runsc-release-20261214.0+spec=1.2.1+platform=systrap+rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp",
  "arch": "amd64",
  "image_digest": "sha256:9f86d081...",
  "build_tag": "fnos-20261219100000",
  "cpu_model": "host",
  "vcpus": 2,
  "memory_mb": 2048,
  "machine_type": "",
  "guest_kernel_version": "",
  "sandbox_config_hash": "sha256:4a2b..."
}
```
*(The `+rootfs_mode=...` segment in gVisor's `runtime_version` pins the exact M2-0–selected rootfs/overlay mode—e.g. `overlay2-none-host-overlayfs-tmpfs-tmp`, `overlay2-all-self`, or `overlay2-root-self-tmpfs-tmp`—so changing the mode later cleanly invalidates incompatible memory snapshots and triggers fallback.)*

For `kata-qemu`, `runtime_version` pins the full QEMU/guest ABI tuple (reflecting M0-measured fnOS versions, Decision #5 fallback to `cpu=host`, and M3's deterministic PCI/migration/initrd layout):
```text
kata=3.14.0+qemu=9.1.2+machine=q35+kernel=<sha256[:12]>+initrd=<sha256[:12]>+cpu=host+mig=exec-zstd+pci=v1
```
*(Discovered live by `KataDriver.Probe` at startup from `/opt/kata/bin/kata-runtime --version`, `/opt/kata/bin/qemu-system-x86_64 --version`, SHA-256 hashes of `/opt/kata/share/kata-containers/vmlinuz.container` and `/run/ccs-runtime/kata-initrd.img`, effective `cpu=host`, selected migration mode `exec-zstd`\|`mapped-ram`, and fixed PCI layout revision `pci=v1`. Any binary/kernel/initrd/mode upgrade automatically bumps `runtime_version` and triggers safe fallback instead of crashing restore.)*

**How `runtime_version` is discovered**:
1. On startup (and on `/v1/runtime/info` probe), `ccs-runtime-agent` queries every registered driver (`GVisorDriver.Probe` and `KataDriver.Probe`) and merges `RuntimeVersions[class]` and `SupportsMemory[class]`. If Kata prerequisites (`/dev/kvm`, `/opt/kata/bin/qemu-system-x86_64`, guest kernel, `/run/ccs-runtime/kata-initrd.img`, or `/run/ccs-runtime/image-rootfs.ext4`) are absent, `KataDriver.Probe` degrades gracefully by advertising `SupportsMemory["kata-qemu"] = false` without affecting `gvisor`.
2. `ccs-runtime-agent` exposes `GET /v1/runtime/info` (and optionally patches Kubernetes Node annotations).
3. Gateway queries `NodeAgentClient.RuntimeInfo(ctx, nodeName)` (cached in-memory for 30s) when claiming a worker or checking restore compatibility.

### 2.5 Single-Node fnOS (16C / 30GiB) Worker Pool Sizing

Resource budget on fnOS (`192.168.0.112`, 16 vCPU, 30GiB RAM):

| Component | Replicas | RAM Request / Typical | RAM Limit | CPU Request | Notes |
|---|---|---|---|---|---|
| fnOS OS + k3s + CoreDNS + agent-sandbox-controller | 1 | ~2.0 GiB | — | ~1.0C | Host baseline |
| `ccs-postgres` | 1 | 256 MiB | 1 GiB | 250m | Control-plane DB |
| `rustfs` | 1 | 256 MiB | 1 GiB | 100m | S3 object store (local PVC) |
| `ccs-gateway` | 2 | 128 MiB (2×64Mi) | 1 GiB (2×512Mi) | 100m | Multi-replica control plane |
| `ccs-runtime-agent` | 1 (DaemonSet) | 128 MiB | 512 MiB | 100m | Node checkpoint/restore daemon |
| `claude-sandbox-pool-gvisor` (native) | 2 | ~0.5 GiB active / 2Gi req | 4 GiB each | 500m each | Idle `server.mjs` + Sentry ≈ 120–160MiB RSS each |
| `claude-sandbox-pool-kata` (native) | 1 | ~0.35 GiB RSS / 1Gi req | 4 GiB | 500m | Idle QEMU + guest kernel + `server.mjs` ≈ 250–350MiB RSS |
| `claude-sandbox-pool-holder` (for memory restore) | 2 | ~32 MiB RSS (2×16Mi) | 4 GiB (cgroup ceiling) | 100m each | Ultra-cheap standby; real RAM allocated only when restored |
| **Headroom for active bursts** | — | **~22+ GiB free** | — | **~11C free** | Supports 4–6 concurrent active turns (`-max-concurrent=4`); suspended actor count bounded by `20Gi` RustFS PVC (§4.4.4) |

> **Single-node fnOS scheduling (verified in M0)**: Node `fnos` is labeled `sandbox.gvisor=true` and `sandbox.microvm=true` with **no taint applied** (so `ccs-gateway`, `ccs-postgres`, and `rustfs` continue scheduling cleanly). The `kata-qemu` `RuntimeClass` retains its `sandbox.microvm=true:NoSchedule` toleration, which is harmless on untainted fnOS and keeps compatibility with tainted multi-node microVM pools.

---

## 3. Isolation Bring-Up (fnOS / k3s + Local KVM)

> **M0 & M1 Status (COMPLETE — 2026-12-19)**: Isolation bring-up, RuntimeClass smoke validation, dual WarmPools, NetworkPolicy verification, and real-LLM turns on both `gvisor` and `kata-qemu` passed on fnOS (`docs/agent-substrate-m0-probe-notes.md`, `docs/agent-substrate-m1-validation-notes.md`). This section records the exact verified installation configuration and M1 fnOS host fixes.

### 3.1 Verified k3s containerd 2.3.7 Config Schema & Template (M0-1)

fnOS runs k3s `v1.37.3+k3s1` with **containerd `2.3.7-k3s1`**. M0-1 verified the generated `/vol2/rancher/k3s/agent/etc/containerd/config.toml` layout:
- Schema: **`version = 3`**, `imports = ["/vol2/rancher/k3s/agent/etc/containerd/config-v3.toml.d/*.toml"]`.
- CRI runtime plugin path: **`[plugins.'io.containerd.cri.v1.runtime']`** (NOT legacy v2 `io.containerd.grpc.v1.cri`).
- Template resolution: k3s `v1.37.3+k3s1` (`pkg/agent/containerd/config.go`) checks **`/vol2/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl`** first, then `config.toml.tmpl`, and supports `{{ template "base" . }}`.
- Installer discipline: `install-gvisor.sh` and `install-kata.sh` write marker-delimited blocks into `/vol2/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl` using `{{ template "base" . }}` and store pre-edit backups on root ext4 under **`/var/backups/ccs-containerd/<timestamp>-{gvisor,kata}/`**.
- **`crictl` on fnOS**: Because the k3s data dir is `/vol2/rancher/k3s` (not `/var/lib/rancher/k3s`), all `k3s crictl` commands MUST pass **`K3S_DATA_DIR=/vol2/rancher/k3s`**.
- **fnOS `trimacl` rule & containerd snapshotter rootfs permissions (CRITICAL M1 finding)**:
  - Any new directory created under `/vol2` (such as `/vol2/rancher/k3s/agent/etc/containerd`) MUST be created with an explicit mode (`mkdir -m 755` or `mkdir -m 700` + `chmod`), never plain `mkdir -p`, or children inherit mode `000` (see `docs/fnos-deployment.md` §4.1). All runtime binaries (`runsc`, `gvisor-bin/`, `/opt/kata`) are installed on the root ext4 filesystem (`/usr/local/bin`, `/opt/kata`), NOT on `/vol2`.
  - **M1 finding**: containerd's overlayfs snapshotter directories under `/vol2/rancher/k3s/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots` inherited mode `0700` from `/vol2/rancher/k3s`, causing container rootfs `/` to mount as `0700`. While `runc` tolerated this, non-root (UID 1000) containers failed to start under gVisor (`Permission denied` searching `/`) and Kata (`the file /usr/local/bin/entrypoint.sh was not found`). `deploy/fnos/deploy-platform.sh` now normalizes `$DATA_DIR/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots` and all `snapshots/*/fs` directories to `0755` (so new snapshots inherit `0755`), and `deploy/fnos/validate-runtimes.sh` asserts `0755`.

### 3.2 gVisor (`runsc`) Bring-Up

#### 3.2.1 Offline Asset Packaging (`deploy/fnos/build-assets.sh`)
> **M0 correction**: The legacy GCS per-binary URL (`storage.googleapis.com/gvisor/releases/release/...`) returns HTTP 404 for current releases. gVisor now distributes a GitHub release tarball (`gvisor-x86_64.tar.bz2` + `SHA512SUMS`) containing `runsc`, `containerd-shim-runsc-v1`, AND a `gvisor-bin/` directory of sidecar helpers (`gvisor_sentry`, `runsc-gofer`, `checkpointgofer`, etc.).

Verified installed version on fnOS: **`release-20261214.0`** (OCI spec `1.2.1`):
```bash
GVISOR_VERSION="${GVISOR_VERSION:-release-20261214.0}"
URL="https://github.com/google/gvisor/releases/download/${GVISOR_VERSION}"
curl -fLO "${URL}/gvisor-x86_64.tar.bz2"
curl -fLO "${URL}/SHA512SUMS"
grep 'gvisor-x86_64.tar.bz2' SHA512SUMS | sha512sum -c -
```

#### 3.2.2 Installation on fnOS (`deploy/fnos/install-gvisor.sh`)
1. Extract tarball and install binaries + sidecar directory on root ext4 (`gvisor-bin/` MUST sit next to `runsc`, or be referenced via `GVISOR_SIDECAR_BINARIES_DIR`):
   ```bash
   tar -xjf gvisor-x86_64.tar.bz2 -C /tmp/gvisor-unpack
   install -m 0755 /tmp/gvisor-unpack/runsc /usr/local/bin/runsc
   install -m 0755 /tmp/gvisor-unpack/containerd-shim-runsc-v1 /usr/local/bin/containerd-shim-runsc-v1
   install -d -m 0755 /usr/local/bin/gvisor-bin
   install -m 0755 /tmp/gvisor-unpack/gvisor-bin/* /usr/local/bin/gvisor-bin/
   ```
2. Verified `/etc/containerd/runsc.toml` (**updated in M1**):
   ```toml
   log_path = "/var/log/runsc/%ID%/shim.log"
   log_level = "warning"

   [runsc_config]
     platform = "systrap"
     network = "sandbox"
     directfs = "true"
     overlay2 = "none"
   ```
   > **CRITICAL M1/M2 fnOS finding (`overlay2` `mkdir` `EOPNOTSUPP`)**: Under `runsc release-20261214.0` with containerd's overlayfs rootfs on fnOS, **every `overlay2` medium (`all`/`root` × `self`/`memory`/`dir`) returned `EOPNOTSUPP` on `mkdir`**, breaking the Claude harness when creating `/tmp/claude-1000` (`ENOTSUP`). Because containerd's overlayfs rootfs is already writable, native gVisor Pods MUST use `overlay2 = "none"` (`directfs = "true"`), and `deploy/fnos/validate-runtimes.sh` explicitly asserts `mkdir` under `/tmp`. M2-0 preflight confirmed the same behavior and locked Holder-Pod gVisor memory sandboxes onto **Candidate 1 (`overlay2=none` + host ext4 `overlayfs` `upperdir` + OCI `tmpfs` `/tmp`)** (§4.2.2).
3. Register runtime handler in `/vol2/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl` (marker-delimited block after `{{ template "base" . }}`):
   ```toml
   [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runsc]
     runtime_type = "io.containerd.runsc.v1"
     [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runsc.options]
       TypeUrl = "io.containerd.runsc.v1.options"
       ConfigPath = "/etc/containerd/runsc.toml"
   ```
4. Restart k3s (`sudo systemctl restart k3s`), label node (`kubectl label node <node> sandbox.gvisor=true --overwrite`, no taint), and apply `k8s/runtimeclass-gvisor.yaml`:
   ```yaml
   apiVersion: node.k8s.io/v1
   kind: RuntimeClass
   metadata:
     name: gvisor
   handler: runsc
   scheduling:
     nodeSelector:
       sandbox.gvisor: "true"
   ```

#### 3.2.3 gVisor Validation Commands (PASS in M0)
```bash
# 1. Verify binary & containerd registration (note K3S_DATA_DIR on fnOS)
runsc --version
sudo K3S_DATA_DIR=/vol2/rancher/k3s k3s crictl info | jq '.config.containerd.runtimes.runsc'

# 2. Smoke Pod verification (or run ./deploy/fnos/validate-runtimes.sh)
kubectl run gvisor-smoke --rm -i --restart=Never \
  --image=busybox:1.38 \
  --overrides='{"apiVersion":"v1","spec":{"runtimeClassName":"gvisor"}}' \
  -- sh -c 'uname -a; cat /proc/version; dmesg | head -n 5; nslookup ccs-gateway.default.svc.cluster.local'
```
**M0 Verified Signatures**:
- `runsc --version` → `runsc version release-20261214.0`, `spec: 1.2.1`.
- Pod `uname -r` = `4.19.0-gvisor` (vs host `6.18.18.c1186-trim`).
- `dmesg` contains `Starting gVisor...`; host shows `runsc` process.
- DNS lookup of `ccs-gateway.default.svc.cluster.local` resolves cleanly (`10.43.45.29`), and `mkdir` under `/tmp` succeeds (asserted by `deploy/fnos/validate-runtimes.sh` since M1).

### 3.3 Kata Containers + QEMU (`kata-qemu`) Bring-Up

#### 3.3.1 Offline Asset Packaging (`deploy/fnos/build-assets.sh`)
Use the official `kata-static` release tarball (bundles `kata-runtime 3.14.0`, `containerd-shim-kata-v2`, Kata-patched `QEMU 9.1.2 (kata-static)`, `virtiofsd 1.13.0`, guest kernel `6.12.13` `vmlinuz.container`, and `kata-containers-initrd.img`):
```bash
KATA_VERSION="${KATA_VERSION:-3.14.0}"
# Verified M0 sha256: 3ec3a62f29042ac0d72f9f28625e053e6dc9f1fe59e31ff6d9437c579821fd19
curl -fLO "https://github.com/kata-containers/kata-containers/releases/download/${KATA_VERSION}/kata-static-${KATA_VERSION}-amd64.tar.xz"
```

#### 3.3.2 Installation on fnOS (`deploy/fnos/install-kata.sh`)
1. **Host kernel modules prerequisite (CRITICAL M0 finding)**:
   - Verify `/dev/kvm` exists and hardware virtualization is enabled (`grep -cE '(vmx|svm)' /proc/cpuinfo` → 16 on fnOS).
   - **Critical fnOS requirement — `xfrm_user`**: Kata 3.14.0's vendored `vishvananda/netlink` creates `NETLINK_XFRM` sockets when opening a netlink handle inside a fresh Pod netns. On fnOS, `CONFIG_XFRM_USER=m` is NOT autoloaded; without `xfrm_user`, every Kata sandbox fails at shim Create with `protocol not supported` (`EPROTONOSUPPORT`).
   - Load and persist all required modules in **`/etc/modules-load.d/kata.conf`**:
     ```text
     kvm
     kvm_amd   # or kvm_intel on Intel hosts
     vhost_vsock
     vhost_net
     tun
     xfrm_user
     ```
     Run `modprobe` for each immediately during install (`install-kata.sh`) and assert `lsmod | grep -q xfrm_user` in `deploy-platform.sh` / `validate-runtimes.sh`.
2. Extract `kata-static` to `/opt/kata` (root ext4) and symlink shims into `/usr/local/bin` (on k3s `$PATH`):
   ```bash
   tar -xJf "kata-static-${KATA_VERSION}-amd64.tar.xz" -C /
   ln -sf /opt/kata/bin/containerd-shim-kata-v2 /usr/local/bin/containerd-shim-kata-v2
   ln -sf /opt/kata/bin/containerd-shim-kata-v2 /usr/local/bin/containerd-shim-kata-qemu-v2
   ln -sf /opt/kata/bin/kata-runtime /usr/local/bin/kata-runtime
   ```
3. Create `/etc/kata-containers/configuration-qemu.toml` from `/opt/kata/share/defaults/kata-containers/configuration-qemu.toml` with explicit overrides:
   ```toml
   [hypervisor.qemu]
     path = "/opt/kata/bin/qemu-system-x86_64"
     kernel = "/opt/kata/share/kata-containers/vmlinuz.container"
     initrd = "/opt/kata/share/kata-containers/kata-containers-initrd.img"
     machine_type = "q35"
     default_vcpus = 2
     default_maxvcpus = 4
     default_memory = 1024
     # Note (M0-3): Kata 3.14 config has no `cpu_model` key (only `cpu_features`)
     # and launches `-cpu host,pmu=off`; effective CPU model is `host` (Decision #5).
     shared_fs = "virtio-fs"
     virtio_fs_daemon = "/opt/kata/libexec/virtiofsd"
     virtio_fs_cache = "auto"
     enable_annotations = ["enable_iommu", "virtio_fs_extra_args", "default_memory", "default_vcpus"]
     # Verified M0 QMP socket path for native Kata Pods: /run/vc/vm/<sandbox-id>/qmp.sock
   [runtime]
     sandbox_cgroup_only = true
   ```
4. Register `kata-qemu` handler in `/vol2/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl`:
   ```toml
   [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.kata-qemu]
     runtime_type = "io.containerd.kata-qemu.v2"
     privileged_without_host_devices = true
     pod_annotations = ["io.katacontainers.*"]
     [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.kata-qemu.options]
       ConfigPath = "/etc/kata-containers/configuration-qemu.toml"
   ```
5. Restart k3s, run `kata-runtime --config /etc/kata-containers/configuration-qemu.toml check`, label node (`kubectl label node <node> sandbox.microvm=true --overwrite`, no taint on single-node fnOS), and apply `k8s/microvm/runtimeclass-kata-qemu.yaml` (retaining its `sandbox.microvm=true:NoSchedule` toleration for multi-node pool compatibility).

#### 3.3.3 Kata + QEMU Validation Commands (PASS in M0)
```bash
# 1. Host & containerd checks
/opt/kata/bin/kata-runtime --config /etc/kata-containers/configuration-qemu.toml check
sudo K3S_DATA_DIR=/vol2/rancher/k3s k3s crictl info | jq '.config.containerd.runtimes["kata-qemu"]'

# 2. Full dual-runtime validation script (passed in 8.5s on fnOS)
./deploy/fnos/validate-runtimes.sh
```
**M0 Verified Signatures**:
- Pod `uname -r` = `6.12.13` (Kata guest kernel, vs host `6.18.18.c1186-trim`).
- `/dev/kvm` absent inside guest (`KVM_ABSENT`); DNS resolves `ccs-gateway.default.svc.cluster.local`.
- Host `ps aux | grep qemu-system-x86_64` shows one QEMU process per running `kata-qemu` Pod.

### 3.4 Resource Overhead Expectations (Single-Node fnOS 16C / 30GiB, 20Gi RustFS PVC)

| Metric | `runc` (dev baseline) | `gvisor` (`systrap`) | `kata-qemu` (KVM + QEMU) |
|---|---|---|---|
| **Cold Pod Boot (image cached)** | ~0.5–1.0s | ~0.7–1.5s | ~1.5–3.0s |
| **WarmPool Claim Latency** | ~80–150ms | ~80–150ms | ~80–150ms |
| **Idle Pod Memory Overhead (w/ `server.mjs`)** | ~65–90 MiB | ~120–170 MiB (+50–80 MiB Sentry) | ~260–380 MiB (+180–250 MiB guest kernel + QEMU) |
| **CPU / Syscall Overhead** | 1.0× | 1.1–1.5× compute; 2–5× heavy syscall/stat (`npm install`, `git status` on large repos) | ~1.05× compute; virtio-fs metadata overhead on huge small-file trees |
| **Est. Max Idle Resident Pods on 30GiB fnOS** | ~80+ | ~40–60 | ~15–25 |
| **Est. Suspended Memory-Fidelity Actors (`20Gi` RustFS PVC, `keep=1`)** | N/A | ~50–80 (~120–180 MiB compressed each within ~10GiB snapshot budget) | ~25–45 (~200–350 MiB compressed each within ~10GiB snapshot budget) |

### 3.5 NetworkPolicy and Egress Implications

1. **Where NetworkPolicy is enforced**: k3s's built-in kube-router network policy controller attaches iptables/nftables rules on the **host-side veth** of every Pod network namespace. Because BOTH gVisor (netstack connected to the Pod's veth via AF_PACKET/XDP) and Kata+QEMU (virtio-net bridged/tc-redirected to the Pod's veth) transmit all Pod traffic through that same Pod veth, **Kubernetes `NetworkPolicy` applies uniformly to `runc`, `gvisor`, `kata-qemu`, and `holder` Pods**.
2. **Required `SandboxTemplate` NetworkPolicy tightening**:
   - Add **`100.64.0.0/10`** (CGNAT / Tailscale on fnOS, `100.100.100.100`) to `egress.ipBlock.except` in `k8s/claude-sandbox-template*.yaml`! Currently `claude-sandbox-template.yaml` omits `100.64.0.0/10`.
   - Keep explicit ingress allow for `ccs-gateway:8888` and `sandbox-router:8888`.
   - Keep explicit egress allow ONLY for `kube-dns:53` (UDP/TCP), `ccs-gateway:8080` (workspace CAS sync), `ccs-gateway:18080` (LLM proxy), and public internet (minus RFC1918 + `169.254.0.0/16` + `100.64.0.0/10`).
   - **Isolation of `ccs-runtime-agent`**: `ccs-runtime-agent` listens on a dedicated host/node port (e.g., `:9443` with mTLS client-cert auth or shared HMAC token) on the node IP / cluster Service; because sandbox egress explicitly blocks `10.0.0.0/8`, `172.16.0.0/12`, and `192.168.0.0/16` (the node IP range), **sandboxed workloads cannot reach `ccs-runtime-agent`, `ccs-postgres`, or `rustfs`**.
3. **DNS & MTU caveats**:
   - Keep `dnsConfig.options: [{name: ndots, value: "4"}]` on all `SandboxTemplate`s (gVisor netstack and Kata guest both inherit the containerd-generated `resolv.conf` from `/etc/resolv.conf.k3s`).
   - M1 live validation (`deploy/fnos/validate-runtimes.sh` + real DeepSeek LLM turns) verified cluster DNS, `100.64.0.0/10` + internal service (`ccs-postgres:5432`, `rustfs:9000`, `ccs-runtime-agent:9443`, node IP `:6443`) egress blocks, and external HTTPS/TLS to `api.deepseek.com:443` on both `gvisor` and `kata-qemu` (note: kube-router programs new Pod NetworkPolicy rules asynchronously, taking ~1–3s after Pod start).

---

## 4. Snapshot Fidelity Design (Core)

### 4.1 Fidelity Levels and Capture Matrix

> **Terminology reconciliation with P0 MVP**: In `0011_actors.sql`, P0 labeled workspace CAS + `/agent-home` tarball as `fidelity='rootfs'`. To match Google Agent Substrate cleanly while remaining backwards-compatible with existing DB rows:
> - `volumes`: Captures ONLY `/workspace` (via Workspace CAS) + `/agent-home` (tarball). Container rootfs resets on every suspend.
> - `rootfs`: Captures `/workspace` (via Workspace CAS) + `/agent-home` + **writable container rootfs upper-layer diff** (e.g., packages installed via `apt`/`npm -g`/`pip`, `/tmp`, `/var`, `/etc` changes survive suspend; processes restart fresh). Existing P0 actors with `fidelity='rootfs'` and no rootfs-upper artifact gracefully hydrate `/workspace` + `/agent-home` with zero migration breakage.
> - `memory`: Captures **live process memory, open FDs, pipes, background shells/dev servers, kernel/VM state, writable rootfs, and `/agent-home`** — while `/workspace` remains authoritative in Workspace CAS and is reconciled on resume.

| State Dimension | `volumes` | `rootfs` | `memory` (`gvisor`) | `memory` (`kata-qemu`) |
|---|---|---|---|---|
| `/workspace` files | Workspace CAS (manifest + blobs) | Workspace CAS (manifest + blobs) | Workspace CAS (reconciled on resume; fast-path skip if version unchanged) | Workspace CAS (reconciled on memory restore into fresh `/dev/vdc` sparse ext4; warm reuse skips if version unchanged) |
| `/agent-home` (Claude SDK native sessions, caches) | Per-session tarball (`snapshots`) | Per-session tarball (`snapshots`) | Included in memory bundle (`fs/agent-home.tar.zst`) + fallback tarball on commit | Included in memory bundle (`fs/overlay-home.ext4.zst` `/agent-home` dir) + fallback tarball on commit |
| Container writable rootfs (`/tmp`, `/usr/local`, `apt`/`pip` installs) | Discarded on suspend | Captured (`fs/rootfs-upper.tar.zst` via host overlayfs upperdir or guest ext4 `upper/`) & applied on resume | **M2-0/M2 verified (`overlay2=none` + host ext4 `overlayfs` + OCI `tmpfs` `/tmp`)**: `/tmp` captured inside `checkpoint.img`/`pages.img` AND rootfs changes/whiteouts/opaque dirs captured in `fs/rootfs-upper.tar.zst` from host `upperdir` | `/tmp` captured inside guest RAM `tmpfs` (`qemu/vm-state.zst`), writable rootfs overlay + `/agent-home` in sparse `fs/overlay-home.ext4.zst`, AND rootfs diff extracted as `fs/rootfs-upper.tar.zst` (whiteouts/opaque preserved) for `rootfs` fallback |
| Live processes (`server.mjs`, V8 JIT heap, background REPLs/daemons, env) | Restarted fresh | Restarted fresh | Preserved (`gvisor/checkpoint.img` + `pages.img`) | Preserved (`qemu/vm-state.zst` RAM + vCPU + device state) |
| Open TCP connections | Closed | Closed | Quiesced before save (`POST /v1/runtime/quiesce` + `Connection: close`); listening `:8888` preserved | Quiesced before save (`POST /v1/runtime/quiesce` + `Connection: close`); listening `:8888` preserved |
| Runtime version portability | Cross-version & cross-runtime | Cross-version & cross-runtime (same base image) | **Pinned** to exact `runsc` version + platform + `rootfs_mode` (`release-20261214.0`, `systrap`, `overlay2-none-host-overlayfs-tmpfs-tmp`) | **Pinned** to exact Kata + QEMU + machine (`q35`) + kernel + initrd + effective CPU model (`host`) + `mig` + `pci=v1` + `hardware_profile` |
| Fallback on mismatch/error | Cold start | `volumes` → Cold | `rootfs` → `volumes` → Cold | `rootfs` → `volumes` → Cold |

---

### 4.2 gVisor (`runsc`) Checkpoint & Restore Design

#### 4.2.1 Architectural Reality in Kubernetes (Why Holder-Pod WarmPool Is Needed)
In Kubernetes with `containerd-shim-runsc-v1`, **one gVisor Sentry process owns the entire Pod sandbox** (started by the `pause` container; app containers run inside that Sentry). `runsc restore` always boots a **new** Sentry process from the checkpoint image — it cannot overwrite an already-running Sentry in-place.

Therefore, gVisor operates in two clean modes managed by `ccs-runtime-agent`:

1. **Native Pod Mode (`volumes`, `rootfs`, fresh cold boot, and warm-worker reuse)**:
   - Claimed from `claude-sandbox-pool-gvisor` (`runtimeClassName: gvisor`).
   - 100% native Kubernetes Pod (`kubectl exec/logs`, probes, cgroups).
   - **Checkpointing a native gVisor Pod (verified in M0-2)**: `containerd-shim-runsc-v1` exposes its `runsc` state root at **`/run/containerd/runsc/k8s.io`** (NOT under `/run/k3s/containerd`), while OCI bundles live at `/run/k3s/containerd/io.containerd.runtime.v2.task/k8s.io/<container-id>`. M0-2 verified `runsc --root=/run/containerd/runsc/k8s.io checkpoint --leave-running` succeeds on a live Pod, but restoring still requires a new sandbox/bundle (containerd/kubelet cannot restore in place). Therefore, `fidelity=memory` actors boot on **Holder Pods from Turn 1** (confirmed below).
2. **Holder-Pod Mode (`memory` Turn-1 boot, `memory` resume, and golden snapshot resume — APPROVED per Decision #2)**:
   - Claimed from `claude-sandbox-pool-holder` (lightweight pre-warmed Pod running `sleep infinity` as UID 65534 with the **exact same** `NetworkPolicy`, headless `Service`, `emptyDir` `/workspace` & `/agent-home`, and cgroup `limits.memory: 4Gi`).
   - `ccs-runtime-agent` on the Holder Pod's node runs `runsc --root=/run/ccs-runsc ...` joining:
     - the Holder Pod's **cgroup slice**: the agent derives the live Holder Pod's `kubepods.slice/.../kubepods-<qos>-pod<uid>.slice` directory from `/proc/<holder-pid>/cgroup` and writes OCI `linux.cgroupsPath` as the absolute cgroupfs path `/kubepods.slice/kubepods-<qos>.slice/kubepods-<qos>-pod<uid>.slice/ccs-sandbox-<sandbox-id>` (runsc resolves leading-`/` cgroupsPath from the cgroup2 mount root; the agent container has no systemd/DBus, so systemd colon notation is not used). This creates a per-sandbox `ccs-sandbox-<sandbox-id>` cgroup **under the Holder Pod slice** (never under the `ccs-runtime-agent` Pod cgroup), with `memory.max` from `sandbox_config.memory_limit_mb` and `cpu.max` from `sandbox_config.cpu_limit`; the Holder Pod slice's own limits (e.g. `memory.max=4Gi`) remain the outer kernel-enforced boundary. `Destroy`/reconciliation remove the child cgroup;
     - the Holder Pod's **network namespace** (with `lo` UP + 1:1 fixed-IP NAT, see §4.2.3; the sandbox netns is kept alive by the `runsc-sandbox` process and its `/run/netns/ccs-<short>` bind mount is repaired on agent restart);
     - the Holder Pod's **`/workspace` and `/agent-home` emptyDir host paths** (`/vol2/rancher/k3s/agent/kubelet/pods/<pod-uid>/volumes/kubernetes.io~empty-dir/...` on fnOS).
   - Because the Holder Pod is already scheduled with an active headless Service endpoint and NetworkPolicy, `runsc restore` itself completes in ~150–450ms (plus RustFS/S3 fetch & zstd decompress, totaling ~1–2s P95 without a node-local cache; see §7.4), and `:8888` is immediately reachable at `http://<sandbox>.default.svc.cluster.local:8888`.
   - When the Holder Pod is deleted (`SandboxClaim` released), `ccs-runtime-agent` (via K8s Pod watch + explicit `Destroy` RPC) kills and deletes the `runsc` sandbox under `/run/ccs-runsc`.
   - **Security invariant**: Untrusted agent code NEVER executes inside the holder container; the holder container is immutable (`readOnlyRootFilesystem: true`) and isolated from `runsc`'s Sentry rootfs.

#### 4.2.2 Exact `runsc` Checkpoint & Restore Mechanics & M2-0 Preflight Result (`release-20261214.0` — COMPLETE)

> **M2-0 Preflight Outcome (COMPLETE — 2026-12-19)**: M1 found that `runsc release-20261214.0` with any `overlay2` medium (`all`/`root` × `self`/`memory`/`dir`) returned `EOPNOTSUPP` on `mkdir`, breaking `/tmp/claude-1000`. The M2-0 preflight on fnOS (`docs/agent-substrate-m2-preflight-notes.md`) verified and selected **Candidate 1 (`overlay2=none` + host ext4 `overlayfs` + OCI `tmpfs` `/tmp`, `rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp`)**, which is now implemented and hardened in `cmd/runtime-agent/driver_gvisor.go`.

**M2-0 Preflight Probe Procedure (Completed on fnOS; Candidate 1 Selected)**:
Test the **real `claude-code-sandbox` image** (Node.js `server.mjs` + UID 1000 + Claude harness workload) across the three viable `runsc` rootfs modes on fnOS, using a configured netns (`lo` UP + fixed-IP `169.254.200.2/30`), `/agent-home`, and `/workspace` bind mounts:
1. **Candidate 1 (Recommended primary target — `overlay2=none` + host ext4 `overlayfs` + OCI `tmpfs` `/tmp`)**:
   - Mount a standard Linux `overlayfs` on root ext4 (`lowerdir=<unpacked image rootfs>`, `upperdir=/run/ccs-work/<id>/upper`, `workdir=/run/ccs-work/<id>/work`, `merged=/run/ccs-work/<id>/rootfs`, mode `0755`).
   - Add an OCI `tmpfs` mount at `/tmp` (`mode=1777`, `size=256m`) in `config.json` so `/tmp/claude-1000` (and any unlinked temp FDs) live in Sentry-native memory-checkpointable `tmpfs`, never hitting `overlay2` or host `trimacl`.
   - Launch `runsc --root=/run/ccs-runsc --platform=systrap --network=sandbox --directfs=true --overlay2=none`.
   - On checkpoint: stop Sentry via `runsc checkpoint --image-path=<staging>/gvisor --compression=none <id>`, then archive host `upperdir` directly to `fs/rootfs-upper.tar.zst` (`tar --xattrs --xattrs-include=* --acls --numeric-owner -cf - -C /run/ccs-work/<id>/upper . | zstd -1`) and `/agent-home` to `fs/agent-home.tar.zst`.
   - **Whiteout/opaque encoding (verified on fnOS kernel 6.18 overlayfs)**: deletions in the upperdir are **char-device 0:0 entries at the deleted target name** (e.g. `upper/a.txt`, `upper/deldir` as `c 0,0`), not `.wh.*`; opaque directories carry the `trusted.overlay.opaque=y` xattr. GNU tar captures both only with `--xattrs --xattrs-include=* --acls` (plain `--xattrs` silently drops `trusted.overlay.*`). The archive preserves raw whiteout/opaque markers; `driver_gvisor.go` also accepts legacy `.wh.<name>` / `.wh..wh..opq` markers when interpreting diffs.
   - On restore: extract `fs/rootfs-upper.tar.zst` into a fresh `/run/ccs-work/<new-id>/upper` with the same `--xattrs --xattrs-include=* --acls` flags (preserving char-dev whiteouts and opaque xattrs), mount host `overlayfs` at `<new-id>/rootfs`, extract `fs/agent-home.tar.zst`, and run `runsc --overlay2=none --directfs=true restore --image-path=<new-work>/gvisor --bundle=<new-work>/bundle --detach <new-id>`.
2. **Candidate 2 (`overlay2=all:self` on Holder ext4 bundle — and comparison against containerd `/vol2` overlayfs rootfs)**:
   - Tests whether M1's `mkdir` `EOPNOTSUPP` was triggered only by `/vol2` `trimacl` / stacked containerd overlayfs or is inherent to `release-20261214.0`'s `overlay2` implementation even on plain ext4.
   - If passing, writable upper is embedded in `checkpoint.img`/`pages.img`, and `runsc tar rootfs-upper` captures `fs/rootfs-upper.tar.zst` for cross-version `rootfs` fallback.
3. **Candidate 3 (`overlay2=root:self` + OCI `tmpfs` `/tmp`)**:
   - Tests isolating `/tmp` onto Sentry `tmpfs` while using `overlay2=root:self` for the rest of `/`; MUST verify `mkdir` both in `/tmp/claude-1000` AND outside `/tmp` (e.g., `/var/tmp/m2-probe-dir` and `/opt/test-dir`, since agents install packages/tools into rootfs directories too).

**M2-0 Required Assertions (All 6 Must Pass for a Candidate to Qualify)**:
1. `mkdir -p /tmp/claude-1000` AND `mkdir -p /var/tmp/m2-probe-dir` AND writing files in both succeed as UID 1000 with exit `0` (no `EOPNOTSUPP`).
2. `POST /v1/runtime/quiesce` (or clean idle connection close) + `runsc checkpoint` succeeds (`rc=0`).
3. After `runsc restore` into a fresh netns/bundle, `server.mjs` (`:8888`), a detached background listener process, and in-memory state survive with the same PID and accept new HTTP requests.
4. Both `/tmp/claude-1000/...` and `/var/tmp/m2-probe-dir/...` survive `runsc restore`.
5. `/agent-home` marker survives restore; `/workspace` can be updated externally via CAS hydration without corrupting restored processes.
6. Extracting `fs/rootfs-upper.tar.zst` into a fresh native/holder container preserves `/var/tmp/m2-probe-dir/...`, proving `memory → rootfs → volumes → cold` fallback works cleanly.

**Deterministic M2-0 Decision Rule**:
- **Choose Candidate 1 (`overlay2=none` + host ext4 `overlayfs` + OCI `tmpfs` `/tmp`)** if all 6 assertions PASS. It matches native Pods' `overlay2=none` flag, avoids `overlay2` `EOPNOTSUPP`, keeps `/tmp` fast & Sentry-checkpointable, and unifies `fs/rootfs-upper.tar.zst` capture from host `upperdir` without `runsc tar rootfs-upper` or `fscheckpoint`.
- **Else choose Candidate 2 (`overlay2=all:self` on ext4 Holder bundle)** if Candidate 1 fails checkpoint/restore (e.g., due to gofer/directfs open-FD constraints outside `/tmp`) AND Candidate 2 passes all 6 assertions.
- **Else choose Candidate 3 (`overlay2=root:self` + OCI `tmpfs` `/tmp`)** if it passes all 6 assertions.
- **If ALL three fail** on `release-20261214.0`: pause M2 implementation and escalate with the M2-0 probe log (remediation: test a newer/alternate `runsc` release where `overlay2` `mkdir` is fixed).
- Record the probe results in `docs/agent-substrate-m2-preflight-notes.md` and encode the winning mode into `runtime_version` (`+rootfs_mode=...`) so `driver_gvisor.go` and compatibility checks are 100% locked to the verified mode.

**Step-by-Step Checkpoint & Restore Mechanics (Verified `release-20261214.0` Flags)**:
1. **Quiesce before save**:
   - `ccs-runtime-agent` sends `POST http://<pod-ip>:8888/v1/runtime/quiesce` (timeout 3s).
   - `server.mjs` rejects new `/v1/turns` with `503`, calls `server.closeIdleConnections()`, flushes any buffered writes, ensures `activeTurn === null`, and returns `200 OK` (with `Connection: close` so the quiesce TCP socket itself closes cleanly).
   - Wait 20ms for FIN/ACK teardown so zero connected client TCP sockets remain open.
2. **Checkpoint command (M0-verified flags)**:
   - Actual `runsc release-20261214.0` checkpoint flags: `-image-path`, `-compression none|flate-best-speed`, `-direct`, `-leave-running`, `-fs-checkpoint-paths`, `-state-engine wire|graph`. Restore flags: `-image-path`, `-bundle`, `-detach`, `-fs-restore-image-path`, `-direct-io auto|on|off`, `-pid-file`.
   - **Important M0 flag corrections**: There are **NO** `--save-fs` or `--with-rootfs` flags on this release, `-save-restore-netstack` is **deprecated (no-op)**, and `runsc fscheckpoint` returned `no checkpointable filesystems` on `overlay2=all:self` (do NOT rely on `fscheckpoint`).
   ```bash
   runsc --root="/run/ccs-runsc" \
     checkpoint \
     --image-path="<staging-dir>/gvisor" \
     --compression=none \
     "<sandbox-container-id>"
   ```
   *(Pass `--compression=none` to `runsc`, stream-compress externally with multi-threaded `zstd -1` to RustFS/S3, then delete `<staging-dir>`.)*
   - **Captured gVisor artifacts**:
     - `gvisor/checkpoint.img`, `gvisor/pages.img`, `gvisor/pages_meta.img` — Sentry kernel state, process tree, memory pages (plus `/tmp` `tmpfs` under Candidate 1/3, or full overlay upper under Candidate 2).
     - `fs/rootfs-upper.tar.zst` — Writable rootfs upper layer: archived directly from host ext4 `upperdir` under Candidate 1 (required for both `memory` restore AND `rootfs` fallback), preserving char-dev 0:0 whiteouts and `trusted.overlay.*` opaque xattrs via `--xattrs --xattrs-include=* --acls --numeric-owner`, or extracted via `runsc --root=/run/ccs-runsc tar rootfs-upper` under Candidate 2/3 for cross-version `rootfs` fallback. For `memory → rootfs` fallback (`ApplyRootfsDiff` into a native Pod rootfs), whiteouts are interpreted (delete targets), opaque directories prune lower children not present in the upper snapshot, nested whiteouts are handled, overlay-internal xattrs are stripped, and `.wh.*` artifacts are never left behind.
     - `fs/agent-home.tar.zst` — Snapshot of `/agent-home` emptyDir captured atomically after checkpoint stops the container.
3. **Restore command**:
   - Stream & decompress `gvisor/*.zst` into an ephemeral per-restore work dir `/run/ccs-work/<new-sandbox-id>/gvisor`, extract `fs/agent-home.tar.zst` into the Holder Pod's `/agent-home` emptyDir, and (under Candidate 1) extract `fs/rootfs-upper.tar.zst` into `/run/ccs-work/<new-sandbox-id>/upper` (with `--xattrs --xattrs-include=* --acls --numeric-owner`) and mount host `overlayfs` at `/run/ccs-work/<new-sandbox-id>/rootfs`.
   - Configure Holder Pod netns (`lo` UP + fixed-IP `169.254.200.2/30` 1:1 NAT, see §4.2.3) and generate OCI `config.json` pointing to that netns, the per-sandbox Holder-slice `linux.cgroupsPath`, `/tmp` `tmpfs` (Candidate 1/3), and `/workspace` + `/agent-home` bind mounts.
   - Invoke `runsc restore` with the **exact M2-0 winning `--overlay2` flag** (`none` for Candidate 1, `all:self` for Candidate 2, or `root:self` for Candidate 3):
     ```bash
     runsc --root="/run/ccs-runsc" \
       --platform=systrap --network=sandbox --directfs=true --overlay2=<m2-0-mode> \
       restore \
       --image-path="<work-dir>/gvisor" \
       --bundle="<work-dir>/bundle" \
       --detach \
       "<new-sandbox-id>"
     ```
   - Poll `GET http://<pod-ip>:8888/healthz` (10ms interval, 5s timeout). Once healthy, return `RestoreResult` to gateway. When the sandbox is later destroyed, delete the `runsc` sandbox and its per-sandbox cgroup, clean the netns, unmount host `overlayfs` (if Candidate 1) and remove `<work-dir>` immediately.

**Runtime-agent state persistence & restart reconciliation (M2 hardening)**:
- `ccs-runtime-agent` atomically persists non-secret sandbox metadata (runtime sandbox ID, runtime class/fidelity, work dir, Holder Pod UID/name/IP/namespace/PID, netns identity, cgroup path, runtime/build/image fields, timestamps and last checkpoint ID) to `<work-dir>/.state/sandboxes.json` (default `/run/ccs-work/.state/sandboxes.json`, configurable via `-state-file` / `CCS_RUNTIME_AGENT_STATE_FILE`; mode `0600`, temp+fsync+rename) after every Boot/Restore/Checkpoint update/Destroy. Corrupt or missing files are handled gracefully (corrupt file moved aside).
- On startup (before serving), the agent loads the state and reconciles: live `runsc` sandboxes whose Holder Pod/process still exist are rehydrated (including repairing the `/run/netns/ccs-*` bind mount from the sandbox PID), stale entries are cleaned (`runsc delete`, cgroup, netns, overlay mount, workdir), and orphan `runsc` entries/workdirs/netns/cgroups matching agent-owned IDs (`rsb-*`, `ccs-*`) not in state are removed. Because sandboxes run under the Holder Pod cgroup slice rather than the agent Pod cgroup, a `ccs-runtime-agent` Pod restart/rollout leaves live Holder sandboxes running and manageable across the restart; the Pod watcher continues using the rehydrated state.

#### 4.2.3 Networking & Save/Restore Caveats (M0-Verified + Fixed-Guest-IP 1:1 NAT)
- **Connected sockets (M0-verified)**: On `release-20261214.0`, the default flags are `allow-connected-on-save=false`, `allow-live-tcp-migration=true`, and `net-disconnect-ok=true` (while `-save-restore-netstack` is a deprecated no-op). M0-2 confirmed that checkpointing with an active loopback TCP connection succeeds, **but connected sockets do NOT survive restore** (client connections are disconnected/zombied; the listening socket continues accepting new requests). Therefore `/v1/runtime/quiesce` + `Connection: close` teardown remains **mandatory** before checkpoint, and callers must never rely on live TCP streams surviving restore.
- **Netns scraping & loopback prerequisite (M0-verified)**: gVisor `--network=sandbox` scrapes addresses and interfaces from the netns supplied in OCI `config.json`. A bare netns without `lo` up breaks `127.0.0.1` (`Network unreachable`), and standalone `--network=host` exposed no listener in M0-2. Therefore `ccs-runtime-agent` MUST always use `--network=sandbox` and verify **`lo` (`127.0.0.1/8`) is UP** in the Holder Pod netns alongside the fixed-IP veth/NAT before calling `runsc restore`.
- **Pod IP change across Pods — In-Pod Fixed-Guest-IP 1:1 NAT (used by BOTH gVisor and Kata+QEMU)**:
  - Inside every Holder Pod's network namespace (configured once by `ccs-runtime-agent` via netlink/iptables inside `/proc/<holder-pid>/ns/net`), ensure `lo` is UP (`127.0.0.1/8`) and create an internal veth/tap pair with a **deterministic guest IP `169.254.200.2/30`** (gateway `169.254.200.1/30`, fixed MAC `02:cc:5a:00:00:01`).
  - Add stateless 1:1 NAT rules inside the Pod's own netns:
    - `PREROUTING -d <pod-cni-ip> -j DNAT --to-destination 169.254.200.2`
    - `POSTROUTING -s 169.254.200.2 -j SNAT --to-source <pod-cni-ip>`
  - Every sandbox (whether freshly created for memory-fidelity or restored on a new Holder Pod) sees the **identical IP (`169.254.200.2`), MAC, and default gateway (`169.254.200.1`)** for its entire lifetime!
  - External peers (gateway, CoreDNS, K8s NetworkPolicy) only ever see the Pod's real CNI IP on `eth0`.

> **M0, M1 & M2 Verification Summary (gVisor — COMPLETE & HARDENED)**:
> - M2-0 preflight selected **Candidate 1 (`overlay2=none` + host ext4 `overlayfs` `upperdir` + OCI `tmpfs` `/tmp`, `rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp`)** (`docs/agent-substrate-m2-preflight-notes.md`).
> - M2 & M2 hardening live validation on fnOS (`docs/agent-substrate-m2-validation-notes.md`, `docs/agent-substrate-m2-hardening-notes.md`) **PASSED** end-to-end: real DeepSeek LLM memory round-trip, cross-replica warm reuse, per-sandbox cgroup under the Holder Pod slice (`memory.max` + `cpu.max`), atomic persistent state (`/run/ccs-work/.state/sandboxes.json`) surviving `ccs-runtime-agent` force-delete, overlayfs char-dev 0:0 whiteouts & `trusted.overlay.opaque=y` across memory restore and `memory → rootfs` fallback, `PATCH /v1/sessions/{id}/actor`, crash/stale recovery, and `20Gi` RustFS PVC GC/watermark.
> - **Confirmed Design Decision**: `fidelity=memory` actors (both `gvisor` and `kata-qemu`) always boot on Holder Pods from Turn 1 (or restore from a Golden Snapshot onto a Holder Pod), guaranteeing identical fixed-IP `169.254.200.2` netns, per-sandbox Holder-slice cgroup enforcement, and OCI/QEMU topology on both checkpoint and restore. `volumes`/`rootfs` actors continue using 100% native `SandboxWarmPool` Pods (`overlay2=none` for gVisor).

---

### 4.3 Kata Containers + QEMU (`kata-qemu`) VM Snapshot & Restore Design (M3 Implementation-Ready Spec)

#### 4.3.1 Architecture Overview & Reuse of M2 Primitives
M3 brings `kata-qemu` to full `memory` fidelity parity by plugging a **`KataDriver`** into the exact M2 `ccs-runtime-agent` + shared Holder-Pod WarmPool + S3-direct (`20Gi` RustFS PVC, no node-local cache) architecture:

| Primitive | M2 (`gvisor`) Implementation | M3 (`kata-qemu`) Reuse / Extension |
|---|---|---|
| **Holder Pod WarmPool** | `claude-sandbox-pool-holder` (headless Service `:8888`, NetworkPolicy, `emptyDir` `/workspace` & `/agent-home`, outer 4Gi slice) | **Shared pool** (`runtime_class: "*"` in `worker-pools.yaml`, `PoolRegistry.ResolveHolderFor(rc)`); identical Holder Pod spec. |
| **Fixed-IP 1:1 NAT Netns** | `setupFixedIPNetns`: veth + child netns `ccs-<short>`, `169.254.200.2/30`, MAC `02:cc:5a:00:00:01`, 1:1 DNAT/SNAT in Holder netns | `setupFixedIPTapNetns`: TAP `ccstap<short>` (`169.254.200.1/30`) directly inside Holder Pod netns + **identical** 1:1 DNAT/SNAT & `FORWARD` rules; QEMU launched in Holder netns (`nsenter -t <holderPID> -n`) with `virtio-net-pci` MAC `02:cc:5a:00:00:01`; guest configures `eth0 = 169.254.200.2/30` gw `169.254.200.1`. Zero extra child `ip netns` files needed. |
| **Per-Sandbox Cgroup** | Absolute cgroupfs path `/kubepods.slice/.../pod<uid>.slice/ccs-sandbox-<id>` via OCI `linux.cgroupsPath` | Reuse `holderPodCgroup(holderPID)` + `sandboxCgroupPaths()`: create child cgroup dir under Holder Pod slice, write `memory.max` (`min(holder_slice_max, (guest_mem_mb + 256) * MiB)` to allow QEMU VMM headroom), `memory.swap.max = 0`, `cpu.max`, spawn QEMU atomically into child cgroup via Go `SysProcAttr{UseCgroupFD: true, CgroupFD: fd}` (or write PID to `cgroup.procs` before `cont`), verify via `verifySandboxCgroup()`, clean via `cleanupCgroupPath()`. |
| **Persistent State & Reconcile** | `/run/ccs-work/.state/sandboxes.json` (`version: 1`, `0600` atomic) | Shared `StateStore` (`cmd/runtime-agent/state.go`) keeping `version: 1` backwards-compatible `SandboxRecord` with optional `kata: *KataState` (`qmp_socket`, `tap_if`, `overlay_disk_path`, `workspace_disk_path`, `vcpus`, `memory_mb`, `migration_mode`). Startup `Reconcile` rehydrates live QEMU PIDs (checking `/proc/<pid>/cmdline` + QMP `query-status` + live Holder Pod), cleans stale QEMU/TAP/cgroups/workdirs, and runs one **shared orphan sweep** across all drivers so neither driver deletes the other's live resources. |
| **Healthcheck & Quiesce** | `runInHolderNetns` → `/runtime-agent healthcheck\|quiesce http://169.254.200.2:8888/...` (`server.mjs` calls `sync` + `closeIdleConnections` + `Connection: close`) | **100% reused unchanged** — zero `server.mjs` changes required! |
| **Storage & GC** | Direct RustFS/S3 streaming (`ccs/actor-snapshots/...`), ephemeral host ext4 `/run/ccs-work/<id>`, `keep=1`, `stale-ttl=1h`, `10Gi` watermark | **100% reused unchanged** (no node-local cache per Decision #3). |

**Why `virtio-blk` sparse ext4 (not `virtio-fs`) and why `virtio-serial` / `vhost-vsock` are dropped**:
- **Native Kata Pod observations (M0-3)**: Native `kata-qemu` Pods (used for `volumes`/`rootfs` fidelity) run `kata-agent` + `virtio-scsi` + `virtio-fs` (`virtiofsd 1.13.0`), expose QMP at `/run/vc/vm/<sandbox-id>/qmp.sock`, and launch `-machine q35,accel=kvm -cpu host,pmu=off -m 1024M`. M0-3 proved `virtiofsd 1.13.0` migration completes with a path-collection warning (not a hard blocker), but couples source/destination to host shared-directory paths.
- **Holder-Pod `memory` VMs use `virtio-blk` sparse ext4**: Three clean `virtio-blk` disks — read-only base rootfs (`/dev/vda`), writable overlay+home sparse ext4 (`/dev/vdb`), and `/workspace` sparse ext4 (`/dev/vdc`). Guest kernel `6.12.13` mounts Linux `overlayfs` inside the VM (`lowerdir=/mnt/base,upperdir=/mnt/state/upper,workdir=/mnt/state/work`), giving identical Linux overlayfs char-dev 0:0 whiteout and `trusted.overlay.opaque=y` semantics to M2, quiescent disk capture under QMP `stop`, and zero host-path coupling.
- **Drop `virtio-serial` and `vhost-vsock` from Holder-Pod QEMU VMs**: All runtime control (`GET /healthz`, `POST /v1/runtime/quiesce` [which executes `sync`], `POST /v1/turns`, `POST /v1/workspace/*`) already traverses HTTP `:8888` over `virtio-net`. Dropping `virtio-serial` and `vhost-vsock` eliminates guest agent complexity, eliminates global kernel vsock CID collisions across restored VMs, and minimizes QEMU PCI migration state. Keep `-serial file:<work-dir>/console.log` (`ttyS0`) strictly for boot/crash diagnostics (plain char device; verified migrates cleanly in M0-3).

#### 4.3.2 Guest Kernel, Minimal Initramfs (`kata-initrd.img`), Disk Packaging & Boot Flow
1. **Guest kernel**: Installed Kata guest kernel **`/opt/kata/share/kata-containers/vmlinuz.container`** (`6.12.13`, already mounted RO under `/opt/kata`).
2. **Read-only base rootfs disk (`/var/lib/ccs-runtime/image-rootfs.ext4`, mounted RO at `/run/ccs-runtime/image-rootfs.ext4`)**:
   - Built on fnOS by `deploy/fnos/deploy-platform.sh` immediately after unpacking `/var/lib/ccs-runtime/image-rootfs` (reusing the exact same `IMG_DIGEST` / `BUILD_TAG_NOW` stamp!):
     ```bash
     # Compute size (~rootfs + 128MiB headroom) and build read-only ext4 without loop mount:
     SIZE_MB=$(( $(sudo du -sm /var/lib/ccs-runtime/image-rootfs | awk '{print $1}') + 128 ))
     truncate -s "${SIZE_MB}M" /var/lib/ccs-runtime/image-rootfs.ext4.new.$$
     mke2fs -q -t ext4 -O ^has_journal -m 0 -d /var/lib/ccs-runtime/image-rootfs /var/lib/ccs-runtime/image-rootfs.ext4.new.$$
     chmod 0444 /var/lib/ccs-runtime/image-rootfs.ext4.new.$$
     mv /var/lib/ccs-runtime/image-rootfs.ext4.new.$$ /var/lib/ccs-runtime/image-rootfs.ext4
     ```
   - Read-only (`0444`) and journal-free (`^has_journal`), allowing safe concurrent `readonly=on` sharing across all Kata memory VMs.
3. **Minimal Guest Initramfs (`/var/lib/ccs-runtime/kata-initrd.img`, ~1–2 MiB)**:
   - Built offline on the build machine via `scripts/build-kata-initrd.sh` (invoked by `deploy/fnos/build-assets.sh`) using a static `busybox` binary + a deterministic ~60-line `/init` script stamped with `CCS_KATA_INIT_VERSION=v1`, packaged as gzip-compressed `newc` cpio (`kata-initrd.img`), and installed to `/var/lib/ccs-runtime/kata-initrd.img` by `deploy-platform.sh`.
   - **Exact `/init` boot sequence (runs on Turn-1 `BootFresh` only; bypassed on `Restore` because guest RAM is already booted)**:
     1. Mount `/proc`, `/sys`, `/dev` (`devtmpfs`).
     2. Mount `/dev/vda` (`ext4`, `ro`) at `/mnt/base`.
     3. Mount `/dev/vdb` (`ext4`, `rw,noatime`) at `/mnt/state`; `mkdir -p /mnt/state/upper /mnt/state/work /mnt/state/agent-home` and `chown 1000:1000 /mnt/state/agent-home` (if freshly created).
     4. Mount kernel `overlayfs` at `/newroot`: `mount -t overlay overlay -o lowerdir=/mnt/base,upperdir=/mnt/state/upper,workdir=/mnt/state/work /newroot`.
     5. Mount `/dev/vdc` (`ext4`, `rw,noatime`) at `/newroot/workspace` (`chown 1000:1000` if fresh), bind-mount `/mnt/state/agent-home` → `/newroot/agent-home`, mount `tmpfs` (`mode=1777,size=256m`) at `/newroot/tmp`, and bind/move `/proc`, `/sys`, `/dev` + mount `devpts` at `/newroot/dev/pts`.
     6. Configure networking: `ip link set lo up`, `ip addr add 127.0.0.1/8 dev lo`, `ip link set eth0 up`, `ip addr add 169.254.200.2/30 dev eth0`, `ip route add default via 169.254.200.1`.
     7. Parse kernel cmdline args (`ccs.dns=<csv>`, `ccs.search=<csv>`, `ccs.ndots=4`, `ccs.env_b64=<base64>`) — populated by `ccs-runtime-agent` from the **Holder Pod's kubelet-generated `resolv.conf`** (preserving cluster DNS IP + `default.svc.cluster.local svc.cluster.local cluster.local` search domains + `ndots:4`, matching M2 live fix #2!) — and write `/newroot/etc/resolv.conf` (`0644`).
     8. Export standard non-secret sandbox env (`SANDBOX_BASE_DIR=/workspace`, `HOME=/agent-home`, `SANDBOX_EXEC_TIMEOUT_SECONDS=600`, `CCS_INNER_SANDBOX=off`, `SANDBOX_IDLE_TIMEOUT_SECONDS=0`, `PATH=...`, plus any `req.Env` such as `CCS_ENABLE_MOCK_HARNESS=1`). Never pass secrets in kernel cmdline.
     9. Write a tiny executable `/newroot/run/ccs-guest-entry` (dropped to UID 1000 / GID 1000 via `setpriv --reuid=1000 --regid=1000 --clear-groups`, verified in M3-0; the base image has `setpriv`, not `chpst`) that `cd /workspace` and `exec /usr/local/bin/entrypoint.sh` (`node /opt/claude/server.mjs` as PID 1 inside guest!), then `exec switch_root /newroot /run/ccs-guest-entry`. The `/init` also removes any `/newroot/workspace/lost+found` created by fresh ext4 formatting so UID 1000 hydration/scan of `/workspace` works. An optional `ccs.root_exec_b64` cmdline hook exists for M3-0 preflight only; the production driver never sets it.
4. **Per-sandbox sparse ext4 disks (created by `ccs-runtime-agent` in `/run/ccs-work/<runtime-sandbox-id>/`)**:
   - `overlay-home.ext4`: **`2GiB` logical** sparse raw ext4 (`truncate -s 2G` + `mkfs.ext4 -F -q -E lazy_itable_init=0,lazy_journal_init=0`, ~10ms, <1 MiB allocated on disk), with `lost+found` removed via `debugfs -w -R 'rmdir lost+found'` so `/workspace` and `/agent-home` start clean.
   - `workspace.ext4`: **`4GiB` logical** sparse raw ext4 (formatted fresh on both `BootFresh` and `Restore`, because `/workspace` is authoritative in Workspace CAS and hydrated via `POST /v1/workspace/hydrate`).
   - Requires adding `e2fsprogs` (`mkfs.ext4`) **and `e2fsprogs-extra` (`debugfs`)** to `cmd/runtime-agent/Dockerfile` (`apk add --no-cache ... e2fsprogs e2fsprogs-extra`).

#### 4.3.3 Exact QEMU CLI, Fixed PCI Topology & Runtime Version Pinning
Every `BootFresh` and `Restore` QEMU invocation MUST construct an **identical hardware topology** (all values recorded in `manifest.json` `hardware_profile` and checked on restore):

```bash
nsenter -t <holderPID> -n -- \
/opt/kata/bin/qemu-system-x86_64 \
  -name ccs-<runtime-sandbox-id> \
  -nodefaults -no-user-config -nographic \
  -machine q35,accel=kvm,usb=off,vmport=off \
  -cpu host,pmu=off \
  -smp <vcpus> \
  -m <memory_mb>M \
  -kernel /opt/kata/share/kata-containers/vmlinuz.container \
  -initrd /run/ccs-runtime/kata-initrd.img \
  -append "console=ttyS0 quiet panic=1 ccs.dns=<dns> ccs.search=<search> ccs.ndots=4 ccs.env_b64=<b64>" \
  -serial file:<work-dir>/console.log \
  -qmp unix:/run/ccs-qemu/<runtime-sandbox-id>.qmp,server=on,wait=off \
  -netdev tap,id=net0,ifname=<tap-if>,script=no,downscript=no \
  -device virtio-net-pci,netdev=net0,mac=02:cc:5a:00:00:01,bus=pcie.0,addr=0x4 \
  -drive file=/run/ccs-runtime/image-rootfs.ext4,if=none,id=drv_base,format=raw,readonly=on,cache=none,aio=threads \
  -device virtio-blk-pci,drive=drv_base,bus=pcie.0,addr=0x5,serial=ccs-base \
  -drive file=<work-dir>/overlay-home.ext4,if=none,id=drv_state,format=raw,cache=none,aio=threads \
  -device virtio-blk-pci,drive=drv_state,bus=pcie.0,addr=0x6,serial=ccs-state \
  -drive file=<work-dir>/workspace.ext4,if=none,id=drv_ws,format=raw,cache=none,aio=threads \
  -device virtio-blk-pci,drive=drv_ws,bus=pcie.0,addr=0x7,serial=ccs-ws \
  [-incoming defer]   # Restore ONLY
```

- **Fixed PCI slot map (`pci=v1`)**:
  - `pcie.0,addr=0x4`: `virtio-net-pci` (`mac=02:cc:5a:00:00:01`)
  - `pcie.0,addr=0x5`: `virtio-blk-pci` `drv_base` (`readonly=on`, guest `/dev/vda`)
  - `pcie.0,addr=0x6`: `virtio-blk-pci` `drv_state` (`2048 MiB` sparse ext4, guest `/dev/vdb`)
  - `pcie.0,addr=0x7`: `virtio-blk-pci` `drv_ws` (`4096 MiB` sparse ext4, guest `/dev/vdc`)
- **Sizing defaults**:
  - `vcpus`: ceil(`sandbox_config.cpu_limit`), clamped `1..4`, default `2`.
  - `memory_mb`: `sandbox_config.memory_limit_mb` if set (`512..3584`), default `1024` MiB (fits cleanly within the 4Gi Holder Pod slice with +256 MiB VMM headroom in the child cgroup and keeps compressed snapshots ~150–300 MiB within the `20Gi` RustFS PVC!).
- **CPU Model (Decision #5 + M0-3)**:
  - QEMU `9.1.2 (kata-static)` `-cpu help` lacks `x86-64-v3` (and `v2`/`v4`), and Kata `3.14.0` `configuration-qemu.toml` has no `cpu_model` key (launches `-cpu host,pmu=off`). Effective CPU model is **`host`** (`-cpu host,pmu=off`), pinned in `runtime_version` (`cpu=host`) and `hardware_profile.cpu_model`.
  - **Future portability path**: Upgrade `kata-static` to a QEMU/Kata release supporting `-cpu x86-64-v3`, or add `-kata-cpu-model` pinning a common named CPU model (`Skylake-Server` / `EPYC-Milan`); because `cpu_model` is part of `runtime_version`, changing it safely triggers `memory → rootfs/volumes` fallback.

#### 4.3.4 Exact Checkpoint & Restore Sequence + Primary Migration Mode Rule
- **Primary migration mode (`mig=exec-zstd`)**: Chosen for S3-direct without a node-local cache (Decision #3) because `exec:zstd` compresses directly from QEMU's migration stream without materializing an uncompressed `1–2 GiB` `vm-state.bin` on `/var/lib/ccs-runtime/work` (verified PASS in M0-3: 25 MB for 256 MB RAM). Staging/work paths MUST be strictly validated (`^[a-zA-Z0-9._/-]+$`) before formatting the `exec:` URI (or streamed via QMP `getfd` + `fd:` pipe with zero shell invocation).
- **Fallback migration mode (`mig=mapped-ram`)**: Selected ONLY if M3-0 finds `exec:zstd` unstable or slower than SLO at `1024 MiB` guest RAM. **CRITICAL M0-3 rule**: `migrate-set-capabilities` with `mapped-ram=true` MUST be sent on **BOTH** source (before `migrate file:...`) AND destination (before `migrate-incoming file:...`), followed by `zstd -1 -T2` S3 upload and immediate removal of raw `vm-state.bin`.

**Suspend (Checkpoint) Sequence**:
1. **Quiesce guest**: `runInHolderNetns(holderPID, exe, "quiesce", "http://169.254.200.2:8888/v1/runtime/quiesce")` (timeout 5s; `server.mjs` verifies no active turn, runs `sync` to flush dirty buffers to `/dev/vdb`, closes idle keep-alives, replies `200 OK` with `Connection: close`; wait 20ms for FIN/ACK).
2. **Pause vCPUs & migrate RAM/device state** over `/run/ccs-qemu/<id>.qmp`:
   ```json
   {"execute": "qmp_capabilities"}
   {"execute": "stop"}
   {"execute": "migrate", "arguments": {"uri": "exec:zstd -1 -T2 > <staging-dir>/qemu/vm-state.zst"}}
   ```
   *(If `mig=mapped-ram`: send `{"execute": "migrate-set-capabilities", "arguments": {"capabilities": [{"capability": "mapped-ram", "state": true}]}}` then `{"execute": "migrate", "arguments": {"uri": "file:<staging-dir>/qemu/vm-state.bin"}}` and compress to `vm-state.zst`.)*
3. Poll `{"execute": "query-migrate"}` every 20ms until `status == "completed"` (fail on `failed`/`cancelled` or 30s timeout).
4. **Capture quiescent `overlay-home.ext4` AND rootfs fallback `fs/rootfs-upper.tar.zst`**:
   - Compress `<work-dir>/overlay-home.ext4` via `zstd -1 -T2` → `<staging-dir>/fs/overlay-home.ext4.zst` (sparse zero blocks compress >100:1).
   - Loop-mount `<work-dir>/overlay-home.ext4` **read-only with `noload`** (`mount -o loop,ro,noload`; plain `ro` fails with "cannot mount read-only" when the guest ext4 journal is dirty and must not be used) at `<staging-dir>/mnt-state`:
     - Archive `<staging-dir>/mnt-state/upper` with the **M2 hardened `tarArchiveArgs()`** (`--xattrs --xattrs-include=* --acls --numeric-owner`) piped to `zstd -1 -T2` → `<staging-dir>/fs/rootfs-upper.tar.zst` (preserves guest kernel overlayfs char-dev 0:0 whiteouts and `trusted.overlay.opaque=y` xattrs!).
     - Archive `<staging-dir>/mnt-state/agent-home` → `<staging-dir>/fs/agent-home.tar.zst` (optional backup; `/agent-home` tarball is already committed at `CommitTurn`).
     - Unmount `<staging-dir>/mnt-state`.
5. **Terminate & upload**: Send QMP `{"execute": "quit"}` (wait exit / SIGKILL fallback), upload `qemu/vm-state.zst`, `fs/overlay-home.ext4.zst`, `fs/rootfs-upper.tar.zst`, and `manifest.json` (with SHA-256 checksums + full `hardware_profile`) to RustFS/S3, then destroy sandbox state (cleanup TAP/iptables, cgroup, QMP socket, workdir, remove from `StateStore`).

**Restore Sequence (into Fresh Holder Pod)**:
1. Gateway claims a Holder Pod from `claude-sandbox-pool-holder` (wildcard `runtime_class: "*"`).
2. `KataDriver.Restore` fetches `manifest.json` from RustFS/S3 and **verifies `hardware_profile` compatibility** (machine, `cpu_model`, `vcpus`, `memory_mb`, kernel/initrd hashes, disk sizes, PCI layout `pci=v1`, migration mode, `guest_init_version`); mismatch returns `ErrHardwareProfileMismatch` (HTTP `409` `code: "hardware_profile_mismatch"`) → gateway triggers `memory → rootfs` fallback (`reason: "hardware_profile_mismatch"`).
3. Download & SHA-256 verify `qemu/vm-state.zst` and `fs/overlay-home.ext4.zst` into `/run/ccs-work/<new-id>/`:
   - Decompress `fs/overlay-home.ext4.zst` with sparse hole preservation (`zstd -d -c ... | cp --sparse=always /dev/stdin <work-dir>/overlay-home.ext4` or `zstd -d --sparse` / `fallocate --dig-holes`, verifying exact logical size `2GiB`).
   - Create fresh sparse `4GiB` `<work-dir>/workspace.ext4` (`truncate -s 4G` + `mkfs.ext4 -F -q`).
4. Configure Holder Pod netns (`setupFixedIPTapNetns`: `lo` UP, `ip_forward=1`, `ccstap<short>` `169.254.200.1/30`, 1:1 DNAT/SNAT) and per-sandbox cgroup under the Holder Pod slice (`memory.max`, `memory.swap.max=0`, `cpu.max`).
5. Launch `/opt/kata/bin/qemu-system-x86_64` inside the Holder Pod netns + per-sandbox child cgroup with the **identical hardware CLI/PCI args** and **`-incoming defer`**. Wait for `/run/ccs-qemu/<new-id>.qmp` socket.
6. Over QMP:
   ```json
   {"execute": "qmp_capabilities"}
   {"execute": "migrate-incoming", "arguments": {"uri": "exec:zstd -d -c <work-dir>/qemu/vm-state.zst"}}
   ```
   *(If `mig=mapped-ram`: decompress to `<work-dir>/qemu/vm-state.bin`, enable `mapped-ram=true` BEFORE `migrate-incoming file:...`, and delete `vm-state.bin` immediately after `completed`.)*
   Poll `query-migrate` until `completed`, then send `{"execute": "cont"}`.
7. Verify `verifySandboxCgroup()`, persist `SandboxRecord` (`KataState`) atomically to `StateStore`, and poll `runInHolderNetns(..., "healthcheck", "http://169.254.200.2:8888/healthz")` (20ms interval, 10s timeout; also resets `server.mjs` `quiescing=false` and `touch()`). Delete `<work-dir>/qemu/vm-state.zst` immediately after `cont` + healthy so ephemeral ext4 usage stays minimal!
8. Gateway runs Workspace CAS hydration (`POST /v1/workspace/hydrate`, since `/dev/vdc` `workspace.ext4` starts freshly formatted on restore; `NeedsWorkspaceSync = true` for `kata-qemu` memory restore, `NeedsAgentHomeHydrate = false` because `/agent-home` lives in `overlay-home.ext4`!).

#### 4.3.5 Kata Rootfs Fallback (`memory → rootfs → volumes → cold`)
When a Kata `memory` restore cannot run (version mismatch, `hardware_profile` mismatch, corrupt `vm-state.zst`, or QMP error) and `allow_fallback == true`:
1. Gateway releases the Holder Pod, emits `actor.restore_fallback {from: "memory", to: "rootfs", reason}`, and claims a fresh native `kata-qemu` Pod from `claude-sandbox-pool-kata`.
2. Gateway calls `NodeAgent.ApplyRootfsDiff(ctx, pinfo.NodeName, ApplyRootfsDiffRequest{RuntimeClass: "kata-qemu", ContainerID: pinfo.ContainerID, PodUID: pinfo.UID, ManifestURI, SnapshotID, TenantID, ActorID})`.
3. **`KataDriver.ApplyRootfsDiff` target path & whiteout semantics**:
   - Downloads `fs/rootfs-upper.tar.zst` (captured from guest `/mnt/state/upper` during checkpoint!) and applies it using the **exact same M2 hardened `applyRootfsDiffTar`** (interpreting char-dev 0:0 whiteouts, `.wh.*`, and `trusted.overlay.opaque=y` directory pruning with zero `.wh.*`/char-dev leakage).
   - **Host target rootfs path for native `kata-qemu` Pods (M3-0 verified)**: Native Kata `3.14.0` (`shared_fs="virtio-fs"`) leaves the host `/run/kata-containers/shared/sandboxes/<sandbox-id>/mounts/<cid>/rootfs` directory **empty**; the actual container rootfs overlay lives in the containerd-Kata shim/virtiofsd mount namespace and is reachable via **`/proc/<virtiofsd-pid>/root/<cid>/rootfs`** (the agent scans `/proc/*/cmdline` for `virtiofsd` / `--shared-dir=/run/kata-containers/shared/sandboxes` and writes there). `k8s/runtime-agent-daemonset.yaml` still adds a `HostToContainer` mount for `/run/kata-containers` for compatibility, and runs with `hostPID: true` so host proc paths are visible.
   - **M3-0 verification result**: Writing additions, overwrites, deletions, and opaque directory replacements to `/proc/<virtiofsd-pid>/root/<cid>/rootfs` via `applyRootfsDiffTar` is **immediately visible inside the native Kata guest** under `virtio_fs_cache = "auto"` (pinned `rootfs_apply_mode = host-virtiofs`; no Plan B needed). Note Kata `3.14.0` accepts only `virtio_fs_cache = auto|always|never` (`"none"` is rejected by the shim with `Invalid virtio-fs cache mode: none`), so Plan B-1 must use `"never"` if ever needed.
     - Plan B-2 remains applying `fs/rootfs-upper.tar.zst` inside the guest via `kata-runtime exec`; if even that fails, gateway degrades cleanly `rootfs → volumes` (emitting `actor.restore_fallback`) where `/agent-home` tarball + Workspace CAS remain 100% authoritative.

#### 4.3.6 Mandatory M3-0 Preflight Gate (Run on fnOS Before Implementing `driver_kata.go`)
> **Hard Gate**: CodeBuddy MUST execute **M3-0** on fnOS and record all measured results, disk/snapshot sizes, latency numbers, and selected paths in **`docs/agent-substrate-m3-preflight-notes.md`** before coding `driver_kata.go`.

**M3-0 Preflight Procedure (fnOS, Real `claude-code-sandbox` Image)**:
1. Build `/var/lib/ccs-runtime/image-rootfs.ext4` (from live `claude-code-sandbox:fnos-m2c`) and minimal `kata-initrd.img` (`CCS_KATA_INIT_VERSION=v1`) on root ext4.
2. Create a Holder-Pod-like netns (TAP `169.254.200.1/30` + 1:1 DNAT/SNAT + cluster `resolv.conf`) and per-sandbox cgroup under a Pod slice (`memory.max`, `cpu.max`), then boot QEMU `9.1.2` with the exact §4.3.3 CLI (`-machine q35,accel=kvm,usb=off,vmport=off -cpu host,pmu=off -smp 2 -m 1024M`, fixed PCI slots `0x4..0x7`, `vda`/`vdb`/`vdc`).
3. **Run all 10 M3-0 Required Assertions**:
   1. **Boot & real LLM turn**: `server.mjs` boots as **UID 1000** (`PID 1`), `/healthz` returns `200`, DNS resolves `ccs-gateway.default.svc` + `api.deepseek.com`, and a **real DeepSeek LLM turn** completes through the gateway LLM proxy.
   2. **Filesystem & process mutations**: As UID 1000 (and root for system paths), verify `mkdir`/writes in `/tmp/claude-1000`, `/var/tmp/m3-probe-dir`, `/agent-home/state.txt`, `/workspace/shared.txt`; perform base rootfs file addition, overwrite, deletion (e.g., `/home/node/.bash_logout`, `/usr/share/base-files/motd`), directory deletion (`/usr/share/doc/base-files`), and opaque directory replacement (`/usr/share/common-licenses` containing `new.txt`); start a detached background HTTP listener holding an in-memory counter/token.
   3. **Quiesce + QMP Checkpoint (`exec:zstd`)**: `POST /v1/runtime/quiesce` returns `200` (`Connection: close`, `sync` executed), QMP `stop` + `migrate "exec:zstd -1 -T2 > ..."` completes, `overlay-home.ext4.zst` + loop-mounted RO `fs/rootfs-upper.tar.zst` captured with `--xattrs --xattrs-include=* --acls --numeric-owner`. Record exact sizes & durations.
   4. **Fresh Holder Restore**: Launch a brand-new QEMU process with `-incoming defer` in a **different** Holder netns/cgroup/IP, `migrate-incoming`, `cont`, and verify `/healthz` returns `200` and QEMU PID is charged inside the new child cgroup (NOT agent cgroup).
   5. **State survival after Restore**: Assert same `server.mjs` PID, detached background listener alive with incremented in-memory counter/token, `/tmp/claude-1000`, `/var/tmp/m3-probe-dir`, `/agent-home/state.txt`, rootfs additions/overwrites/deletions/opaque directory all intact, and zero `.wh.*` or overlay char-dev leakage inside guest.
   6. **External Workspace CAS reconciliation**: Hydrate an externally mutated `/workspace/shared.txt = "v2"` onto the restored VM's fresh `/dev/vdc` without disrupting the restored processes.
   7. **Snapshot layout & 20Gi budget check**: Measure compressed sizes of `qemu/vm-state.zst`, `fs/overlay-home.ext4.zst`, and `fs/rootfs-upper.tar.zst` at `1024M` RAM (confirm total `< 350 MiB` SLO target for 20Gi PVC).
   8. **Native `kata-qemu` Pod `ApplyRootfsDiff` verification**: Claim/launch a native `runtimeClassName: kata-qemu` Pod, locate its host `virtio-fs` rootfs mount under `/run/kata-containers/shared/sandboxes/...`, apply `fs/rootfs-upper.tar.zst` using `applyRootfsDiffTar`, and verify inside the Kata guest that additions, overwrites, deletions, and opaque directory replacement are all reflected with zero `.wh.*`/char-dev leakage.
   9. **State reconcile & cgroup cleanup dry-run**: Verify `QMP query-status` + `/proc/<qemu-pid>/cmdline` liveness check, `cgroup.kill` + `rmdir`, TAP/iptables teardown, and workdir removal leave zero leaked QEMU processes, QMP sockets, TAP interfaces, cgroups, or workdirs.
   10. **Host kernel modules check**: Confirm `kvm`, `kvm_amd|intel`, `vhost_vsock`, `vhost_net`, `tun`, `xfrm_user` remain loaded and `/dev/net/tun` is accessible inside the privileged `ccs-runtime-agent` container.

**Deterministic M3-0 Decision Rule**:
- **Migration mode**: Use **`exec:zstd`** (`mig=exec-zstd`) if Assertions 3–5 & 7 pass with checkpoint ≤ 4.5s and restore ≤ 3.5s. If `exec:zstd` fails or exceeds latency SLO, test **`mapped-ram`** (enabled on **BOTH** source and destination per M0-3) compressed with `zstd` for S3 (`mig=mapped-ram`); select `mapped-ram` if it passes all assertions.
- **Native Kata `ApplyRootfsDiff` path**: **Resolved in M3-0 as `host-virtiofs`** — apply via `/proc/<virtiofsd-pid>/root/<cid>/rootfs` (the `/run/kata-containers/shared/sandboxes/*/mounts/<cid>/rootfs` host path is empty), coherent inside the guest under `virtio_fs_cache = "auto"`. If ever incoherent, Plan B-1 uses `virtio_fs_cache = "never"` (Kata 3.14 valid values are `auto|always|never`, not `none`); Plan B-2 uses guest root apply; otherwise configure fallback directly to volumes.
- **Escalation trigger (pause & report to user — do NOT guess)**: Pause and escalate with `docs/agent-substrate-m3-preflight-notes.md` ONLY if: (a) both `exec:zstd` and `mapped-ram` fail checkpoint/restore with the real `claude-code-sandbox` image, (b) `claude-code-sandbox` fails to boot or run a real LLM turn under the minimal `kata-initrd.img` + `virtio-blk` layout, or (c) compressed `1024M` snapshot size exceeds `500 MiB` (threatening the `20Gi` RustFS PVC budget).
- Once M3-0 passes, pin the verified `mig=...`, kernel/initrd SHA-256 hashes, `pci=v1`, and `rootfs_apply_mode` into `runtime_version` and `manifest.json` before coding `driver_kata.go`.

---

### 4.4 Storage Format & Layout in S3/RustFS and Local Dev

#### 4.4.1 S3 / RustFS Object Key Layout
All objects live in the existing configured bucket (`CCS_S3_BUCKET=cloud-agent`, prefix `CCS_S3_PREFIX=ccs`):

```text
s3://<bucket>/<prefix>/
├── workspaces/                              # [EXISTING] Workspace CAS (shared across sessions)
│   └── tenants/<tenant_id>/
│       ├── blobs/<sha256[0:2]>/<sha256>
│       └── workspaces/<workspace_id>/manifests/v<version>.json
├── snapshots/                               # [EXISTING] Per-session /agent-home tarballs (volumes fallback)
│   └── tenants/<tenant_id>/sessions/<session_id>/checkpoints/<harness>/<timestamp>.tgz
├── actor-snapshots/                         # [M2/M3] Multi-fidelity actor snapshots (rootfs & memory)
│   └── tenants/<tenant_id>/actors/<actor_id>/<snapshot_id>/
│       ├── manifest.json                    # Immutable descriptor + checksums + runtime metadata + hardware_profile
│       ├── gvisor/                          # Present if runtime_class == "gvisor" && fidelity == "memory"
│       │   ├── checkpoint.img.zst
│       │   ├── pages.img.zst
│       │   └── pages_meta.img.zst
│       ├── qemu/                            # Present if runtime_class == "kata-qemu" && fidelity == "memory"
│       │   └── vm-state.zst                 # QMP exec:zstd (or zstd-compressed mapped-ram) VM RAM + device state
│       └── fs/
│           ├── rootfs-upper.tar.zst         # Captured for BOTH gVisor (host ext4 upperdir) & Kata (loop-RO /mnt/state/upper); M2 whiteout/opaque tar format
│           ├── agent-home.tar.zst           # Present for gvisor memory/rootfs (optional backup for kata)
│           └── overlay-home.ext4.zst        # Present for kata-qemu memory (sparse 2GiB ext4 holding upper/ + work/ + agent-home/)
└── golden-snapshots/                        # [M4] ActorTemplate (Agent) pre-warmed snapshots
    └── tenants/<tenant_id>/agents/<agent_id>/<golden_id>/
        ├── manifest.json
        └── (same gvisor/ or qemu/ + fs/ layout)
```

Local dev (`-snapshot-backend=local`) mirrors the exact same directory tree under `<snapshot-dir>/actor-snapshots/...` and `<snapshot-dir>/golden-snapshots/...` with `file://` URIs.

#### 4.4.2 Snapshot `manifest.json` Schema (gVisor M2 + Kata M3 `hardware_profile`)
Below is a complete `kata-qemu` `memory` snapshot manifest (gVisor snapshots use the identical outer envelope with `gvisor/*.zst` + `fs/rootfs-upper.tar.zst` + `fs/agent-home.tar.zst` and `hardware_profile` omitted or minimal):
```json
{
  "schema_version": 1,
  "snapshot_id": "asnap_01j9x7k...",
  "kind": "actor",
  "tenant_id": "tenant_dev",
  "actor_id": "act_3a91c0...",
  "session_id": "sess_7f21e8...",
  "agent_id": "agent_kata",
  "parent_snapshot_id": "",
  "fidelity": "memory",
  "runtime_class": "kata-qemu",
  "runtime_version": "kata=3.14.0+qemu=9.1.2+machine=q35+kernel=7a3f91b2c04e+initrd=9d12e4ab8c01+cpu=host+mig=exec-zstd+pci=v1",
  "arch": "amd64",
  "image_digest": "sha256:a2ccdde8...",
  "build_tag": "fnos-m3",
  "sandbox_config_hash": "sha256:4a2b91...",
  "hardware_profile": {
    "machine_type": "q35",
    "machine_opts": "accel=kvm,usb=off,vmport=off",
    "cpu_model": "host,pmu=off",
    "vcpus": 2,
    "memory_mb": 1024,
    "kernel_sha256": "7a3f91b2c04e...",
    "initrd_sha256": "9d12e4ab8c01...",
    "guest_init_version": "v1",
    "migration_mode": "exec-zstd",
    "pci_layout": "v1",
    "pci_devices": [
      {"slot": "pcie.0:0x4", "type": "virtio-net-pci", "mac": "02:cc:5a:00:00:01", "ip": "169.254.200.2/30"},
      {"slot": "pcie.0:0x5", "type": "virtio-blk-pci", "id": "drv_base", "serial": "ccs-base", "readonly": true},
      {"slot": "pcie.0:0x6", "type": "virtio-blk-pci", "id": "drv_state", "serial": "ccs-state", "size_mb": 2048},
      {"slot": "pcie.0:0x7", "type": "virtio-blk-pci", "id": "drv_ws", "serial": "ccs-ws", "size_mb": 4096}
    ]
  },
  "workspace_id": "ws_88bc12...",
  "workspace_version_at_capture": 14,
  "checkpoint_version_at_capture": 9,
  "compression": "zstd",
  "total_bytes": 168421004,
  "artifacts": [
    {
      "name": "qemu/vm-state.zst",
      "uri": "s3://cloud-agent/ccs/actor-snapshots/tenants/tenant_dev/actors/act_3a91c0/asnap_01j9x7k/qemu/vm-state.zst",
      "size_bytes": 148291004,
      "sha256": "e3b0c442..."
    },
    {
      "name": "fs/overlay-home.ext4.zst",
      "uri": "s3://cloud-agent/ccs/actor-snapshots/tenants/tenant_dev/actors/act_3a91c0/asnap_01j9x7k/fs/overlay-home.ext4.zst",
      "size_bytes": 18210000,
      "uncompressed_bytes": 2147483648,
      "sha256": "9a1c3f01..."
    },
    {
      "name": "fs/rootfs-upper.tar.zst",
      "uri": "s3://cloud-agent/ccs/actor-snapshots/tenants/tenant_dev/actors/act_3a91c0/asnap_01j9x7k/fs/rootfs-upper.tar.zst",
      "size_bytes": 1920000,
      "sha256": "4f881a02..."
    }
  ],
  "created_at": "2026-12-19T10:15:00Z"
}
```

#### 4.4.3 Relationship to Existing Tables & Stores
- **`workspace_snapshots` + Workspace CAS**: Completely unchanged as the single source of truth for `/workspace`. Memory snapshots record `workspace_version_at_capture` solely to decide whether `/workspace` needs incremental/full re-hydration upon resume.
- **`snapshots` (legacy `/agent-home` tarballs)**: Kept intact and STILL written at `CommitTurn` (or retained as the latest `volumes` checkpoint) so that if a `memory` snapshot cannot be restored (e.g., after a `runsc`/QEMU upgrade), the actor ALWAYS has an up-to-date `volumes` checkpoint to fall back to!
- **`actor_snapshots` (new table, `0012_substrate_runtime.sql`)**: Indexes immutable `rootfs` and `memory` bundles, their `runtime_class`, `runtime_version`, `sandbox_config_hash`, `checkpoint_version`, `status` (`creating`|`ready`|`invalidated`|`deleted`), and `ref_count` (for forks).

#### 4.4.4 Storage Budget (`20Gi` RustFS PVC) & Node-Local Cache (Deferred — Decision #3)

Per **Decision #3**, **`ccs-rustfs-data` remains `20Gi`** and **no separate `10Gi` node-local snapshot cache is provisioned** in M1–M4:

- **Direct RustFS/S3 restore path**: Every `memory`, `rootfs`, and `golden` restore fetches compressed artifacts directly from RustFS/S3 (or the local dev directory under `-snapshot-backend=local`) into an ephemeral per-sandbox work directory (`/run/ccs-work/<sandbox-id>`), verifies `sha256` during streaming decompression, and deletes the work directory immediately after sandbox destroy (or immediately after S3 upload completes on suspend).
- **`20Gi` RustFS PVC Capacity Budget & Retention Math**:
  - Workspace CAS blobs/manifests + per-session `/agent-home` fallback tarballs: reserve **~`4–6 GiB`**.
  - Golden snapshots (1 `gvisor` + 1 `kata-qemu` per active Agent, ~100–250 MiB compressed each): **~`0.5–1 GiB`**.
  - Headroom / RustFS metadata / in-flight multipart uploads (~20% safety margin): **~`4 GiB`**.
  - Net budget for `actor_snapshots` (memory/rootfs): **~`9–11 GiB`** (enforced via soft watermark `-snapshot-max-total-bytes=10Gi`).
  - At ~`120–180 MiB` compressed per idle gVisor `server.mjs` memory snapshot (`~200–350 MiB` per Kata+QEMU snapshot) with **`-actor-snapshot-keep=1`**: fits **~50–80 suspended gVisor memory actors** or **~25–45 suspended Kata+QEMU memory actors** comfortably inside `20Gi`.
- **Tightened GC controls for `20Gi`** (vs. larger storage deployments):
  - `-actor-snapshot-keep=1`: retain only the latest active `ready` memory/rootfs snapshot per actor (safe because `/agent-home` fallback tarballs + Workspace CAS already provide durable rollback).
  - `-snapshot-stale-ttl=1h`: sweep version-mismatched / invalidated snapshots after 1 hour.
  - `-snapshot-gc-interval=5m`: frequent leader GC sweeps, cleaning orphaned `creating` rows older than `10m`.
  - **Soft watermark eviction (`-snapshot-max-total-bytes=10Gi`)**: If total `ready` `actor_snapshots.size_bytes` exceeds `10Gi`, leader GC evicts the **oldest inactive** actors' `memory` snapshots (marking them `deleted` and removing S3 objects while leaving Workspace CAS + `/agent-home` tarballs intact, so those cold actors degrade transparently to `volumes` on their next turn).
- **Future Expansion Path (Post-M4)**: When higher suspended density or sub-second (`<500ms`) memory restore is required, expand `ccs-rustfs-data` to `50–100Gi` on `/vol2` and enable an optional LRU node-local cache module (`cmd/runtime-agent/cache.go`) under `/vol2/ccs-snapshot-cache` (created with `mkdir -m 700` for `trimacl`, holding pre-decompressed `pages.img` / `vm-state.bin` with pinned golden snapshots). Zero S3 key layout, manifest schema, or PostgreSQL table changes are needed to turn it on later.

---

### 4.5 Golden Snapshots, Immutability, Retention/GC, and Session Forking

#### 4.5.1 Golden Snapshots per ActorTemplate (`Agent`)
- **What it captures**: A fresh sandbox booted with the Agent's `SandboxTemplate` image, `server.mjs` listening on `:8888`, `@anthropic-ai/claude-agent-sdk` (or configured harness) pre-imported into Node.js V8 heap, and optional pre-baked read-only `/skills` or template init commands — **with zero user data, zero credentials, and empty `/workspace` & `/agent-home`**.
- **How it is baked**:
  - Triggered asynchronously via `POST /v1/agents/{id}/golden-snapshot` (admin API) or automatically by the leader when an `Agent`'s `image_digest` / `runtime_class` / `runtime_version` / `sandbox_config_hash` changes.
  - Leader claims a Holder Pod → boots fresh `runsc` or `qemu` → waits for `GET /healthz` + calls `POST /v1/runtime/warmup` (pre-imports harness modules) → quiesces → checkpoints to `golden-snapshots/tenants/<tid>/agents/<aid>/<gsnap_id>/` → inserts `golden_snapshots` row with `status='ready'` → updates `agents.golden_snapshot_id`.
- **First-turn activation**: When a brand-new actor (`last_snapshot_id == ""`) with `fidelity=memory` resumes for Turn 1, `ResumeForTurn` checks `agent.golden_snapshot_id`. If present and runtime-compatible, it restores from the golden snapshot fetched from RustFS/S3 instead of cold-booting Node.js + loading harness modules, reducing first-turn CTFI to ~`1.0–1.5s` (gVisor) / ~`2.0–2.8s` (Kata) without local cache (and `<600ms` if the optional node-local cache is enabled post-M4).

#### 4.5.2 Immutability, Retention, and GC (Tuned for `20Gi` RustFS PVC)
- Every `actor_snapshots` and `golden_snapshots` object in S3 is **strictly immutable** (write-once under a unique `asnap_` / `gsnap_` ID).
- **Retention policy** (configurable via flags; defaults tightened for Decision #3):
  - Keep latest `N` (`-actor-snapshot-keep=1`) `ready` memory/rootfs snapshots per actor.
  - Delete snapshots whose `runtime_version` no longer matches any active node after a grace period (`-snapshot-stale-ttl=1h`).
  - Delete `creating` snapshots older than `10m` (orphan uploads from crashed gateways/agents).
  - Enforce `-snapshot-max-total-bytes=10Gi` soft watermark by evicting oldest inactive actors' `memory` snapshots first (preserving their `volumes` fallback).
  - Never delete a snapshot referenced by `actors.last_snapshot_id` (unless watermark-evicting an inactive actor), `agents.golden_snapshot_id`, or any child actor via `parent_snapshot_id` (`ref_count > 0` / SQL `NOT EXISTS` check).
- **Execution**: Runs in a leader GC loop (`runAsLeader("ccs-snapshot-gc", ...)` every `-snapshot-gc-interval=5m`) — deletes S3 prefix objects + marks DB row `deleted` (and optionally calls `NodeAgent.EvictCache` if local cache is enabled in the future).

#### 4.5.3 Session Fork (`POST /v1/sessions/{id}/fork`) Implications (Decision #4)
- Because snapshots are immutable, forking a **suspended** `memory`-fidelity actor is **O(1) Copy-on-Write**:
  - The forked actor sets `last_snapshot_id = srcActor.LastSnapshotID`, `last_snapshot_fidelity = srcActor.LastSnapshotFidelity`, `runtime_class = srcActor.RuntimeClass`, `fidelity = srcActor.Fidelity`.
  - No S3 bytes are copied! Both actors can independently restore from the same immutable `asnap_...` into separate Holder Pods, then diverge on their next suspend into new `asnap_...` IDs.
  - **Workspace safety on fork**: Existing `forkSession` already forks the workspace (or binds a target workspace); on the forked actor's first turn, `workspace_id != snapshot.workspace_id` automatically triggers workspace CAS hydration of the forked workspace into `/workspace` while preserving the parent's warm memory/process state!
- **Forking a warm idle (`running` + `idle_since != NULL`) `memory`-fidelity actor (Decision #4 — Checkpoint First, Then Fork)**:
  1. Reject with `409 Conflict` if a turn is actively running (`ActiveTurn` check already exists in `forkSession`).
  2. If the source actor is `running` + idle and `fidelity == "memory"`: call `actor.Manager.CheckpointAndSuspendForFork(ctx, srcActor)` (acquires `CASBeginSuspend(srcActor.WorkerID, srcActor.IdleSince)` → quiesces & checkpoints via `NodeAgent.Checkpoint` → uploads immutable `asnap_...` to RustFS/S3 → commits `MarkActorSuspendedWithSnapshot` → releases claim & worker).
  3. Create the forked session/actor pointing to that newly committed `asnap_...` via O(1) CoW so the fork inherits the live RAM/process state from the source actor's last completed turn (adds ~2–4s to fork latency).
  4. If the on-demand checkpoint fails and `allow_fallback == true`: log + emit `actor.checkpoint_failed`, release the source worker cleanly, and complete the fork pointing to the latest `volumes` `/agent-home` + forked Workspace CAS (if `allow_fallback == false`, return `500` and abort the fork).

---

## 5. Lifecycle Integration with the Existing Actor MVP

### 5.1 State Machine Transitions (Extending `gateway/actor/manager.go`)

We **retain the 5 core `ActorStatus` states** (`suspended`, `resuming`, `running`, `suspending`, `failed`) so all existing API consumers, UI indicators, and DB check constraints stay compatible, and add `suspend_reason` / `resume_mode` observability plus explicit checkpointing within `suspending`:

```text
CreateSession / Fork
        │
        ▼
   SUSPENDED ──Turn arrives (CASBeginResume "")──► RESUMING
       ▲                                              │
       │                                    ┌─────────┴──────────┐
       │                                    ▼                    ▼
       │                           [memory/golden path]   [rootfs/volumes/cold]
       │                           compat check ->        claim native pool ->
       │                           claim holder pod ->    (optional rootfs upper) ->
       │                           agent.Restore()        hydrate /workspace & /agent-home
       │                                    │ (on err: fallback!) │
       │                                    └─────────┬──────────┘
       │                                              ▼
       │                                           RUNNING (active turn, idle_since=NULL)
       │                                              │
       │                                    Turn ends (AfterTurn)
       │                                    ├─ !committed OR IdleTTL==0 ──► SUSPENDING
       │                                    └─ committed && IdleTTL>0  ──► RUNNING (idle_since=now)
       │                                                                       │
       │                                     Warm reuse (CASBeginResume wkID) ◄┘  │ IdleTTL / pressure /
       │                                     -> adopt claim -> RUNNING            │ claim expiring / crash
       │                                                                          ▼
       │                                                                     SUSPENDING
       │                                                                     ├─ if fidelity∈{memory,rootfs}
       │                                                                     │   && clean idle (not crash):
       │                                                                     │   agent.Checkpoint() -> S3
       │                                                                     │   -> commit actor_snapshot
       │                                                                     ├─ agent.Destroy() (if holder)
       └──── SUSPENDED ◄── DeleteClaim + ReleaseWorker + MarkActorSuspended ─┴─
```

### 5.2 Exact Changes to Actor Operations

#### 5.2.1 `ResumeForTurn(ctx, sess, turnID, workspaceID)`
1. **Resolve Actor & Policy**: Ensure actor exists, acquire per-actor in-process mutex, reload actor from PG, resolve `PoolSpec` from `PoolRegistry(actor.RuntimeClass, resolved.Harness)`.
2. **Path A — Warm Reuse (identical across all fidelities)**:
   - Conditions: `actor.Status == running && actor.IdleSince != nil && wk.Status == active && wk.ExpiresAt > now && wk.ClaimExpiresAt > now + TurnTimeout + 5m`.
   - `CASBeginResume(tenantID, actorID, wk.ID)`.
   - Adopt claim via `CreateSandbox(WithClaimName(wk.ClaimName), WithAdoptExisting())` targeting **`wk.Pool`** (note: currently `attachClaim` hardcodes `m.cfg.Pool`; **must change to `wk.Pool`** so warm reuse works across multiple pools and holder pods!).
   - Verify `same := sb.SandboxName() == wk.SandboxName && sb.PodName() == wk.PodName`.
   - If `same && wk.RuntimeMode == "holder"`: verify `server.mjs` responds to `GET /healthz` (timeout 2s) in case the host `runsc`/QEMU died while holder Pod stayed up! If unhealthy → destroy & fall through to Path B.
   - Return `ResumeResult{Sandbox: sb, Actor: a, Worker: wk, RestoredFidelity: "warm", Reused: true, HydratedWorkspaceVersion: wk.HydratedWorkspaceVersion}`.
3. **Path B — Fresh Resume (`suspended` or `failed`)**:
   - Wait up to 2s if `actor.Status == suspending` (in-flight leader checkpoint/release on another replica; increase wait loop from `20×100ms` to `100×150ms = 15s` when `fidelity == memory` because an in-flight checkpoint takes ~1–5s!).
   - `CASBeginResume(tenantID, actorID, "")` → actor is now `resuming`.
   - Clean up any orphan active worker (delete claim + `NodeAgent.Destroy` if `RuntimeMode == "holder"` + `ReleaseWorker`).
   - **Determine target restore plan** (`memory` → `rootfs` → `volumes` → `cold`):
     - **Step B1 (`memory` candidate — Holder-Pod path)**:
       - Candidate snapshot = `actor.LastSnapshotID` (if `actor.Fidelity == "memory"` and snapshot `status == "ready"` and `snapshot.CheckpointVersion == sessionVersion.CheckpointVersion`), OR `agent.GoldenSnapshotID` (if `actor.LastSnapshotID == ""` and golden snapshot `status == "ready"`).
       - If no snapshot exists yet for a brand-new `memory`-fidelity actor (Turn 1 without a golden snapshot): verify `nodeInfo.SupportsMemory[actor.RuntimeClass]` is true and resolve a Holder Pool via `PoolRegistry.ResolveHolderFor(actor.RuntimeClass)`, claim a Holder Pod, and call `NodeAgent.BootFresh(ctx, nodeName, BootSpec{...})` so Turn 1 already runs with fixed-IP `169.254.200.2/30` (plus fixed MAC `02:cc:5a:00:00:01` for `kata-qemu`) and matching OCI/QEMU topology (per M0-2/M0-3).
       - Otherwise, check compatibility (§5.3) against target node's `NodeRuntimeInfo` (including `nodeInfo.SupportsMemory[actor.RuntimeClass]`; for `kata-qemu`, `ccs-runtime-agent` also validates the manifest's `hardware_profile` on restore).
       - If compatible:
         1. Claim a Holder Pod from `PoolRegistry.ResolveHolderFor(actor.RuntimeClass)` (the shared `claude-sandbox-pool-holder` with `runtime_class: "*"` serves both `gvisor` and `kata-qemu` Holder sandboxes).
         2. Look up Holder Pod's `spec.nodeName` and `status.podIP` + Pod UID (via K8s Pod GET — gateway already has `pods: [get, list]` RBAC!).
         3. Re-verify compatibility on that specific `nodeName` (important for future multi-node clusters).
         4. Call `NodeAgent.Restore(ctx, nodeName, RestoreRequest{PodUID, PodName, PodIP, Namespace, SnapshotManifest, RuntimeClass})` (fetches snapshot directly from RustFS/S3 into ephemeral work dir; `cache_hit=false` while node-local cache is deferred per Decision #3).
         5. Record `Worker` (`RuntimeMode: "holder"`, `NodeName`, `RuntimeSandboxID`, `RuntimeClass`, `RuntimeVersion`, `HydratedWorkspaceVersion`: `snap.WorkspaceVersionAtCapture` for `gvisor`, or `0` for `kata-qemu` so fresh `/dev/vdc` is always hydrated from Workspace CAS).
         6. Mark actor `running`, emit `actor.resumed` (`restored_fidelity: "memory"`, `from_golden: bool`, `cache_hit: false`, `restore_ms: int64`). For `kata-qemu` memory restore, return `NeedsWorkspaceSync: true` (fresh empty `/dev/vdc`) and `NeedsAgentHomeHydrate: false` (`/agent-home` lives on restored `/dev/vdb`).
       - If incompatible OR restore fails:
         - Delete the Holder Claim if claimed, call `NodeAgent.Destroy` best-effort.
         - If `!runtimeConfig.AllowFallback`: call `failActor`, return error (turn fails explicitly).
         - Else (default `allow_fallback=true`, Decision #6): emit `actor.restore_fallback` (`from: "memory"`, `to: "rootfs"`, `reason: ...`), increment `ccs_actor_restore_fallback_total`, and proceed to **Step B2**!
     - **Step B2 (`rootfs` / `volumes` / `cold` candidate)**:
       - Claim a native Pod from `PoolRegistry.NativePool(actor.RuntimeClass, harness)`.
       - Record `Worker` (`RuntimeMode: "native"`, `NodeName`, `RuntimeClass`, `RuntimeVersion`, `HydratedWorkspaceVersion: 0`).
       - If `actor.Fidelity == "rootfs"` (or degraded from `memory`) and a compatible `rootfs-upper.tar.zst` artifact exists (from either a `rootfs` or `memory` snapshot with matching `image_digest`):
         - Apply writable rootfs diff via `NodeAgent.ApplyRootfsDiff` (passing `RuntimeClass`, `PodName`, `PodUID`, `Namespace`, `ManifestURI` — supported for `gvisor` in M2 and extended to native `kata-qemu` Pods in M3 per §4.3.5; if unavailable, unsupported, or fails, emit `actor.restore_fallback` to `volumes` and proceed).
       - Mark actor `running`, emit `actor.resumed` (`restored_fidelity: "rootfs" | "volumes" | "cold"`).
       - `sandbox.Manager` proceeds with standard `/agent-home` + `/workspace` CAS hydration.

#### 5.2.2 `AfterTurn(ctx, a, wk, sb, committed, committedWSVersion, committedCPVersion)`
- **Case 1: `committed == true` AND `effectiveIdleTTL > 0`**:
  - Update `workers.hydrated_workspace_version = committedWSVersion` and extend worker lease to `now + effectiveIdleTTL`.
  - `MarkActorIdle(ctx, tenantID, a.ID, wk.ID, a.WorkspaceID, now)`.
  - Disconnect SDK transport (`sb.Disconnect(ctx)`). Keep claim & running process warm.
  - **Memory-pressure check** (optional M4): If active workers in this runtime class exceed watermark (e.g., >80% of `MaxConcurrent`), signal reaper to immediately checkpoint-suspend the oldest idle actor.
- **Case 2: `committed == true` AND `effectiveIdleTTL == 0`**:
  - Immediately invoke `suspend(ctx, a, wk, sb, "turn completed", allowCheckpoint=true, committedWSVersion, committedCPVersion)`.
- **Case 3: `committed == false` (turn failed, canceled, or timed out)**:
  - **NEVER checkpoint dirty state!** Invoke `suspend(ctx, a, wk, sb, "turn did not commit", allowCheckpoint=false, 0, 0)`.
  - Previous committed `actor.LastSnapshotID` remains untouched (still matching `session_versions.checkpoint_version`), so next resume rolls back cleanly to before the failed turn!

#### 5.2.3 `suspend(...)` & Leader `Reap(ctx)`
When `CASBeginSuspend` succeeds:
1. Emit `actor.suspending` (`actor_id`, `worker_id`, `reason`, `will_checkpoint`).
2. **If `allowCheckpoint && (a.Fidelity == "memory" || a.Fidelity == "rootfs")`**:
   - Emit `actor.checkpointing`.
   - Call `NodeAgent.Checkpoint(ctx, wk.NodeName, CheckpointRequest{...})` with bounded timeout (30s for `memory`, 15s for `rootfs`).
   - On success:
     - Insert `actor_snapshots` row (`status='ready'`, `workspace_version_at_capture`, `checkpoint_version_at_capture`, `runtime_class`, `runtime_version`, `sandbox_config_hash`, `manifest_uri`, `size_bytes`).
     - Atomically update `actors.last_snapshot_id = snap.ID`, `actors.last_snapshot_fidelity = snap.Fidelity` inside `MarkActorSuspendedWithSnapshot`.
     - Emit `actor.checkpointed` (`snapshot_id`, `fidelity`, `size_bytes`, `duration_ms`).
   - On checkpoint error:
     - Log error, increment `ccs_actor_checkpoint_failures_total`, emit `actor.checkpoint_failed` (`reason`).
     - **Staleness protection**: Do NOT overwrite `actors.last_snapshot_id` with a broken ID, AND because `session_versions.checkpoint_version` already advanced on the committed turn, the older `last_snapshot_id` will automatically fail the `snap.CheckpointVersion == ver.CheckpointVersion` freshness check on next resume, cleanly triggering `rootfs`/`volumes` fallback instead of reviving stale RAM!
3. **Cleanup (always runs, idempotent)**:
   - If `wk.RuntimeMode == "holder"` and `wk.RuntimeSandboxID != ""`: call `NodeAgent.Destroy(ctx, wk.NodeName, wk.RuntimeSandboxID)` (best-effort, 5s timeout).
   - Delete `SandboxClaim` (`releaseSandbox` / `deleteClaim`).
   - `ReleaseWorker(ctx, tenantID, wk.ID)`.
   - `MarkActorSuspended(ctx, tenantID, a.ID)` (if not already marked by `MarkActorSuspendedWithSnapshot`).
   - Emit `actor.suspended`.

#### 5.2.4 Expired Workers & Stale Transient Actors (`Reap`)
- **Expired workers (`expires_at < now`, e.g., gateway replica crashed mid-turn)**:
  - `allowCheckpoint = false` (never snapshot an un-committed or crashed worker).
  - Delete claim, call `NodeAgent.Destroy` if `holder`, release worker, mark actor `suspended`.
- **Stale `resuming` / `suspending` actors (`updated_at < now - staleThreshold`)**:
  - Separate thresholds:
    - `suspending` stale threshold: `2 * CheckpointTimeout + 1m` (e.g., `2m`, much faster recovery than `TurnTimeout + 5m`!).
    - `resuming` stale threshold: `2m` (a claim + restore should never take >2m; once `running`, the worker lease handles `TurnTimeout`).
  - Clean up any active worker/claim/holder sandbox, mark actor `suspended`.
- **2-Replica Gateway Behavior**:
  - Replica A runs Turn 1 on `wk_1` (on Node 1), marks idle, disconnects.
  - Case 1: Replica B receives Turn 2 → `CASBeginResume(wk_1)` wins → adopts `wk_1.ClaimName` in `wk_1.Pool` → executes Turn 2 directly against `wk_1.PodFQDN:8888`.
  - Case 2: Leader (either A or B) runs `Reap` → `CASBeginSuspend(wk_1, expectIdleSince)` wins → calls `NodeAgent(wk_1.NodeName).Checkpoint(...)` → uploads to RustFS → deletes claim → marks `suspended`. If Replica B simultaneously received Turn 2, its `CASBeginResume` fails, it observes `status == suspending`, waits up to 15s for `suspended`, and then immediately resumes from the freshly written memory snapshot fetched from RustFS/S3!

### 5.3 Runtime Compatibility Checks & Mismatch Handling

Before attempting `memory` restore from `snap` onto target `nodeInfo`:

| Check | Condition | On Failure |
|---|---|---|
| Node driver capability | `nodeInfo.SupportsMemory[actor.RuntimeClass] == true` | Fallback (`reason: "memory_unsupported"`) |
| Snapshot state | `snap.Status == "ready"` | Fallback (`reason: "snapshot_not_ready"`) |
| Turn freshness | `snap.CheckpointVersion == sessionVersion.CheckpointVersion` | Fallback (`reason: "snapshot_stale"`) |
| Architecture | `snap.Arch == nodeInfo.Arch` | Fallback (`reason: "arch_mismatch"`) |
| Runtime class | `snap.RuntimeClass == actor.RuntimeClass` | Fallback (`reason: "runtime_class_changed"`) |
| Runtime version | `snap.RuntimeVersion == nodeInfo.Version(actor.RuntimeClass)` | Fallback (`reason: "runtime_version_mismatch"`) |
| Sandbox config | `snap.SandboxConfigHash == expectedConfigHash` | Fallback (`reason: "sandbox_config_changed"`) |
| Image digest | `snap.ImageDigest == poolSpec.ImageDigest` | Fallback (`reason: "image_changed"`) |
| Kata hardware profile *(M3, verified by `ccs-runtime-agent` on restore)* | `manifest.HardwareProfile` matches local `KataDriver` (`machine`, `cpu_model`, `kernel_sha256`, `initrd_sha256`, `guest_init_version`, `migration_mode`, `pci_layout`, `pci_devices`, disk sizes, `net_mac`/`net_ip`) | Fallback (`reason: "hardware_profile_mismatch"`) |

- When `allow_fallback == true` (default — Decision #6): degrade `memory → rootfs` (if `image_digest` matches and `rootfs-upper` exists) `→ volumes` (always valid because `/agent-home` tarball + Workspace CAS are runtime-agnostic!) `→ cold`. Emit `actor.restore_fallback` and complete the user's turn transparently.
- When `allow_fallback == false` (strict mode for regulated/deterministic tests): mark actor `failed`, emit `actor.failed` + `turn.failed` with the exact mismatch reason.

### 5.4 Shared Workspace, Fencing, `/agent-home`, and In-Flight State on Memory Restore

This is the most subtle correctness boundary in the system. The invariants are:

1. **Workspace CAS is ALWAYS authoritative for `/workspace`**:
   - Before resuming the actor, `sandbox.Manager.runTurn` ALREADY acquires `workspace_leases` (`lease.FencingToken`) and reads `expectedWS = ws.CurrentVersion`.
   - After `ResumeForTurn` returns `ResumeResult`:
     - If `res.RestoredFidelity ∈ {"warm", "memory"}` AND `res.WorkspaceIDMatches` AND `res.HydratedWorkspaceVersion == expectedWS`:
       - **Fast path (0ms)**: `/workspace` inside the sandbox is guaranteed identical to `expectedWS` (provided the previous turn committed cleanly and no other session wrote in between). Skip `hydrateWorkspaceCAS`!
       - *(Defensive option: `server.mjs` can maintain a lightweight dirty flag/generation counter; if any background process modified `/workspace` while idle, force sync.)*
     - Otherwise (e.g., another session modified the shared workspace while this actor was idle/suspended, OR this is a forked actor, OR `kata-qemu` restored with an empty `/workspace` disk):
       - Run `hydrateWorkspaceCAS` (`clearWorkspaceForHydrate` + CAS delta/full sync) BEFORE starting `POST /v1/turns`.
       - **Optimization (M2/M3)**: Extend `/v1/workspace/hydrate` in `server.mjs` to support **differential hydrate** (hash/stat existing files in `/workspace`, only download changed/new blobs and delete removed paths, rather than `rm -rf` everything!).
2. **`/agent-home` consistency**:
   - On `warm` or `memory` restore (where `snap.CheckpointVersion == expectedCP`), `/agent-home` is ALREADY restored in lockstep with process memory — **DO NOT untar `.ccs-home.tgz` over a live memory-restored `/agent-home`** (which would corrupt open SQLite/file handles!). `ResumeResult.NeedsAgentHomeHydrate` is `false` for `warm` and `memory`, and `true` for `rootfs`/`volumes`/`cold`.
   - At `CommitTurn`, gateway STILL uploads `.ccs-home.tgz` (typically <2MiB, <100ms) so `volumes`/`rootfs` fallback is always current.
3. **In-flight platform state & credentials**:
   - Per-turn HMAC tokens (`ScopeLLM`, `ScopeWorkspace`) are passed ONLY inside the turn HTTP request body (`req.LLM.Token`, `SyncRequest.Token`), never written to `/agent-home` or environment variables.
   - Any background process left alive across a `memory` suspend/resume therefore holds **zero valid platform tokens** and cannot call the LLM proxy or mutate Workspace CAS.
   - At commit time, `ValidateWorkspaceWrite(expectedWS, lease.FencingToken)` + `CommitTurn` transaction enforce strict single-writer fencing as before.
4. **Clock jump after memory resume**:
   - After restoring a VM or gVisor Sentry that was suspended for minutes/hours, guest wall-clock time jumps forward (QEMU uses `kvm-clock`/RTC sync; gVisor reads host clock on restore).
   - `server.mjs` idle timer (`lastActivity`) MUST be reset via `touch()` on the first `/healthz` or `/v1/runtime/post-restore` call so the runtime never immediately self-exits upon waking from a long sleep.

---

## 6. Code, Data, and API Design (Contract Level)

> No code is modified by this design doc. Below are exact target contracts for CodeBuddy to implement.

### 6.1 `gateway/contracts/` Additions

#### `gateway/contracts/runtime.go` (new file)
```go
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
```

#### Updates to `gateway/contracts/directory.go` & `gateway/contracts/contracts.go`
- **`Agent`** (`directory.go`): add:
  ```go
  RuntimeClass     string        `json:"runtime_class,omitempty"`
  DefaultFidelity  string        `json:"default_fidelity,omitempty"`
  SandboxConfig    SandboxConfig `json:"sandbox_config,omitempty"`
  GoldenSnapshotID string        `json:"golden_snapshot_id,omitempty"`
  ```
- **`Actor`** (`contracts.go`): add:
  ```go
  RuntimeClass          string        `json:"runtime_class"`
  RuntimeConfig         SandboxConfig `json:"runtime_config,omitempty"`
  LastSnapshotID        string        `json:"last_snapshot_id,omitempty"`
  LastSnapshotFidelity  string        `json:"last_snapshot_fidelity,omitempty"`
  LastWorkspaceVersion  int64         `json:"last_workspace_version,omitempty"`
  ```
- **`CreateSessionRequest`** (`contracts.go`): add optional overrides:
  ```go
  RuntimeClass string `json:"runtime_class,omitempty"`
  Fidelity     string `json:"fidelity,omitempty"`
  ```
- **New Actor Lifecycle Events** (`contracts.go`):
  ```go
  EventActorCheckpointing    = "actor.checkpointing"
  EventActorCheckpointed     = "actor.checkpointed"
  EventActorCheckpointFailed = "actor.checkpoint_failed"
  EventActorRestoreFallback  = "actor.restore_fallback"
  EventActorGoldenBaked      = "actor.golden_baked"
  ```

### 6.2 Database Schema: `gateway/store/migrations/0012_substrate_runtime.sql`

```sql
-- 0012_substrate_runtime.sql — multi-runtime selection (gvisor/kata-qemu),
-- multi-fidelity actor snapshots, and golden template snapshots.
-- Idempotent and backwards-compatible with 0011_actors.sql.

BEGIN;

-- 1. ActorTemplate (agents) runtime & golden snapshot fields.
ALTER TABLE agents ADD COLUMN IF NOT EXISTS runtime_class text NOT NULL DEFAULT '';
ALTER TABLE agents ADD COLUMN IF NOT EXISTS default_fidelity text NOT NULL DEFAULT '';
ALTER TABLE agents ADD COLUMN IF NOT EXISTS sandbox_config_json jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE agents ADD COLUMN IF NOT EXISTS golden_snapshot_id text;

-- 2. Actors runtime pinning and latest snapshot pointer.
ALTER TABLE actors ADD COLUMN IF NOT EXISTS runtime_class text NOT NULL DEFAULT 'runc';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS runtime_config_json jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS last_snapshot_id text;
ALTER TABLE actors ADD COLUMN IF NOT EXISTS last_snapshot_fidelity text NOT NULL DEFAULT '';
ALTER TABLE actors ADD COLUMN IF NOT EXISTS last_workspace_version bigint NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS actors_runtime_status_idx
    ON actors (runtime_class, status);

-- 3. Workers node & runtime identity for cross-replica checkpoint/restore.
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_class text NOT NULL DEFAULT 'runc';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_version text NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_mode text NOT NULL DEFAULT 'native'
    CHECK (runtime_mode IN ('native', 'holder'));
ALTER TABLE workers ADD COLUMN IF NOT EXISTS node_name text NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS runtime_sandbox_id text NOT NULL DEFAULT '';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS hydrated_workspace_version bigint NOT NULL DEFAULT 0;

-- 4. Immutable multi-fidelity actor snapshots (rootfs / memory).
CREATE TABLE IF NOT EXISTS actor_snapshots (
    id                           text PRIMARY KEY,
    tenant_id                    text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    actor_id                     text NOT NULL REFERENCES actors(id) ON DELETE CASCADE,
    session_id                   text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    parent_snapshot_id           text,
    fidelity                     text NOT NULL CHECK (fidelity IN ('volumes', 'rootfs', 'memory')),
    status                       text NOT NULL DEFAULT 'creating'
                                 CHECK (status IN ('creating', 'ready', 'invalidated', 'deleted')),
    runtime_class                text NOT NULL,
    runtime_version              text NOT NULL DEFAULT '',
    arch                         text NOT NULL DEFAULT 'amd64',
    image_digest                 text NOT NULL DEFAULT '',
    build_tag                    text NOT NULL DEFAULT '',
    sandbox_config_hash          text NOT NULL DEFAULT '',
    workspace_id                 text REFERENCES workspaces(id) ON DELETE SET NULL,
    workspace_version_at_capture bigint NOT NULL DEFAULT 0,
    checkpoint_version_at_capture bigint NOT NULL DEFAULT 0,
    manifest_uri                 text NOT NULL DEFAULT '',
    size_bytes                   bigint NOT NULL DEFAULT 0,
    created_at                   timestamptz NOT NULL DEFAULT now(),
    updated_at                   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS actor_snapshots_actor_ready_idx
    ON actor_snapshots (actor_id, status, created_at DESC);
CREATE INDEX IF NOT EXISTS actor_snapshots_gc_idx
    ON actor_snapshots (status, created_at);

-- 5. Immutable golden snapshots per Agent (ActorTemplate).
CREATE TABLE IF NOT EXISTS golden_snapshots (
    id                  text PRIMARY KEY,
    tenant_id           text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    agent_id            text NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    fidelity            text NOT NULL CHECK (fidelity IN ('rootfs', 'memory')),
    status              text NOT NULL DEFAULT 'creating'
                        CHECK (status IN ('creating', 'ready', 'invalidated', 'deleted')),
    runtime_class       text NOT NULL,
    runtime_version     text NOT NULL DEFAULT '',
    arch                text NOT NULL DEFAULT 'amd64',
    image_digest        text NOT NULL DEFAULT '',
    build_tag           text NOT NULL DEFAULT '',
    sandbox_config_hash text NOT NULL DEFAULT '',
    manifest_uri        text NOT NULL DEFAULT '',
    size_bytes          bigint NOT NULL DEFAULT 0,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS golden_snapshots_agent_ready_idx
    ON golden_snapshots (agent_id, runtime_class, status, created_at DESC);

COMMIT;
```

**Legacy Actor Compatibility & Startup Backfill (Implemented in M1)**:
- `0012_substrate_runtime.sql` gives pre-existing `0011` actor rows column default `runtime_class = 'runc'` so the DDL itself stays stateless and rollback-safe.
- On gateway startup (`gateway/main.go`), whenever `DefaultRuntimeClass != "runc"` and `PoolRegistry.ResolveNative("runc", harness)` fails (i.e. `-allow-runc=false` or no usable `runc` native pool is configured), gateway runs `Store.BackfillLegacyActorRuntimeClass(ctx, DefaultRuntimeClass)` to migrate legacy `runtime_class = 'runc'` actors to the platform default (`gvisor` on fnOS). Because their pre-existing workspace CAS manifests and `/agent-home` tarballs are runtime-agnostic, all pre-M1 sessions continue working transparently without manual SQL edits.

### 6.3 `gateway/store/store.go` Interface Additions

Add types `ActorSnapshot`, `GoldenSnapshot`, extend `Worker` with the 6 new columns (`RuntimeClass`, `RuntimeVersion`, `RuntimeMode`, `NodeName`, `RuntimeSandboxID`, `HydratedWorkspaceVersion`), and add store methods (implemented in both `postgres.go` and `memory.go`):

```go
// Legacy actor migration & runtime mutation.
BackfillLegacyActorRuntimeClass(ctx context.Context, targetRuntimeClass string) (int64, error)
UpdateActorRuntime(ctx context.Context, tenantID, actorID, runtimeClass, fidelity string, cfg contracts.SandboxConfig, invalidateSnapshot bool) error

// Actor snapshot & golden snapshot persistence.
CreateActorSnapshot(ctx context.Context, s ActorSnapshot) error
GetActorSnapshot(ctx context.Context, tenantID, snapshotID string) (ActorSnapshot, error)
UpdateActorSnapshotStatus(ctx context.Context, tenantID, snapshotID, status, manifestURI string, sizeBytes int64) error
ListActorSnapshots(ctx context.Context, tenantID, actorID string, limit int) ([]ActorSnapshot, error)
ListPrunableActorSnapshots(ctx context.Context, keepPerActor int, staleBefore time.Time) ([]ActorSnapshot, error)
MarkActorSuspendedWithSnapshot(ctx context.Context, tenantID, actorID, snapshotID, fidelity string, wsVersion int64) error
UpdateWorkerHydratedWorkspace(ctx context.Context, tenantID, workerID string, wsVersion int64) error
ListStaleActorsByStatus(ctx context.Context, status contracts.ActorStatus, before time.Time) ([]contracts.Actor, error)

CreateGoldenSnapshot(ctx context.Context, g GoldenSnapshot) error
GetGoldenSnapshot(ctx context.Context, tenantID, goldenID string) (GoldenSnapshot, error)
UpdateGoldenSnapshotStatus(ctx context.Context, tenantID, goldenID, status, manifestURI string, sizeBytes int64) error
SetAgentGoldenSnapshot(ctx context.Context, tenantID, agentID, goldenID string) error
```

### 6.4 Package Responsibilities & New Interfaces

#### 1. `gateway/runtime/` (`registry.go`, `client.go`)
- **`PoolRegistry`** (`gateway/runtime/registry.go`):
  ```go
  type PoolSpec struct {
      Name                   string // SandboxWarmPool name
      TemplateName           string
      Namespace              string
      RuntimeClass           string // gvisor | kata-qemu | runc | "*" (wildcard allowed ONLY when Mode == "holder")
      HarnessType            string // claude-agent-sdk | mock | *
      Mode                   string // native | holder
      ImageDigest            string // optional override; else discovered from SandboxTemplate
      SupportsMemorySnapshot bool
  }
  type PoolRegistry struct { ... }
  func (r *PoolRegistry) ResolveNative(runtimeClass, harness string) (PoolSpec, error)
  func (r *PoolRegistry) ResolveHolder() (PoolSpec, error)                      // legacy M2 helper (returns first holder pool)
  func (r *PoolRegistry) ResolveHolderFor(runtimeClass string) (PoolSpec, error) // M3: exact runtimeClass match first, else Mode=="holder" && (RuntimeClass=="*" || RuntimeClass=="")
  func (r *PoolRegistry) ByName(poolName string) (PoolSpec, bool)
  ```
  - **M3 change**: Update `PoolRegistry` validation so `Mode == "holder"` permits `RuntimeClass: "*"` (or `""`) in addition to a specific runtime class, and update `k8s/worker-pools-configmap.yaml` to set `runtime_class: "*"` on `claude-sandbox-pool-holder` so the same Holder WarmPool serves both `gvisor` and `kata-qemu` memory actors without dedicating separate Holder Pods per runtime class.
- **`NodeAgentClient`** (`gateway/runtime/client.go` — HTTP/JSON with shared bearer token to `ccs-runtime-agent` DaemonSet on port `9443`):
  ```go
  type NodeRuntimeInfo struct {
      NodeName       string            `json:"node_name"`
      Arch           string            `json:"arch"`
      Versions       map[string]string `json:"versions"`        // runtime_class -> runtime_version
      SupportsMemory map[string]bool   `json:"supports_memory"` // runtime_class -> driver registered & healthy
  }
  type NodeAgentClient interface {
      RuntimeInfo(ctx context.Context, nodeName string) (NodeRuntimeInfo, error)
      BootFresh(ctx context.Context, nodeName string, req BootFreshRequest) (RestoreResult, error)
      Checkpoint(ctx context.Context, nodeName string, req CheckpointRequest) (CheckpointResult, error)
      Restore(ctx context.Context, nodeName string, req RestoreRequest) (RestoreResult, error)
      Destroy(ctx context.Context, nodeName string, runtimeSandboxID string) error
      ApplyRootfsDiff(ctx context.Context, nodeName string, req ApplyRootfsDiffRequest) error
      // Optional hook; no-op while node-local snapshot cache is deferred (Decision #3).
      EvictCache(ctx context.Context, nodeName string, snapshotID string) error
  }
  ```
  - **M3 updates to `gateway/runtime/client.go`**:
    - Ensure `NodeRuntimeInfo.SupportsMemory` is parsed and exposed (with backwards-compatible fallback: if a node returns `Versions[rc] != ""` and `SupportsMemory` is omitted, treat as true for `gvisor`).
    - Ensure `DestroyRequest` optionally carries `runtime_class` (or `ccs-runtime-agent` resolves the driver from `StateStore` / in-memory index by `runtime_sandbox_id` — both supported so existing M2 callers never break).
    - Extend `ApplyRootfsDiffRequest` with `runtime_class` (already present) and optional `pod_uid` so `KataDriver.ApplyRootfsDiff` can locate the native Kata Pod's `virtio-fs` mount reliably.
    - Keep `CheckMemoryCompatibility` runtime-class-agnostic (checks `SupportsMemory[rc]`, `Arch`, `RuntimeClass`, `RuntimeVersion`, `ImageDigest`, `SandboxConfigHash`, `CheckpointVersion`); deep Kata `hardware_profile` equality is validated inside `KataDriver.Restore` against the fetched `manifest.json` (returning HTTP `409 Conflict` with `code: "hardware_profile_mismatch"`, which `gateway/actor` maps cleanly to `actor.restore_fallback`).
  - Discovers node endpoint via K8s Node `InternalIP` (cached via client-go or `CCS_RUNTIME_AGENT_URL` override for single-node fnOS/local dev: e.g., `http://192.168.0.112:9443` or `http://ccs-runtime-agent.default.svc:9443`).
  - Includes `FakeNodeAgentClient` for Go unit/integration tests (extend in M3 with per-`runtime_class` `SupportsMemory` toggles and `ErrHardwareProfileMismatch` fault injection).

#### 2. `gateway/actor/manager.go`
- Replace raw `m.cfg.Pool` with `m.pools *runtime.PoolRegistry` and `m.nodeAgent runtime.NodeAgentClient` (optional: when nil, `memory` degrades cleanly to `volumes`/`rootfs`). *(Completed in M1/M2.)*
- **M3 updates to `gateway/actor/manager.go`**:
  - Remove the M2 gVisor-only guard (`rc != contracts.RuntimeClassGVisor`) in `ResumeForTurn`; instead check `nodeInfo.SupportsMemory[rc]` (and `m.pools.ResolveHolderFor(rc)`) so both `gvisor` and `kata-qemu` enter the Holder-Pod `BootFresh`/`Restore` path when the node advertises support, while unsupported runtime classes still emit `actor.restore_fallback` (`reason: "memory_unsupported"`) or fail when `allow_fallback == false`.
  - On `kata-qemu` Holder-Pod `Restore`: set `Worker.HydratedWorkspaceVersion = 0` and return `ResumeResult{NeedsWorkspaceSync: true, NeedsAgentHomeHydrate: false}` so `/dev/vdc` is always populated from Workspace CAS while `/agent-home` on `/dev/vdb` stays untouched in lockstep with guest RAM. (Warm reuse on an already-running Kata Holder Pod continues to skip workspace sync when `HydratedWorkspaceVersion == expectedWS`.)
  - On `memory → rootfs` fallback for `kata-qemu`: pass `RuntimeClass: "kata-qemu"` and `PodUID` to `NodeAgent.ApplyRootfsDiff` (§4.3.5); if `ApplyRootfsDiff` returns `ErrUnsupported` or fails, emit `actor.restore_fallback` (`from: "rootfs"`, `to: "volumes"`) and continue transparently.
  - Ensure `gateway/api/api.go` session creation / `PATCH /v1/sessions/{id}/actor` allow `fidelity: "memory"` for `kata-qemu` (same `ValidateFidelity` / pool check as `gvisor`).
- `ResumeResult`, `AfterTurn(committed, committedWSVersion, committedCPVersion)`, `ReapSnapshots` (`keep=1`, `stale-ttl=1h`, `10Gi` watermark), and **`PATCH /v1/sessions/{id}/actor`** (owner/admin auth, `409` on active turn, suspend warm idle worker first, `PoolRegistry` validation, snapshot invalidation on `runtime_class` switch, `actor.update` audit event) are **already implemented & live-validated in M2**; M4 adds `CheckpointAndSuspendForFork` (Decision #4) and `BakeGoldenSnapshot`.

#### 3. `gateway/sandbox/manager.go`
- Consume `ResumeResult` from `ActorLifecycle.ResumeForTurn` *(implemented in M2; no M3 contract changes required)*:
  - Skip `.ccs-home.tgz` restore when `!res.NeedsAgentHomeHydrate` (`warm` or `memory`).
  - Skip `hydrateWorkspaceCAS` when `!res.NeedsWorkspaceSync && res.HydratedWorkspaceVersion == expectedWS`.
  - Pass `expectedWS+1` and `expectedCP+1` to `AfterTurn` on successful `workspaceCommit`.
- Keep `runTurn` workspace lease acquisition, heartbeat, `ValidateWorkspaceWrite`, and `CommitTurn` unchanged.

#### 4. `cmd/runtime-agent/` (Host DaemonSet — APPROVED per Decision #2; Multi-Driver in M3)
Internal modular layout (extending M2's hardened implementation without breaking `gvisor`):
- `cmd/runtime-agent/main.go`:
  - HTTP server (`:9443`), shared-secret auth middleware, S3/RustFS streaming uploader/downloader (`s3.go`) using ephemeral per-sandbox work dirs (`/run/ccs-work/<sandbox-id>`).
  - **M3 Multi-Driver Dispatch**: replace the single `gvisorDriver` field with `drivers map[string]Driver` (keyed by `runtime_class`: `"gvisor"` → `GVisorDriver`, `"kata-qemu"` → `KataDriver` when `-kata-enabled=true` and `/dev/kvm` + kernel + initrd + base rootfs image exist).
    - `GET /v1/runtime/info`: calls `Probe(ctx)` on every registered driver and merges `Versions[rc]` and `SupportsMemory[rc]`.
    - `POST /v1/sandboxes/boot`, `POST /v1/sandboxes/restore`, `POST /v1/sandboxes/apply-rootfs-diff`: dispatch by `req.RuntimeClass` (defaulting to `gvisor` only if omitted by an older client).
    - `POST /v1/sandboxes/checkpoint` & `POST /v1/sandboxes/destroy`: look up `runtime_class` from the shared `StateStore` (or request field) and dispatch to the owning driver.
    - **Shared Startup Reconcile**: at startup, invoke `Reconcile(ctx)` on **all** registered drivers first to collect the union of live `sandbox_id`s, `netns` names, and `cgroup` paths across `gvisor` and `kata-qemu`, then run the shared orphan sweeper (`cleanupOrphanWorkdirs`, `cleanupOrphanNetns`, `cleanupOrphanCgroups`) so neither driver ever sweeps the other driver's live resources.
    - **Shared Pod-Watch / GC**: when a Holder Pod UID disappears from K8s, destroy its sandbox via whichever driver owns that record.
- `cmd/runtime-agent/state.go` *(M3 extraction from `driver_gvisor.go` — strictly backwards-compatible with M2 `version: 1` state files)*:
  - Atomic `StateStore` persisted at `<work-root>/.state/sandboxes.json` (mode `0600`, temp+fsync+rename).
  - Shared `SandboxRecord` keeps all existing M2 JSON fields intact (`sandbox_id`, `runtime_class`, `pod_uid`, `pod_name`, `pod_namespace`, `pod_ip`, `work_dir`, `netns_name`, `cgroup_path`, `image_digest`, `created_at`) and adds an optional nested `kata *KataState` (`qemu_pid`, `qmp_socket`, `tap_name`, `overlay_disk_path`, `workspace_disk_path`, `hardware_profile`). Existing M2 gVisor state files deserialize with `kata == nil` and require zero migration.
- *(Deferred — Decision #3)* `cmd/runtime-agent/cache.go`: Optional node-local LRU cache is NOT built in M2–M4; reserved as a future expansion module.
- `cmd/runtime-agent/netns.go`:
  - Existing M2 gVisor helpers (`setupFixedIPNetns`, `cleanupFixedIPNetns`, `helperMain` for in-netns HTTP `/healthz` & `/v1/runtime/quiesce`) remain **untouched**.
  - **M3 Kata TAP additions**: `setupFixedIPTapNetns(nsPath, podIP, sandboxID)` creates a persistent TAP device `tap-<id8>` inside the Holder Pod netns (`169.254.200.1/30` host side, guest VM `169.254.200.2/30` with MAC `02:cc:5a:00:00:01`), ensures `lo` is UP, enables IPv4 forwarding, and installs the exact same 1:1 DNAT/SNAT rules (`podIP:8888 ↔ 169.254.200.2:8888`, outbound SNAT) as gVisor; `cleanupFixedIPTapNetns` removes NAT rules + TAP + netns bind-mount idempotently.
- `cmd/runtime-agent/cgroup.go` *(or shared helpers extracted from `driver_gvisor.go`)*:
  - Reuses M2's Holder-Pod slice cgroup discovery (`resolveHolderPodCgroup`) and `ccs-sandbox-<id>` child creation (`memory.max`, `cpu.max`, `pids.max`). Adds `openCgroupFD` / `launchInCgroup` (`SysProcAttr.UseCgroupFD = true`) and `verifyProcessCgroup(pid, expected)` for `qemu-system-x86_64`.
- `cmd/runtime-agent/driver.go`:
  ```go
  type Driver interface {
      Class() string
      Probe(ctx context.Context) (DriverInfo, error)
      Reconcile(ctx context.Context, records []*SandboxRecord) (liveIDs map[string]bool, err error)
      BootFresh(ctx context.Context, spec BootSpec) (SandboxHandle, error)
      Checkpoint(ctx context.Context, handle SandboxHandle, stagingDir string) (CheckpointArtifacts, error)
      Restore(ctx context.Context, spec RestoreSpec, snapshotDir string) (SandboxHandle, error)
      ApplyRootfsDiff(ctx context.Context, req ApplyRootfsDiffRequest, diffTarPath string) error
      Destroy(ctx context.Context, runtimeSandboxID string) error
  }
  ```
  - `cmd/runtime-agent/driver_gvisor.go` *(M2 complete & hardened — keep behavior intact)*: `runsc release-20261214.0` Candidate 1 (`overlay2=none` + host ext4 `overlayfs` `upperdir` + OCI `tmpfs` `/tmp`), Holder-slice cgroup placement, whiteout/opaque `tarArchiveArgs`/`applyRootfsDiffTar` (shared with `driver_kata.go` via `rootfs_diff.go`).
  - `cmd/runtime-agent/qmp.go` *(new in M3)*: minimal typed QMP JSON-RPC client over Unix socket (`/run/ccs-qemu/<id>.qmp`) supporting capability negotiation (`qmp_capabilities`), `stop`, `cont`, `quit`, `query-status`, `query-migrate` (polling until `completed`/`failed`), `migrate-set-capabilities` (for `mapped-ram` fallback), `migrate`, and `migrate-incoming` with strict per-command timeouts and structured error reporting.
  - `cmd/runtime-agent/driver_kata.go` *(new in M3)*: `/opt/kata/bin/qemu-system-x86_64` launcher (`-machine q35,accel=kvm,usb=off,vmport=off -cpu host,pmu=off`), deterministic `pci=v1` CLI builder (`0x4` `virtio-net-pci`, `0x5` RO `image-rootfs.ext4`, `0x6` sparse `overlay-home.ext4`, `0x7` sparse `workspace.ext4`; **NO `virtio-serial` / `vhost-vsock`**; `-serial file:<work-dir>/console.log`), `HardwareProfile` builder & strict restore-time matcher, sparse ext4 creation (`mkfs.ext4`/`mke2fs` + `debugfs` lost+found removal) & `zstd` compression/decompression, `fs/rootfs-upper.tar.zst` extraction via RO loop mount (`loop,ro,noload`) of `overlay-home.ext4` `upper/` (reusing M2 hardened `tarArchiveArgs`), native Kata Pod `ApplyRootfsDiff` via `/proc/<virtiofsd-pid>/root/<cid>/rootfs` (§4.3.5), `CLONE_INTO_CGROUP` placement inside Holder Pod slice, and `StateStore` reconcile (`kill -0` + QMP `query-status` + `/proc/<pid>/cmdline`).
- `cmd/runtime-agent/Dockerfile`: add `e2fsprogs` (`mkfs.ext4`) and `e2fsprogs-extra` (`debugfs`) alongside existing `tar zstd iproute2 iptables util-linux acl` (needed to create per-sandbox sparse ext4 disks on boot/restore).

#### 5. `server.mjs` (Sandbox Runtime Additions — Delivered in M2; No M3 Churn Expected)
The following endpoints were implemented and live-validated in M2 and are reused **unchanged** by M3 (`kata-qemu`):
- `GET /v1/runtime/info`: returns `{ build, pid, uptime_ms, rss_bytes, active_turn, workspace_dirty, harness_preloaded }`.
- `POST /v1/runtime/warmup`: pre-imports configured harness module (`getHarness(type)`) so V8 heap is hot before golden snapshot bake (M4).
- `POST /v1/runtime/quiesce`: returns `409 Conflict` if `activeTurn !== null`; sets `quiescing = true`, runs `sync` (flushing guest ext4/block buffers for Kata), closes idle connections, replies `200 OK` with `Connection: close`.
- `GET /healthz`: clears `quiescing = false` and calls `touch()` to reset idle timer after wall-clock jump.
- `POST /v1/workspace/hydrate`: supports `incremental: true` mode.
- *(Only if M3-0 reveals a Kata-specific quiesce edge case—e.g. needing `sync` retry or explicit `fsync` on `/agent-home`—should `server.mjs` be touched in M3.)*

#### 6. Gateway Flags & Config (`gateway/main.go`)
| Flag | Default | Purpose |
|---|---|---|
| `-default-runtime-class` | `gvisor` (Decision #1; `runc` only if legacy `-pool` mode with `-allow-runc`) | Default runtime class for agents without explicit class |
| `-default-fidelity` | `rootfs` | Default actor fidelity (`volumes` \| `rootfs` \| `memory`) |
| `-allow-runc` | `false` (dev manifests set `true` for kind) | Permit `runc` runtime class |
| `-worker-pools` | `""` (path to JSON/YAML or inline JSON) | Multi-pool registry mapping `(runtime_class, harness, mode)` → `SandboxWarmPool` |
| `-runtime-agent-port` | `9443` | Port of `ccs-runtime-agent` on each node |
| `-runtime-agent-url` | `""` | Optional static override (single-node fnOS / local dev) |
| `-runtime-agent-token` | `$CCS_RUNTIME_AGENT_TOKEN` | Bearer/HMAC auth token for `ccs-runtime-agent` |
| `-actor-checkpoint-timeout` | `30s` | Hard cap on `NodeAgent.Checkpoint` |
| `-actor-restore-timeout` | `15s` | Hard cap on `NodeAgent.Restore` before fallback |
| `-actor-snapshot-keep` | `1` (Decision #3: tightened for `20Gi` RustFS PVC) | Number of recent `ready` actor snapshots retained per actor |
| `-snapshot-stale-ttl` | `1h` (Decision #3: tightened for `20Gi` RustFS PVC) | Grace period before GC sweeps version-mismatched snapshots |
| `-snapshot-gc-interval` | `5m` | Leader GC interval for `actor_snapshots` & `golden_snapshots` |
| `-snapshot-max-total-bytes` | `10Gi` (Decision #3: soft watermark inside `20Gi` PVC) | Soft cap on total `ready` `actor_snapshots`; exceeding evicts oldest inactive actors to `volumes` fallback |

*(New `ccs-runtime-agent` flags in M3: `-kata-enabled=true`, `-kata-qemu-bin=/opt/kata/bin/qemu-system-x86_64`, `-kata-kernel=/opt/kata/share/kata-containers/vmlinuz.container`, `-kata-initrd=/run/ccs-runtime/kata-initrd.img`, `-kata-base-rootfs=/run/ccs-runtime/image-rootfs.ext4`, `-kata-migration-mode=exec-zstd`, `-kata-shared-dir=/run/kata-containers/shared/sandboxes`, `-kata-qmp-dir=/run/ccs-qemu`, `-kata-default-vcpus=2`, `-kata-default-mem-mb=1024`, `-kata-overlay-disk-mb=2048`, `-kata-workspace-disk-mb=4096`.)*

#### 7. New / Updated Manifests & Scripts
- `k8s/runtimeclass-gvisor.yaml` *(created & verified in M0)*
- `k8s/microvm/runtimeclass-kata-qemu.yaml` *(verified in M0; retains `sandbox.microvm=true:NoSchedule` toleration, no node taint on single-node fnOS)*
- `k8s/claude-sandbox-template-gvisor.yaml` & `k8s/claude-sandbox-warmpool-gvisor.yaml` *(completed & live in M1; `replicas: 2`, `100.64.0.0/10` egress block)*
- `k8s/claude-sandbox-template-kata.yaml` & `k8s/claude-sandbox-warmpool-kata.yaml` *(completed & live in M1; `replicas: 1`, `100.64.0.0/10` egress block)*
- `k8s/claude-sandbox-holder-template.yaml` & `k8s/claude-sandbox-holder-warmpool.yaml` *(completed & live in M2)*
- `k8s/worker-pools-configmap.yaml` *(M3 update: change `claude-sandbox-pool-holder` `runtime_class` from `gvisor` to `"*"` so both `gvisor` and `kata-qemu` share the Holder WarmPool)*
- `k8s/runtime-agent-daemonset.yaml` *(completed in M2; M3 adds TWO hostPath mounts — `/dev/net/tun` [`CharDevice`, for Kata TAP creation] and `/run/kata-containers` [`DirectoryOrCreate`, `mountPropagation: HostToContainer`, for native Kata `ApplyRootfsDiff`] — plus the `-kata-*` CLI flags above; still NO `/vol2/ccs-snapshot-cache` mount per Decision #3)*
- `gateway/k8s/gateway.yaml` *(M1/M2 complete; no new RBAC required in M3)*
- `scripts/build-kata-initrd.sh` *(new in M3)*: builds reproducible minimal `kata-initrd.img` (`busybox` static + `/init` implementing the 9-step boot sequence in §4.3.2, `CCS_KATA_INIT_VERSION=v1`) and validates its SHA-256.
- `deploy/fnos/build-assets.sh` *(M3 addition)*: runs `scripts/build-kata-initrd.sh` to bundle `kata-initrd.img` into the fnOS asset archive alongside `runtime-agent.tar` (and supports generating `image-rootfs.ext4` via `mke2fs -d` or building it at deploy time on fnOS from the already-extracted `/var/lib/ccs-runtime/image-rootfs` directory).
- `deploy/fnos/deploy-platform.sh` *(M3 addition)*: installs `/var/lib/ccs-runtime/kata-initrd.img` (`0644`), generates `/var/lib/ccs-runtime/image-rootfs.ext4` (`mke2fs -t ext4 -O ^has_journal -m 0 -d /var/lib/ccs-runtime/image-rootfs`, `0444`, atomic rename) whenever the sandbox image changes, verifies `/dev/net/tun` + `tun`/`kvm`/`xfrm_user` modules, backs up prior manifests/assets before applying updated `worker-pools-configmap.yaml` and `runtime-agent-daemonset.yaml` under `/var/backups/ccs-m3/`, and waits for rollout.
- `deploy/fnos/validate-runtimes.sh` *(M3 addition)*: asserts `/dev/net/tun`, `/var/lib/ccs-runtime/kata-initrd.img`, `/var/lib/ccs-runtime/image-rootfs.ext4`, and `ccs-runtime-agent` `/v1/runtime/info` reporting both `supports_memory.gvisor == true` and `supports_memory["kata-qemu"] == true`.

### 6.5 Test & Benchmark Hooks
- **Unit test fake**: `FakeNodeAgentClient` with injectable failure modes (`ErrVersionMismatch`, `ErrCorruptSnapshot`, `ErrTimeout`, `Latency`) and `FakeDriver` so all state-machine and fallback tests run in <1s without K8s/KVM.
- **Prometheus Metrics** (`gateway/metrics/metrics.go` — upgrade `Observe` or add bucketed histograms for P50/P95/P99):
  - `ccs_actor_resume_duration_seconds{runtime_class, fidelity, cache_hit}`
  - `ccs_actor_checkpoint_duration_seconds{runtime_class, fidelity}`
  - `ccs_actor_snapshot_bytes{runtime_class, fidelity}`
  - `ccs_actor_restore_fallback_total{from, to, reason}`
  - `ccs_actor_checkpoint_failures_total{runtime_class, reason}`
  - `ccs_actor_ctfi_seconds{runtime_class, path}` (Turn submit → first `turn.started` / `assistant.text.delta` event)
  - `ccs_workers_active{runtime_class, mode}` & `ccs_actors_by_status{status}`

---

## 7. Testing, Validation, and Acceptance Criteria

### 7.1 Unit & Integration Tests (`go test ./...`)
1. **Store CAS & Migration Tests** (`gateway/store/memory_test.go`, `postgres_test.go`):
   - `0012_substrate_runtime.sql` idempotency on fresh DB and on DB upgraded from `0011_actors.sql`.
   - `MarkActorSuspendedWithSnapshot`, `ListPrunableActorSnapshots` (respecting `actors.last_snapshot_id` & fork `parent_snapshot_id` references).
2. **Pool Resolution & Compatibility Tests** (`gateway/runtime/`):
   - Precedence `Session override → Agent → Platform default`; `runc` rejected when `-allow-runc=false`.
   - `ResolveHolderFor(runtimeClass)` supports `runtime_class: "*"` on `mode: holder` pools for both `gvisor` and `kata-qemu`, while continuing to reject `"*"` on `mode: native` pools.
   - Every compatibility mismatch field (`supports_memory`, `arch`, `runtime_class`, `runtime_version`, `image_digest`, `sandbox_config_hash`, `checkpoint_version`) correctly rejects memory restore.
3. **Actor Lifecycle, Runtime Mutation & Fallback Chain Tests** (`gateway/actor/manager_test.go`, `gateway/api/runtime_test.go`):
   - `memory` → `rootfs` → `volumes` → `cold` fallback sequence emits `actor.restore_fallback` and succeeds when `allow_fallback=true`, fails turn when `allow_fallback=false` (covered for both `gvisor` and `kata-qemu`).
   - `kata-qemu` memory restore returns `NeedsWorkspaceSync=true`, `NeedsAgentHomeHydrate=false`, and `HydratedWorkspaceVersion=0`; `kata-qemu` warm reuse returns `NeedsWorkspaceSync=false` when workspace version matches.
   - Uncommitted/failed turn NEVER calls `NodeAgent.Checkpoint` and preserves prior `last_snapshot_id`.
   - Failed idle checkpoint leaves `last_snapshot_id` stale-detected on next turn (`checkpoint_version` mismatch), forcing safe `rootfs`/`volumes` fallback instead of reviving stale RAM.
   - `PATCH /v1/sessions/{id}/actor`: enforces owner/admin auth (`403`), rejects active turns (`409`), suspends warm idle worker cleanly, invalidates prior `memory` snapshot on `runtime_class` switch (`gvisor ↔ kata-qemu`), emits `actor.update` audit entry, and does not mutate unrelated actors or parent `Agent`.
   - Golden snapshot used on Turn 1; skipped if incompatible (M4).
4. **Runtime-Agent M2 + M3 Unit Tests** (`cmd/runtime-agent/*_test.go`):
   - **QMP client (`qmp_test.go`)**: Unix-socket mock QMP server covering capability handshake, `stop`/`cont`/`quit`, `query-status`, `query-migrate` polling (active → completed, failed error propagation, context timeout), `exec:zstd` URI formatting, and `mapped-ram` dual-side `migrate-set-capabilities`.
   - **Kata CLI, PCI & `HardwareProfile` (`driver_kata_test.go`)**: deterministic `pci=v1` slot assignment (`0x4`/`0x5`/`0x6`/`0x7`), `-machine q35,accel=kvm` + `-cpu host,pmu=off`, absence of `virtio-serial`/`vhost-vsock`, `-incoming defer` on restore, `runtime_version` formatting, and strict `HardwareProfile` equality (mismatch on any single field returns `hardware_profile_mismatch`).
   - **Sparse disk & whiteout fallback helpers (`driver_kata_test.go`, `rootfs_diff_test.go`)**: sparse ext4 creation/compression/decompression round-trip, `tarArchiveArgs` + `applyRootfsDiffTar` whiteout (`0:0` char device → `unlink`), opaque directory (`trusted.overlay.opaque=y` → directory clear + no xattr leak), file additions/overwrites/deletions, and `.wh.*` non-leakage.
   - **Multi-driver `StateStore`, `Reconcile`, cgroup, & TAP netns (`state_test.go`, `main_test.go`, `cgroup_test.go`, `netns_test.go`)**: backwards-compatible load of M2 `version: 1` gVisor-only JSON state files alongside M3 `kata` records; multi-driver `Reconcile` union invariant (live gVisor sandboxes never swept by Kata reconcile and vice versa; dead QEMU PID + stale QMP socket cleaned up cleanly); Holder-slice cgroup path resolution + `memory.max` (`guest_mem_mb + 256MiB` headroom) calculation; TAP interface name/1:1 DNAT+SNAT argument generation.

### 7.2 Live Validation (Local KVM & fnOS)
1. **Runtime isolation verification** (both `gvisor` and `kata-qemu` — PASSED in M1/M2; extended in M3):
   ```bash
   ./deploy/fnos/validate-runtimes.sh
   # Verifies:
   # - Host modules: xfrm_user, kvm/kvm_{amd,intel}, vhost_vsock, vhost_net, tun loaded; /dev/net/tun exists; K3S_DATA_DIR=/vol2/rancher/k3s crictl handlers registered
   # - Containerd overlayfs snapshotter root and snapshots/*/fs dirs are mode 0755 (fnOS trimacl fix)
   # - Kata memory assets present: /var/lib/ccs-runtime/kata-initrd.img and /var/lib/ccs-runtime/image-rootfs.ext4
   # - ccs-runtime-agent /v1/runtime/info reports supports_memory.gvisor=true AND (in M3) supports_memory["kata-qemu"]=true
   # - gVisor pod: uname -r == 4.19.0-gvisor (!= host 6.18.18.c1186-trim), dmesg has Starting gVisor..., DNS & /tmp mkdir work, 100.64/10 & postgres:5432 & rustfs:9000 & runtime-agent:9443 & nodeIP:6443 blocked, gateway:8080/18080 & api.deepseek.com:443 allowed
   # - Kata pod: uname -r == 6.12.13 (!= host), /dev/kvm absent inside guest, DNS & /tmp mkdir work, same NetworkPolicy rules enforced
   ```
2. **M2-0 Preflight Gate (COMPLETE — 2026-12-19)**:
   - Completed on fnOS (`docs/agent-substrate-m2-preflight-notes.md`), selecting Candidate 1 (`overlay2=none` + host ext4 `overlayfs` `upperdir` + OCI `tmpfs` `/tmp`), followed by M2 + M2 hardening live validation (`docs/agent-substrate-m2-validation-notes.md`, `docs/agent-substrate-m2-hardening-notes.md`).
3. **M3-0 Preflight Gate (Mandatory before coding `driver_kata.go` — §4.3.6)**:
   - Execute the full M3-0 preflight checklist (§4.3.6) on fnOS with the real `claude-code-sandbox` image, `kata-initrd.img`, `image-rootfs.ext4`, Holder-Pod netns/cgroup, real DeepSeek LLM turn, QMP checkpoint/restore, whiteout/opaque verification, native Kata `ApplyRootfsDiff` test, and state-reconcile dry-run.
   - Record all measured sizes, timings, and decision-rule outcomes in `docs/agent-substrate-m3-preflight-notes.md` (mandatory M3 acceptance artifact).
4. **End-to-End Memory Snapshot Round-Trip Test (`gvisor` [PASSED in M2] & `kata-qemu` [M3])**:
   - Create Session with `runtime_class=<gvisor|kata-qemu>`, `fidelity=memory`, `idle_ttl=5s` (via test agent config).
   - **Turn 1** (mock AND real DeepSeek Claude harness):
     - Write `/workspace/shared.txt = "v1"`, `/agent-home/state.txt = "home1"`, `/tmp/claude-1000/ephemeral.txt = "tmp1"`, `/var/tmp/m3-probe-dir/root.txt = "root1"`, delete a base-image file (whiteout test), and recreate a base-image directory (opaque dir test).
     - Start a persistent background process (e.g., detached listener/counter holding a random token in RAM/env and writing PID to `/tmp/bg.pid`).
   - Wait `> IdleTTL + ReapInterval`: assert SSE stream emits `actor.checkpointing` → `actor.checkpointed` → `actor.suspended`, `kubectl get sandboxclaims` shows **0 claims**, `ps aux | grep qemu-system-x86_64` shows **0 leaked Holder QEMU processes**, and `actor_snapshots` row has `status='ready'`, `fidelity='memory'`, `size_bytes < 350 MiB`.
   - **External workspace mutation while suspended**: Using a *second* session on the same `workspace_id` (or `POST /v1/workspaces/{id}/files/shared.txt`), update `/workspace/shared.txt = "v2"`.
   - **Turn 2**:
     - Assert `actor.resumed` reports `restored_fidelity="memory"`, `reused=false` (new Holder Pod!), `cache_hit=false` (direct RustFS/S3 fetch per Decision #3).
     - Assert inside sandbox:
       1. `server.mjs` PID and background process from Turn 1 are STILL ALIVE (`kill -0 $(cat /tmp/bg.pid)` succeeds / token counter intact) → proves **RAM + process restore**!
       2. `/tmp/claude-1000/ephemeral.txt == "tmp1"`, `/var/tmp/m3-probe-dir/root.txt == "root1"`, `/agent-home/state.txt == "home1"`, deleted file stays absent, opaque dir stays clean, and zero `.wh.*` / `0:0` char devices leaked → proves **rootfs + `/tmp` + `/agent-home` + whiteout/opaque restore**!
       3. `/workspace/shared.txt == "v2"` → proves **shared workspace CAS reconciliation overrode stale `/workspace`**!
   - **Fallback verification (`kata-qemu`)**:
     - Simulate `runtime_version` mismatch (or `hardware_profile` mismatch) with `allow_fallback=true` → verify `memory → rootfs` (preserving `/var/tmp/m3-probe-dir/root.txt` and deletions in the native `kata-qemu` Pod per §4.3.5, or clean fallback to `volumes` if Plan C) completes the turn transparently.
     - Repeat with corrupt `qemu/vm-state.zst` → verify fallback succeeds.
     - Repeat with `allow_fallback=false` → verify turn fails explicitly with mismatch/corrupt reason and zero leaked claims/QEMU processes.
   - **`PATCH /v1/sessions/{id}/actor` bidirectional live check (M3)**: Switch an actor's `runtime_class` `gvisor → kata-qemu → gvisor` (with `fidelity=memory`) while idle/suspended; verify prior memory snapshot is invalidated on each switch, next turn boots fresh / resumes cleanly on the target runtime class, and active-turn PATCH returns `409`.
   - **M1/M2 Regression & GC Hygiene (M3)**: Re-run `gvisor` memory round-trip + `validate-runtimes.sh` to verify zero regression to M1/M2; verify leader GC (`keep=1`, `stale-ttl=1h`, `10Gi` watermark) prunes superseded Kata snapshots from RustFS.
5. **Warm-Actor Fork Round-Trip Test (Decision #4, M4)**:
   - Run Turn 1 on a `memory`-fidelity actor (leaving a background process alive and actor in `running` + idle state).
   - Call `POST /v1/sessions/{id}/fork` while source actor is warm idle → assert source actor checkpoints & suspends first (`actor.checkpointed` → `actor.suspended`), and forked actor inherits the new immutable `asnap_...`.
   - Submit Turn 1 on the forked session → assert forked sandbox restores the live background process from source Turn 1 while using its own isolated forked `/workspace`.

### 7.3 Crash, Corruption, Multi-Replica, & Rollback Validation
1. **Runtime version / hardware profile bump test**: Change `ccs-runtime-agent` reported version (or `hardware_profile`) while an actor is suspended → submit Turn → assert `actor.restore_fallback` (`reason="runtime_version_mismatch"` or `"hardware_profile_mismatch"`), turn succeeds via `rootfs`/`volumes`, next suspend creates new memory snapshot on the new version.
2. **Corrupt snapshot test**: Overwrite/delete `pages.img.zst` (gVisor) or `qemu/vm-state.zst` / `fs/overlay-home.ext4.zst` (Kata) in RustFS → submit Turn → assert checksum/fetch error triggers `actor.restore_fallback` and turn succeeds.
3. **Gateway crash mid-checkpoint / mid-resume**: `kubectl delete pod <gateway-pod> --force` during `suspending` / `resuming` → assert surviving replica + leader reaper recovers actor to `suspended` within `<= 2.5m` with **zero** leaked `SandboxClaim`s, `runsc` processes, `qemu-system-x86_64` processes, `tap-*` devices, cgroups, or `/run/ccs-work` dirs.
4. **`ccs-runtime-agent` Pod force-delete with warm Kata VM (M3)**: While a `kata-qemu` memory actor is `running` + warm idle (and optionally alongside a warm `gvisor` memory actor), run `kubectl delete pod -l app=ccs-runtime-agent --force --grace-period=0`. Assert:
   - The restarted `ccs-runtime-agent` loads `/run/ccs-work/.state/sandboxes.json` (`version: 1`), verifies the live `qemu-system-x86_64` PID + QMP `query-status` (and live `runsc` container), adopts both without killing either, and preserves their Holder-slice cgroups and TAP/veth netns.
   - A subsequent Turn 2 (warm reuse) AND subsequent idle checkpoint + suspend + Turn 3 restore succeed cleanly.
   - Killing a Holder Pod while `ccs-runtime-agent` is down causes the restarted agent's `Reconcile` + Pod-watch sweep to terminate the orphan QEMU process and remove its QMP socket, TAP/netns, cgroup, and workdir.
5. **2-Replica concurrency test**: Send Turn 1 to Replica A, wait for idle, send Turn 2 to Replica B (port-forward/pod IP) → assert claim adoption succeeds; race Turn submission against leader `Reap` → assert PostgreSQL CAS serializes cleanly with zero lost turns or double claims.
6. **Pre-deploy backup & M3 → M2 rollback expectation**: Before deploying M3 on fnOS, `deploy/fnos/deploy-platform.sh` backs up existing `worker-pools-configmap.yaml`, `runtime-agent-daemonset.yaml`, and prior `runtime-agent` image tag under `/var/backups/ccs-m3/`. Rolling back to M2 (or disabling `-kata-enabled=false`) leaves all M1/M2 `gvisor` memory actors and native `kata-qemu` `rootfs`/`volumes` actors working cleanly, while any suspended `kata-qemu` `memory` actors degrade safely to `rootfs`/`volumes` on their next turn (`allow_fallback=true`).

### 7.4 Quantitative Acceptance Criteria & SLO Targets (fnOS 16C / 30GiB, `20Gi` RustFS PVC, No Local Cache)

| Metric | Target (`gvisor`) | Target (`kata-qemu`) | Measurement Method |
|---|---|---|---|
| **Warm Reuse Resume (P50 / P95)** | < 150ms / < 300ms | < 150ms / < 300ms | `ccs_actor_resume_duration_seconds{fidelity="warm"}` |
| **Memory Resume — Direct RustFS/S3 (P50 / P95 / P99)** | < 1.0s / < 2.0s / < 3.0s | < 1.8s / < 3.5s / < 4.5s | `ccs_actor_resume_duration_seconds{fidelity="memory",cache_hit="false"}` *(future local-cache target: <500ms / <1.2s P95)* |
| **Golden Snapshot First-Turn CTFI — Direct RustFS/S3 (P95, mock harness)** | < 1.5s | < 2.8s | `ccs_actor_ctfi_seconds{path="golden"}` *(future local-cache target: <600ms / <1.2s)* |
| **Rootfs / Volumes Cold Resume (P95)** | < 1.5s | < 3.0s | `ccs_actor_resume_duration_seconds{fidelity="volumes"}` |
| **Memory Checkpoint Duration (idle `server.mjs`, P95)** | < 2.5s | < 4.5s | `ccs_actor_checkpoint_duration_seconds` |
| **Compressed Memory Snapshot Size (idle `server.mjs`)** | < 150 MiB | < 350 MiB | `ccs_actor_snapshot_bytes` |
| **Resident / Suspended Density (fnOS 30GiB RAM, `20Gi` RustFS PVC, `keep=1`)** | ≥ 4 concurrent active + ≥ 50 suspended | ≥ 3 concurrent active + ≥ 25 suspended | Live soak test (`verify.sh` loop) |
| **`20Gi` RustFS PVC Storage Hygiene (50 suspend/resume cycles)** | Total `actor_snapshots` ≤ `10Gi` watermark | Total `actor_snapshots` ≤ `10Gi` watermark | Leader GC (`keep=1`, `stale-ttl=1h`, watermark eviction) |
| **Turn Success Rate Under Fault Injection** | 100% (with `allow_fallback=true`) | 100% (with `allow_fallback=true`) | Fault suite §7.3 |
| **Orphan Resource Leak Rate (after 50 cycles + 5 kills)** | 0 leaked claims / `runsc` / `qemu` | 0 leaked claims / `runsc` / `qemu` | `kubectl get sandboxclaims` + `ps aux` + `runsc list` |

---

## 8. Phased Implementation Plan, Risks, and Resolved Decisions

### 8.1 Phased Milestones & File-Level Breakdown (for CodeBuddy)

#### Milestone M0 — Bring-Up & Runtime Verification Probes (**COMPLETE — 2026-12-19**)
**Status**: Completed and validated on fnOS (`docs/agent-substrate-m0-probe-notes.md`).
- Delivered & passed: `deploy/fnos/install-gvisor.sh`, `deploy/fnos/install-kata.sh` (including `xfrm_user` + KVM/vhost persistence in `/etc/modules-load.d/kata.conf`), `deploy/fnos/validate-runtimes.sh` (PASS in 8.5s), `k8s/runtimeclass-gvisor.yaml`, `k8s/microvm/runtimeclass-kata-qemu.yaml` (single-node labels applied, no taint, toleration retained).
- Verified: containerd `2.3.7-k3s1` `version = 3` + `config-v3.toml.tmpl`, `runsc release-20261214.0` checkpoint/restore PASS, QEMU `9.1.2 (kata-static)` `mapped-ram` + `exec:zstd` + sparse ext4 `virtio-blk` PASS, `virtiofsd 1.13.0` migration PASS (with warning), effective CPU model `host`.

#### Milestone M1 — Multi-Runtime Abstraction & Dual WarmPools (**COMPLETE & APPROVED — 2026-12-19**)
**Status**: Implemented, reviewed, and live-validated on fnOS (`docs/agent-substrate-m1-validation-notes.md`).
- **Delivered**: `0012_substrate_runtime.sql`, `gateway/contracts/runtime.go`, `gateway/runtime/registry.go` (`PoolRegistry`), store/directory/API runtime & fidelity resolution + legacy `runc → gvisor` actor backfill on startup, `ResumeResult` warm-reuse fast path, dual native `SandboxTemplate` + `SandboxWarmPool` (`gvisor` default `replicas: 2`, `kata-qemu` opt-in `replicas: 1`, `100.64.0.0/10` egress block, legacy pool untouched), `k8s/worker-pools-configmap.yaml`, and updated fnOS scripts (`build-assets.sh` GitHub `gvisor-x86_64.tar.bz2` + `gvisor-bin/`, `deploy-platform.sh` containerd snapshot `0755` normalization + `xfrm_user` check, `install-gvisor.sh` `overlay2="none"`, `validate-runtimes.sh` NetworkPolicy + `0755` + `/tmp` `mkdir` checks).
- **Verified**: `go test -count=1 ./...` and `go vet ./...` pass; fnOS live validation passed real DeepSeek LLM turns on both `gvisor` and `kata-qemu`, cross-replica warm reuse (replica A → replica B, same `worker_id`/Pod), fork inheritance (`gvisor/rootfs`), `400` rejection of `runc`/`memory` in M1, and full `validate-runtimes.sh` PASS.

#### Milestone M2 — M2-0 Preflight + `ccs-runtime-agent` + gVisor `memory` Checkpoint/Restore + Hardening (**COMPLETE & APPROVED — 2026-12-19**)
**Status**: Implemented, hardened, reviewed, and live-validated on fnOS (`docs/agent-substrate-m2-preflight-notes.md`, `docs/agent-substrate-m2-validation-notes.md`, `docs/agent-substrate-m2-hardening-notes.md`).
- **Delivered**:
  - **M2-0 Preflight**: Selected Candidate 1 (`overlay2=none` + host ext4 `overlayfs` `upperdir` + OCI `tmpfs` `/tmp`, `rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp`).
  - **Core M2**: `server.mjs` (`/v1/runtime/info`, `/v1/runtime/quiesce`, `/v1/runtime/warmup`, incremental `/v1/workspace/hydrate`); `cmd/runtime-agent/` (`main.go`, `netns.go`, `driver.go`, `driver_gvisor.go`, `s3.go`, `Dockerfile`); `gateway/runtime/client.go` (`NodeAgentClient` + `FakeNodeAgentClient` + compat checker); `gateway/actor/manager.go` (Holder-Pod Turn-1 boot, memory restore, idle checkpointing, `memory → rootfs → volumes → cold` fallback, stale recovery, `ReapSnapshots` with `keep=1`, `stale-ttl=1h`, `10Gi` watermark); `PATCH /v1/sessions/{id}/actor`; `gateway/metrics/metrics.go`; Holder WarmPool + `k8s/runtime-agent-daemonset.yaml` + fnOS deploy integration.
  - **M2 Hardening (all 3 fixes live-validated)**: (1) Holder-Pod cgroup-slice placement via absolute cgroupfs OCI path + `verifySandboxCgroup`; (2) atomic `version: 1` persistent state at `/run/ccs-work/.state/sandboxes.json` (`0600`) + startup `Reconcile` adopting live sandboxes across `ccs-runtime-agent` Pod force-deletes and sweeping orphans; (3) full overlayfs whiteout (`0:0` char dev) & opaque directory (`trusted.overlay.opaque=y`) preservation across capture, memory restore, and native `ApplyRootfsDiff` fallback.

#### Milestone M3 — M3-0 Preflight + Kata + QEMU `memory` Snapshot/Restore (**NEXT — STOP & REVIEW GATE BEFORE M4**)
> **Execution gate**: CodeBuddy MUST execute **M3-0** on fnOS and record all measured results, disk/snapshot sizes, and deterministic decision-rule outcomes in **`docs/agent-substrate-m3-preflight-notes.md`** **before** implementing `driver_kata.go`, then pause for stop-and-review after M3 before starting M4.

**Step M3-0 (Mandatory Preflight Gate on fnOS — §4.3.6)**:
- Build `kata-initrd.img` (`scripts/build-kata-initrd.sh`) and `image-rootfs.ext4` (`mke2fs -d` from real `claude-code-sandbox` image), boot QEMU `9.1.2` (`-machine q35,accel=kvm -cpu host,pmu=off`, `pci=v1`, TAP in Holder-like netns, Holder-slice cgroup), and verify all 10 M3-0 assertions in §4.3.6 (real DeepSeek LLM turn, UID 1000, `/tmp` & `/var/tmp` `mkdir`/writes, whiteouts/opaque dirs, background process, quiesce + `exec:zstd` QMP migrate [with `mapped-ram` fallback rule], fresh-Holder restore preserving PID/RAM/overlay/whiteouts + reconciling mutated `/workspace` CAS, snapshot size < 350 MiB, native Kata Pod `ApplyRootfsDiff` verification, and state reconcile/cgroup cleanup dry-run).
- Record results in `docs/agent-substrate-m3-preflight-notes.md` and pin verified `mig`, kernel/initrd hashes, `pci=v1`, and `rootfs_apply_mode` before coding `driver_kata.go`.

**Goal**: Feature parity for `kata-qemu` `memory` suspend/resume via the shared Holder-Pod WarmPool (`runtime_class: "*"`) and multi-driver `ccs-runtime-agent`, streaming directly to/from RustFS/S3 (`20Gi` PVC, no node-local cache), with full `memory → rootfs → volumes → cold` fallback chain and zero regressions to M1/M2 `gvisor`.

**Concrete File / Task Breakdown for CodeBuddy**:
1. **Guest boot initrd & disk packaging**:
   - `scripts/build-kata-initrd.sh` (new): reproducible minimal `kata-initrd.img` (`busybox` static + 9-step `/init` script, `CCS_KATA_INIT_VERSION=v1`) mounting `vda` (RO base ext4), `vdb` (`overlay-home.ext4`), `vdc` (`workspace.ext4`), guest kernel `overlayfs`, `/tmp` `tmpfs`, fixed IP/MAC/gateway/DNS, and launching UID 1000 `/entrypoint.sh`.
   - `deploy/fnos/build-assets.sh`: invoke `scripts/build-kata-initrd.sh` and bundle `kata-initrd.img` into the fnOS asset tarball (with `runtime-agent.tar` rebuilt with `e2fsprogs`).
   - `deploy/fnos/deploy-platform.sh`: install `/var/lib/ccs-runtime/kata-initrd.img` (`0644`), build `/var/lib/ccs-runtime/image-rootfs.ext4` (`mke2fs -t ext4 -d`, `0644`, atomic rename), assert `/dev/net/tun` + `tun`/`kvm`/`xfrm_user`, back up M2 manifests under `/var/backups/ccs-m3/`, and apply updated ConfigMap/DaemonSet.
   - `deploy/fnos/validate-runtimes.sh`: assert `/dev/net/tun`, `kata-initrd.img`, `image-rootfs.ext4`, and `ccs-runtime-agent` `/v1/runtime/info` reporting `supports_memory["kata-qemu"] == true` alongside `gvisor`.
2. **`ccs-runtime-agent` multi-driver refactor + Kata driver**:
   - `cmd/runtime-agent/Dockerfile`: add `e2fsprogs` (`mkfs.ext4`).
   - `cmd/runtime-agent/state.go` (new — extracted from `driver_gvisor.go`): shared atomic `version: 1` `StateStore` (`SandboxRecord` + optional `Kata *KataState`), strictly backwards-compatible with M2 gVisor state files.
   - `cmd/runtime-agent/cgroup.go` & `cmd/runtime-agent/rootfs_diff.go` (new — extracted shared helpers from `driver_gvisor.go`): Holder-slice cgroup placement (`CLONE_INTO_CGROUP` / `CgroupFD` + `verifyProcessCgroup`) and M2 hardened whiteout/opaque `tarArchiveArgs`/`applyRootfsDiffTar`.
   - `cmd/runtime-agent/netns.go`: preserve M2 gVisor helpers untouched; add `setupFixedIPTapNetns` (`tap-<id8>` inside Holder netns, `lo` UP, `169.254.200.1/30 ↔ 169.254.200.2/30`, 1:1 DNAT/SNAT) and `cleanupFixedIPTapNetns`.
   - `cmd/runtime-agent/driver.go` & `cmd/runtime-agent/main.go`: register `drivers map[string]Driver` (`gvisor` + optional `kata-qemu`), merge `Probe()` into `NodeRuntimeInfo` (`Versions` + `SupportsMemory`), route `BootFresh`/`Restore`/`Checkpoint`/`Destroy`/`ApplyRootfsDiff` by `runtime_class` / `StateStore`, and run two-phase startup `Reconcile` (union of live sandboxes across all drivers before shared orphan sweep) + shared K8s Holder Pod-watch teardown.
   - `cmd/runtime-agent/qmp.go` (new): typed QMP JSON-RPC client over Unix socket (`/run/ccs-qemu/<id>.qmp`).
   - `cmd/runtime-agent/driver_kata.go` (new): QEMU `9.1.2` launcher (`-machine q35,accel=kvm,usb=off,vmport=off -cpu host,pmu=off`, `pci=v1`, no `virtio-serial`/`vhost-vsock`), `HardwareProfile` builder/validator, sparse ext4 creation/compression/decompression, `exec:zstd` (and `mapped-ram` dual-side) checkpoint/restore, RO loop mount (`loop,ro,noload`) extraction of `fs/rootfs-upper.tar.zst` (whiteouts/opaque preserved), native Kata Pod `ApplyRootfsDiff` via `/proc/<virtiofsd-pid>/root/<cid>/rootfs` (§4.3.5), `CLONE_INTO_CGROUP` placement, and QEMU PID/QMP `Reconcile`.
   - `cmd/runtime-agent/*_test.go`: unit tests per §7.1 item 4 (`qmp_test.go`, `driver_kata_test.go`, `state_test.go`, `main_test.go`, `cgroup_test.go`, `netns_test.go`, `rootfs_diff_test.go`).
3. **Gateway & control plane**:
   - `gateway/runtime/registry.go`: allow `runtime_class: "*"` (or `""`) on `mode: holder` pools and add `ResolveHolderFor(runtimeClass)`.
   - `gateway/runtime/client.go`: parse `SupportsMemory`, support optional `RuntimeClass` on `DestroyRequest` and `PodUID` on `ApplyRootfsDiffRequest`, map `409 hardware_profile_mismatch` cleanly, extend `FakeNodeAgentClient`.
   - `gateway/actor/manager.go`: remove M2 gVisor-only guard, check `nodeInfo.SupportsMemory[rc]` + `ResolveHolderFor(rc)`, set `NeedsWorkspaceSync=true`/`NeedsAgentHomeHydrate=false`/`HydratedWorkspaceVersion=0` on `kata-qemu` memory restore, wire `ApplyRootfsDiff` for `kata-qemu` `memory → rootfs` fallback.
   - `gateway/api/api.go` (if gated): permit `fidelity: "memory"` for `kata-qemu` on session create and `PATCH /v1/sessions/{id}/actor`.
   - `gateway/runtime/*_test.go`, `gateway/actor/manager_test.go`, `gateway/api/runtime_test.go`: M3 unit tests per §7.1 items 2–3.
   - `server.mjs`: **no changes expected** (reuses M2 `/v1/runtime/quiesce`, `/healthz`, `/v1/runtime/info`, incremental `/v1/workspace/hydrate`).
4. **Kubernetes manifests**:
   - `k8s/worker-pools-configmap.yaml`: update `claude-sandbox-pool-holder` `runtime_class` to `"*"`.
   - `k8s/runtime-agent-daemonset.yaml`: add `/dev/net/tun` (`CharDevice`) and `/run/kata-containers` (`HostToContainer`) mounts + `-kata-*` flags (still no node-local cache mount per Decision #3).
5. **Acceptance**: `docs/agent-substrate-m3-preflight-notes.md` recorded, `go test -count=1 ./...` & `go vet ./...` pass, fnOS live M3 validation (§7.2 item 4 & §7.3 items 1–6: real LLM round-trip, version/profile/corrupt/`allow_fallback=false` fallback, bidirectional `PATCH gvisor ↔ kata-qemu`, `ccs-runtime-agent` force-delete with warm Kata VM + restart adoption, zero leaked QEMU/cgroups/TAP/workdirs/claims, GC/watermark, M1/M2 `gvisor` regression + `validate-runtimes.sh`) passes and is recorded in `docs/agent-substrate-m3-validation-notes.md`.

#### Milestone M4 — Golden Snapshots, Checkpoint-First Warm Fork, Pressure Eviction, and Hardening
**Goal**: Fast first-turn CTFI via Golden Snapshots, warm-actor checkpoint-then-fork (Decision #4), and `20Gi` PVC / 30GiB RAM density protection.
- `gateway/api/agents.go`: `POST /v1/agents/{id}/golden-snapshot`
- `gateway/actor/golden.go`: golden bake workflow + automatic invalidation on image/runtime change
- `gateway/api/fork_usage_audit.go` + `gateway/actor/manager.go`: `CheckpointAndSuspendForFork` for warm idle `memory` actors (Decision #4) + O(1) CoW snapshot reference for suspended actors
- `gateway/actor/manager.go` & `gateway/gc.go`: memory-pressure proactive idle eviction + `10Gi` RustFS watermark eviction to `volumes` fallback
- Benchmark harness script (`scripts/bench-substrate.sh`) verifying all §7.4 SLO targets.
- *(Post-M4 Future Expansion)*: Optional `ccs-rustfs-data` expansion (`50–100Gi`) + `cmd/runtime-agent/cache.go` node-local LRU cache for sub-second memory/golden restore.

---

### 8.2 Risks and Mitigations

| Risk | Severity | Status / Mitigation |
|---|---|---|
| **fnOS containerd `2.3.7` config schema (`v3`)** breaks k3s restart | High → **Mitigated (M0)** | Verified `version = 3` + `config-v3.toml.tmpl` with `{{ template "base" . }}` + backups under `/var/backups/ccs-containerd/`; `K3S_DATA_DIR=/vol2/rancher/k3s` set for `crictl`. |
| **fnOS missing `xfrm_user` kernel module** causes every Kata Pod to fail (`protocol not supported`) | High → **Mitigated (M0)** | `install-kata.sh` loads & persists `xfrm_user` (+ `kvm`, `kvm_amd\|intel`, `vhost_vsock`, `vhost_net`, `tun`) in `/etc/modules-load.d/kata.conf`; M1 `deploy-platform.sh` / `validate-runtimes.sh` assert modules remain loaded across reboots. |
| **gVisor `runsc` `overlay2` `mkdir` `EOPNOTSUPP` & checkpoint/restore rootfs mode** | High → **Mitigated (M2)** | M2-0 proved Candidate 1 (`overlay2=none` + host ext4 `overlayfs` `upperdir` + OCI `tmpfs` `/tmp`), live-validated in M2 and hardened with whiteout/opaque preservation, Holder-slice cgroup placement, and persistent state reconcile. |
| **Kata minimal `kata-initrd.img` / `image-rootfs.ext4` boot parity with native `claude-code-sandbox` image (M3)** | **High (Gate: M3-0)** | Differences in env vars, UID `1000` ownership, `/etc/resolv.conf` search domains, `/dev/pts`, or `overlayfs` mount options could break Claude CLI or gateway proxy DNS inside the QEMU VM. Mitigated by mandatory **M3-0 preflight** running a real DeepSeek LLM turn + `mkdir`/whiteout assertions on fnOS before coding `driver_kata.go`. |
| **Kata QEMU `exec:zstd` latency / stream size at `1024 MiB` guest RAM (M3)** | Medium **(Gate: M3-0)** | Idle `server.mjs` + guest kernel pagecache should compress to `< 350 MiB` in `< 4.5s`; if `exec:zstd` fails or misses targets during M3-0, deterministic decision rule (§4.3.6) switches to QMP `mapped-ram` (enabled on both source and destination) + host `zstd`. |
| **Native Kata Pod `virtio_fs_cache` coherence during host-side `ApplyRootfsDiff` (M3)** | Medium **(Gate: M3-0)** | Native Kata 3.14 Pods use `virtio_fs_cache = "auto"`; host-side writes to `/run/kata-containers/shared/sandboxes/*/mounts/<cid>/rootfs` might not be immediately visible inside the guest if cached. M3-0 explicitly tests visibility; deterministic fallback ladder (§4.3.5) tries `virtio_fs_cache = "none"` (Plan B-1), in-guest `kata-runtime exec` (Plan B-2), or skips `rootfs` diff cleanly to `volumes` (Plan C) without blocking `memory` fidelity. |
| **Multi-driver startup `Reconcile` sweeping the sibling driver's live sandboxes (M3)** | Medium | `main.go` runs `GVisorDriver.Reconcile` AND `KataDriver.Reconcile` first to build the combined live set of `sandbox_id`s, `netns` names, and `cgroup` paths before running the shared orphan sweeper; covered by unit tests and `ccs-runtime-agent` Pod force-delete validation (§7.3). |
| **Missing `/dev/net/tun` or `e2fsprogs` (`mkfs.ext4`) inside `ccs-runtime-agent` container (M3)** | Low | Explicitly add `e2fsprogs` to `cmd/runtime-agent/Dockerfile`, mount `/dev/net/tun` (`CharDevice`) in `k8s/runtime-agent-daemonset.yaml`, and assert both in `deploy-platform.sh` / `validate-runtimes.sh`. |
| **`RustFS` `20Gi` PVC fills up with memory snapshots (Decision #3)** | High | Tightened defaults: `-actor-snapshot-keep=1`, `-snapshot-stale-ttl=1h`, `-snapshot-gc-interval=5m`, `zstd` compression, and `-snapshot-max-total-bytes=10Gi` soft watermark that evicts oldest inactive actors' memory snapshots to `volumes` fallback. Future PVC expansion documented in §4.4.4. |
| **Kata QEMU `-cpu host` portability across heterogeneous hosts (Decision #5)** | Medium | Single-node fnOS uses `-cpu host,pmu=off` cleanly and pins `cpu=host` in `runtime_version` + `hardware_profile`. Future multi-node heterogeneous clusters require upgrading QEMU/Kata for `x86-64-v3` or pinning a common named model (`Skylake-Server`, etc.); any mismatch safely triggers fallback. |
| **Kata `virtiofsd` snapshot migration coupling** | Low *(corrected post-M0)* | M0-3 proved `virtiofsd 1.13.0` + QEMU `9.1.2` **completes** snapshot migration (with a path-collection warning). We still use `virtio-blk` sparse ext4 for `kata-qemu` `memory` fidelity to eliminate host-path coupling and migration-time path scanning; native `volumes`/`rootfs` pools keep `virtio-fs`. |
| **Stale memory snapshot revived after failed idle checkpoint** | High | Compare `actor_snapshots.checkpoint_version_at_capture == session_versions.checkpoint_version` before every memory restore; mismatch triggers safe `rootfs`/`volumes` fallback. |
| **Orphan `runsc` or `qemu` processes leaked after Holder Pod deletion or agent crash** | Medium | `ccs-runtime-agent` watches K8s Pods by UID and tears down any sandbox whose Holder Pod disappears; startup reconciliation adopts live sandboxes from `StateStore` (`version: 1`) and sweeps untracked processes in `/run/ccs-runsc`, `/run/ccs-qemu`, `/run/ccs-work`, `/run/netns`, and Holder-slice cgroups. |
| **fnOS `/vol2` `trimacl` causes `000`/`0700` permissions on containerd snapshots & `/vol2` dirs** | Medium → **Mitigated (M1)** | All binaries (`runsc`, `gvisor-bin/`, `/opt/kata`) and runtime assets (`/var/lib/ccs-runtime/`) live on root ext4; `deploy/fnos/deploy-platform.sh` normalizes `$DATA_DIR/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots` and `snapshots/*/fs` to `0755` (asserted by `validate-runtimes.sh`), fixing UID 1000 gVisor/Kata startup; any new directory under `/vol2` uses explicit `mkdir -m` + `chmod`. |
| **Host clock jump causes restored `server.mjs` timers/TLS to misbehave** | Low | Reset `lastActivity` on `/healthz`; short-lived per-turn tokens are issued *after* resume so expiry is always measured against current host time. |

---

### 8.3 Resolved Decisions & Open Questions

#### Binding Decisions (All Resolved)
| # | Decision | Resolution | Reflected In |
|---|---|---|---|
| **1** | **Default production runtime class on fnOS** | **`gvisor`** (`-default-runtime-class=gvisor`), with **`kata-qemu` opt-in per Agent**. | §2.2, §2.5, §6.4.6, §8.1 (M1) |
| **2** | **Memory-fidelity restore architecture** | **APPROVED**: Holder-Pod WarmPool (`runtime_class: "*"` in M3) + privileged `ccs-runtime-agent` host DaemonSet (with Turn-1 Holder-Pod boot for `memory` actors and in-Pod fixed-IP `169.254.200.2/30` 1:1 NAT). | §1.3, §2.3, §4.2, §4.3, §6.4 |
| **3** | **RustFS PVC & node-local snapshot cache** | **RustFS PVC stays `20Gi`; NO `10Gi` node-local cache** in M1–M4. All restores fetch from RustFS/S3; retention tightened (`keep=1`, `stale-ttl=1h`, `gc-interval=5m`, `10Gi` watermark); SLOs adjusted; future PVC + cache expansion documented. | §1.1, §1.2, §3.4, §4.4.4, §4.5.2, §6.4, §7.4, §8.1, §8.2 |
| **4** | **Fork semantics on warm idle `memory` actor** | **Checkpoint first, then fork**: `POST /v1/sessions/{id}/fork` triggers on-demand checkpoint + suspend on a warm idle `memory` actor, then forks O(1) CoW from the newly committed `asnap_...`. | §4.5.3, §6.4.2, §7.2, §8.1 (M4) |
| **5** | **`kata-qemu` CPU model** | Requested `x86-64-v3` with fallback to `host`; M0-3 proved QEMU `9.1.2` lacks `x86-64-v3` and Kata `3.14.0` has no `cpu_model` key (launches `-cpu host,pmu=off`). Effective model is **`host`**, recorded in `runtime_version` + `hardware_profile`; upgrade/named-model path documented. | §2.4, §3.3.2, §4.3.3, §4.4.2, §6.4.4, §8.1 (M3), §8.2 |
| **6** | **Default fallback policy** | **`allow_fallback: true`** default (`memory → rootfs → volumes → cold`); `allow_fallback: false` reserved for opt-in strict workloads. Always continue writing `/agent-home` tarballs on `CommitTurn`. | §2.2, §5.2.1, §5.3, §7.4 |
| **7** | **Execution scope & review gate** | **M0, M1, M2, and M2 Hardening are complete and approved**; next execution step is **M3 (starting with mandatory M3-0 preflight gate)**, followed by a stop-and-review gate before M4. | Header, §4.3.6, §8.1 |

#### Open Questions
None. All design decisions for M1–M4 remain resolved; CodeBuddy is unblocked to run the **M3-0 preflight gate** on fnOS, record findings in `docs/agent-substrate-m3-preflight-notes.md`, implement **M3** per the deterministic §4.3.6 decision rules, and pause at the post-M3 review gate before M4.
