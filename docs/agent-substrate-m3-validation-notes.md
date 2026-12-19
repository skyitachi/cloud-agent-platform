# Agent Substrate M3 Validation Notes — Kata Containers + QEMU Memory Snapshot/Restore

Date: 2026-12-19 (UTC) · Target: fnOS `192.168.0.112` (`k3s v1.37.3+k3s1`, containerd `2.3.7-k3s1`,
kernel `6.18.18.c1186-trim`, 16C/30GiB, kvm) · Branch: `skyitachi/actor-abstraction` · Scope: **M3 only**
(Kata/QEMU memory driver; M4 golden/warm-fork not started).

Machine-readable results: `docs/agent-substrate-m3-validation-results.json`
(`part1`, `part2`, `part3`, `final_consolidated`; raw logs on fnOS `~/m3-deploy/part*.log`,
`~/m3-deploy/validate-runtimes.log`).

## 1. M3-0 Preflight Outcome (pinned before `driver_kata.go`)

Full details and measurements: `docs/agent-substrate-m3-preflight-notes.md` and
`docs/agent-substrate-m3-preflight-results.json` (all 10 assertions / 30 checks passed, 0 failures,
0 escalations).

| Decision | Pinned value |
|---|---|
| Migration mode | **`exec-zstd`** (`QMP stop` + `migrate exec:zstd -1 -T2 > vm-state.zst`, restore `migrate-incoming exec:zstd -d -c`) |
| Rootfs fallback apply mode | **`host-virtiofs`** (write to `/proc/<virtiofsd-pid>/root/<cid>/rootfs`; `/run/kata-containers/shared/.../mounts/<cid>/rootfs` is empty on Kata 3.14) |
| Kata/QEMU runtime version | `kata=3.14.0+qemu=9.1.2+machine=q35+kernel=2023def758f3+initrd=7c6379b9eef0+cpu=host+mig=exec-zstd+pci=v1` |
| Guest kernel SHA-256 | `2023def758f394a3755b40f93176677165b76e5870885f87793234fd0111dd4c` (`/opt/kata/share/kata-containers/vmlinuz.container`, 6.12.13) |
| Initrd SHA-256 / version | `7c6379b9eef08255b5fd3f0ffa73de7dcab942aeb89ec8ebb89cd07a5399cc4f`, size 1,140,101 B, `CCS_KATA_INIT_VERSION=v1` |
| PCI layout | `pci=v1`: `pcie.0:0x4` virtio-net-pci (`02:cc:5a:00:00:01`, guest `169.254.200.2/30`), `0x5` drv_base RO ext4 (`ccs-base`), `0x6` drv_state 2048MiB ext4 (`ccs-state`), `0x7` drv_ws 4096MiB ext4 (`ccs-ws`) |
| Preflight measurements (1024MiB guest) | checkpoint quiesce 9ms, QMP migrate 3.03s (downtime 24ms), fs capture 0.89s, total 3.93s; restore decompress 0.74s, migrate-incoming 0.36s, total 1.28s; boot to `/healthz 200` 1.21s; real LLM turn 2.73s; compressed snapshot **135.79 MiB** |

Key verified implementation deviations reconciled into
`docs/agent-substrate-runtime-design.md`:
- Guest rootfs-upper is captured with `mount -o loop,ro,noload` (plain `ro` fails on dirty guest ext4 journal).
- Fresh sparse workspace/overlay ext4 `lost+found` is removed (`/init` + `debugfs -w -R 'rmdir lost+found'`)
  so UID 1000 `/workspace` hydration does not hit `EACCES`.
- Kata 3.14 valid `virtio_fs_cache` values are `auto|always|never` (`none` is rejected); host-virtiofs is
  coherent under `auto`.
- `/init` drops to UID 1000 via `setpriv --reuid=1000 --regid=1000 --clear-groups` (base image has `setpriv`).

## 2. Implementation Summary (files)

### New files
- `scripts/build-kata-initrd.sh` — reproducible minimal gzip/newc-cpio initramfs builder (static busybox +
  `/init`, fixed mtimes, deterministic SHA-256; optional preflight-only `ccs.root_exec_b64` root hook).
- `cmd/runtime-agent/state.go` — shared version-1 atomic `StateStore` (`0600`, temp+fsync+rename) for
  gVisor + Kata records (`KataState`, `HardwareProfile`, `PCIDevice`), M2 state compatibility.
- `cmd/runtime-agent/cgroup.go` — shared Holder-slice/cgroup helpers + `createKataCgroup`
  (guest+256MiB clamped to Holder slice `memory.max`, `swap.max=0`, `cpu.max`, `pids.max=4096`) +
  `verifyProcessCgroup` + cleanup.
- `cmd/runtime-agent/rootfs_diff.go` — extracted M2 hardened whiteout/opaque tar helpers
  (`--xattrs --xattrs-include=* --acls --numeric-owner`, char-dev/`.wh.*`/opaque interpretation).
- `cmd/runtime-agent/holder.go` — Holder Pod PID/volume/resolv.conf discovery (`readHolderResolv`).
- `cmd/runtime-agent/qmp.go` — typed QMP Unix-socket client (`DialQMP`, `Call`, `Stop`, `Cont`, `Quit`,
  `QueryStatus`, `SetCapability`, `Migrate`, `MigrateIncoming`, `QueryMigrate`, `WaitMigrate`, validated
  `exec:zstd` URIs).
- `cmd/runtime-agent/driver_kata.go` — full Kata/QEMU driver: fixed `pci=v1` QEMU args, hardware profile
  builder/strict validator (HTTP 409 `hardware_profile_mismatch`), sparse ext4 creation (`mkfs.ext4` +
  `debugfs`), sparse-preserving zstd decompress, `CLONE_INTO_CGROUP` (`UseCgroupFD`) launch in Holder netns,
  TAP/NAT netns setup, QMP `exec-zstd` (and `mapped-ram` fallback implementation) checkpoint/restore,
  RO loop capture of `fs/rootfs-upper.tar.zst`, native Kata `ApplyRootfsDiff` via
  `/proc/<virtiofsd-pid>/root/<cid>/rootfs`, idempotent `Destroy`.
- `cmd/runtime-agent/reconcile.go` — shared workdir/netns/cgroup sweeps + Kata `ReconcileState` /
  `SweepOrphans` (QEMU PID/cmdline/Holder Pod/QMP `query-status` rehydration and stale cleanup).
- Unit tests: `cmd/runtime-agent/{state,qmp,driver_kata,main,cgroup,netns,rootfs_diff}_test.go`,
  `gateway/runtime/m3_test.go`, `gateway/actor/manager_m3_test.go`,
  `gateway/api/runtime_m3_test.go`, `gateway/sandbox/manager_m3_test.go`.
- `docs/agent-substrate-m3-validation-notes.md` (this file) and `docs/agent-substrate-m3-validation-results.json`.

### Modified files
- `cmd/runtime-agent/driver.go` — multi-runtime `Driver` interface (`Class`, `ProbeInfo`, ...),
  `ErrHardwareProfileMismatch`, `ErrUnsupported`, optional `RuntimeClass` on `DestroyRequest`, `PodUID`/
  `PodName`/`Namespace` on `ApplyRootfsDiffRequest`.
- `cmd/runtime-agent/driver_gvisor.go` — shared `StateStore`, `ProbeInfo`, `ReconcileState` +
  `SweepOrphans` with protected-resource union; pinned M3 `KataRuntimeVersion` constant; M2 gVisor behavior
  preserved.
- `cmd/runtime-agent/main.go` — `drivers map[string]Driver`, merged `/v1/runtime/info`
  (`runtime_versions` + `supports_memory`), class-based routing/storage lookup, two-phase startup reconcile
  with shared orphan sweeps, `-kata-*` flags, clean driver error mapping (409/501/422/404).
- `cmd/runtime-agent/netns.go` — added fixed-IP TAP netns helpers (`setupFixedIPTapNetns`,
  `cleanupFixedIPTapNetns`, `kataTapName`); M2 gVisor veth netns untouched.
- `cmd/runtime-agent/Dockerfile` — `e2fsprogs` + `e2fsprogs-extra` (provides `mkfs.ext4`, `debugfs`).
- `gateway/runtime/registry.go` — wildcard `runtime_class: "*"`/empty holder pools (holder-only),
  `ResolveHolderFor(runtimeClass)`, exact holder precedence over wildcard.
- `gateway/runtime/client.go` — `SupportsMemory` parsing/compat check (`memory_unsupported`), 409
  `ErrHardwareProfileMismatch` mapping, `ClassDestroyer`/`DestroyWithClass`, `ApplyRootfsDiff` PodUID/
  PodName/Namespace, extended `FakeNodeAgentClient`, pinned `KataPinnedRuntimeVersion`.
- `gateway/actor/manager.go` — removed gVisor-only memory guard; `nodeSupportsMemory` +
  `ResolveHolderFor(rc)`; wildcard holder acceptance; Kata memory restore
  `NeedsWorkspaceSync=true`, `NeedsAgentHomeHydrate=false`, `HydratedWorkspaceVersion=0`; `ApplyRootfsDiff`
  fallback with Pod metadata; `hardware_profile_mismatch` fallback reason; class-preserving destroy.
- `gateway/sandbox/manager.go` — **live-validation fix**: delegate `SuspendWarmIdleActor` to the actor
  lifecycle manager. Previously the API's `PATCH /v1/sessions/{id}/actor` on a warm idle actor fell into the
  store-only fallback, releasing the DB worker but leaking the Holder sandbox/QEMU/claim; live test exposed
  this and it is now fixed/delivered and re-validated.
- `k8s/worker-pools-configmap.yaml` — shared Holder pool `runtime_class: "*"`.
- `k8s/runtime-agent-daemonset.yaml` — `/dev/net/tun` CharDevice, `/run/kata-containers` HostToContainer,
  and explicit `-kata-*` flags (including `-kata-qmp-dir=/run/ccs-qemu`).
- `deploy/fnos/build-assets.sh` — builds/bundles `kata-initrd.img` (+`.sha256`).
- `deploy/fnos/deploy-platform.sh` — `/dev/net/tun` assertion, installs `/var/lib/ccs-runtime/kata-initrd.img`
  (`0644`), builds `/var/lib/ccs-runtime/image-rootfs.ext4` (`mke2fs -O ^has_journal -m 0 -d`, `0444`,
  atomic, image-tag/digest keyed), backs up manifests under `/var/backups/ccs-m3/`, fixes SIGPIPE-safe
  `ctr images` listing under `pipefail`.
- `deploy/fnos/validate-runtimes.sh` — asserts `/dev/net/tun`, Kata initrd/base ext4 artifacts, and
  runtime-agent `/v1/runtime/info` `supports_memory.gvisor == true` and
  `supports_memory["kata-qemu"] == true`.
- `docs/agent-substrate-runtime-design.md` — M3-0 implementation reconciliation (host-virtiofs proc path,
  `loop,ro,noload`, `lost+found`, `virtio_fs_cache` valid modes, `e2fsprogs-extra`, exact QEMU machine/CPU
  flags, `-kata-qmp-dir`, fallback error code).
- `server.mjs` — unchanged.

## 3. Unit Tests / Vet

```
$ cd cmd/runtime-agent && go test -count=1 ./... && go vet ./...
ok  	runtimeagent	0.083s
(no vet output)

$ cd gateway && go test -count=1 ./... && go vet ./...
ok  	gateway/actor	0.012s
ok  	gateway/api	0.041s
ok  	gateway/auth	0.003s
ok  	gateway/broker	0.088s
ok  	gateway/channel/feishu	0.005s
ok  	gateway/directory	0.005s
ok  	gateway/llmproxy	0.005s
ok  	gateway/metrics	0.003s
ok  	gateway/runtime	0.010s
ok  	gateway/sandbox	0.009s
ok  	gateway/snapshot	0.007s
ok  	gateway/store	0.003s
ok  	gateway/workspace	0.044s
(no vet output)
```

Coverage includes QMP protocol/events/errors/migrate URIs, Kata CLI/PCI/profile validation/sparse zstd
roundtrip, shared state M2 compatibility/class union/corrupt handling, cgroup limits/headroom/process
verification, TAP naming/resolv parsing/Holder paths, rootfs path safety/overlay xattrs/zstd, probe merge
`supports_memory`, two-phase reconcile union preservation, error mapping, wildcard `ResolveHolderFor`,
409 mapping/wire fields/Fake extensions, Kata memory boot/restore flags, `memory_unsupported` / hardware
profile / corrupt / apply-unsupported fallback chain, `allow_fallback=false`, bidirectional PATCH
gvisor↔kata invalidation, and warm-suspend delegation.

## 4. Live Deployment on fnOS

### Backups / rollback
- `~/m3-backup/` (created before changes): `cloud_agent.sql` (pg_dump), `runtime-agent-daemonset.yaml`,
  `gateway-deployment.yaml`, `worker-pools-configmap.yaml`, `sandbox-pools-templates.yaml`, `pvc.yaml`,
  `secrets.yaml`, `pods.txt`, `images.txt` (`ctr images ls`), `ccs-runtime-ls.txt`,
  `ccs-runtime-sha256.txt`, `credentials.env`, rendered M2 gateway/runtime-agent manifests.
- `deploy-platform.sh` also snapshot prior manifests into `/var/backups/ccs-m3/`
  (`configmap-ccs-worker-pools-20261219105440.yaml`, `daemonset-ccs-runtime-agent-20261219105440.yaml`,
  `deploy-ccs-gateway-20261219105440.yaml`).
- Deployed images: Gateway **`ccs-gateway:fnos-m3b`** (includes warm-PATCH fix; rolled out via
  `kubectl set image deploy/ccs-gateway gateway=ccs-gateway:fnos-m3b` after the fix), runtime-agent
  **`ccs-runtime-agent:fnos-m3a`**, sandbox `claude-code-sandbox:fnos-m3a` (content-identical tag of
  `fnos-m2c`; runtime-info build tag still `fnos-m2c`, digest
  `sha256:a2ccdde8bc4d7a020496b2207832635d41b77539c7db2d99e348f856f5bb234f`).
- Host artifacts after deploy:
  `/var/lib/ccs-runtime/kata-initrd.img` size 1,140,101 B sha256 `7c6379b9…` (matches pinned);
  `/var/lib/ccs-runtime/image-rootfs.ext4` 1,231,028,224 B (1174 MiB, mode 0444) sha256
  `dffbf91561ed2169a9842dcd3160eeb0e00d1285e040231dfa75286aa9e24b66`
  (base ext4 filesystem UUID/timestamps are not byte-pinned; image content identity is enforced by
  `image_digest`/`build_tag`).
- Live `/v1/runtime/info`:
  `runtime_versions.kata-qemu = kata=3.14.0+qemu=9.1.2+machine=q35+kernel=2023def758f3+initrd=7c6379b9eef0+cpu=host+mig=exec-zstd+pci=v1`,
  `runtime_versions.gvisor = runsc-release-20261214.0+…rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp`,
  `supports_memory = {"gvisor": true, "kata-qemu": true}`.

### Rollback to M2
1. Scale/rollback gateway: restore `~/m3-backup/gateway-deployment.yaml` (or
   `kubectl -n default set image deploy/ccs-gateway gateway=ccs-gateway:fnos-m2c`) and wait rollout.
2. Restore runtime-agent DaemonSet from `~/m3-backup/runtime-agent-daemonset.yaml`
   (image `ccs-runtime-agent:fnos-m2fix2`, no `/dev/net/tun` requirement) and restart; restore
   `~/m3-backup/worker-pools-configmap.yaml` (`holder runtime_class: gvisor` old manifest) and apply.
3. Old images `ccs-gateway:fnos-m2c`, `ccs-runtime-agent:fnos-m2fix2`, `claude-code-sandbox:fnos-m2c`
   remain imported on fnOS; Kata artifacts may remain on disk harmlessly; M3 `StateStore` file is version 1
   and M2 gVisor records are unchanged/compatible. If DB rollback is required restore
   `~/m3-backup/cloud_agent.sql` (migrations 0011/0012 are already applied and M2 binary supports them).
4. M3 Kata memory snapshots remain in RustFS with the M3 `runtime_version`; rolling back to M2 (which only
   advertises gVisor memory) causes Kata memory actors to degrade safely to `rootfs`/`volumes` when
   `allow_fallback=true` (or fail explicitly when `allow_fallback=false`), with no data loss of Workspace
   CAS / agent-home checkpoints; re-upgrading to M3 restores them.

## 5. Live Validation Evidence

### Part 1 (`results-part1.json`: **79 passed, 0 failed**; `~/m3-deploy/part1.log`)
- **A. Kata memory real LLM round-trip** (Agent `runtime_class=kata-qemu`, `fidelity=memory`,
  1024MiB, idle TTL 8s, workspace `shared.txt=v1`/`note.txt=n1`):
  - Turn 1 via gateway replica A completed with real DeepSeek response `M3OK`; booted fresh on a Holder
    Pod (`rsb-5e4e54fa45842cf4` in first run; second clean run fresh Holder + rsb), guest kernel `6.12.13`,
    UID 1000, workspace CAS v1 hydrated.
  - Markers written as UID 1000: `/tmp/claude-1000/ephemeral.txt=tmp1`,
    `/var/tmp/m3-probe-dir/root.txt=root1`, `/agent-home/state.txt=home1`, rootfs add
    `/home/node/m3-added.txt=added1`, overwrite `/home/node/.bashrc` marker `m3-overwrite`, delete
    `/home/node/.bash_logout` (whiteout); detached background Node HTTP listener started with token
    and counter; `server.mjs` PID 1.
  - Idle checkpoint: events `actor.suspending` (`will_checkpoint=true`) → `actor.checkpointing` →
    `actor.checkpointed` (`fidelity=memory`, `size_bytes=147,027,385`, `duration_ms=4435`) →
    `actor.suspended`; actor last snapshot ready,
    `runtime_class=kata-qemu`, `runtime_version` pinned; zero active worker and zero leaked
    QEMU/QMP/cgroup/TAP/workdir/claim/state entries immediately after checkpoint.
  - Snapshot artifacts in RustFS verified via rclone manifest fetch + `s3tool stat`:
    `qemu/vm-state.zst` 146,881,412 B, `fs/overlay-home.ext4.zst` 116,857 B,
    `fs/rootfs-upper.tar.zst` 3,467 B, optional `fs/agent-home.tar.zst` 25,649 B; manifest
    `total_bytes=147,027,385` (**140.22 MiB**, target <350 MiB, escalation >500 MiB);
    manifest `schema_version=1`, `runtime_class=kata-qemu`, pinned `runtime_version`,
    `hardware_profile` machine `q35`, opts `accel=kvm,usb=off,vmport=off`, cpu `host,pmu=off`,
    vcpus `2`, memory `1024`, kernel/initrd pinned SHA-256, guest init `v1`, migration `exec-zstd`, PCI
    layout `pci=v1` with slots `pcie.0:0x4..0x7` and fixed MAC/IP.
  - External workspace mutation while suspended (`shared.txt=v2`, `extra.txt=hello-v2`,
    workspace version 2→5) hydrated after restore.
  - Turn 2 via replica B restored on a **different fresh Holder Pod** and fresh rsb; event
    `restored_fidelity=memory`, `reused=false`, `cache_hit=false`; real LLM reply `M3OK2`. Inside guest:
    same background PID/token with counter incremented (2→3), `server.mjs` PID 1, markers
    (`tmp1`, `root1`, `home1`), rootfs add/overwrite/delete (`added1`, `.bashrc` marker present,
    `.bash_logout` absent, zero `.wh.*`/char artifacts), `/workspace` hydrated to v2/extra, guest
    `6.12.13`. Second idle checkpoint succeeded and left zero leaks.
- **B. `hardware_profile` mismatch → rootfs fallback with whiteout + opaque**:
  - Real Kata snapshot manifest modified (`hardware_profile.vcpus=4` mismatch) and
    `fs/rootfs-upper.tar.zst` replaced by crafted artifact containing whiteout `usr/share/base-files/motd`
    and opaque directory `usr/share/common-licenses` + new file; next turn fell back
    `memory → rootfs` with `reason=hardware_profile_mismatch` (gateway saw runtime-agent HTTP 409 code),
    `restored_fidelity=rootfs`, native Kata pool `claude-sandbox-pool-kata`; inside native Kata Pod:
    `/workspace` hydrated `h2`, `motd` **absent**, old `common-licenses/Apache-2.0` pruned by opaque
    semantics, new `new-m3.txt=opaque-new` present, zero `.wh.*`/char leaks; cleanup zero leaks.
- **C. `runtime_version` mismatch → rootfs fallback (real guest mutations)**: snapshot row
  `runtime_version` changed to `kata=old`; fallback event `reason=runtime_version_mismatch`,
  `restored_fidelity=rootfs`, native Kata pool; native Kata Pod showed real rootfs add/overwrite/delete
  (`/home/node/m3-added.txt=added1`, `.bashrc` marker, `.bash_logout` deleted/whiteout) and hydrated
  workspace `r2`, zero `.wh.*` leaks; cleanup zero leaks.
- **D. Corrupt snapshot fallback**: `s3tool corrupt` on `qemu/vm-state.zst`; next turn emitted
  `actor.restore_fallback` `reason=snapshot_corrupt`, `restored_fidelity=rootfs` on native Kata pool,
  workspace hydrated `c2`, `/tmp` not restored from rootfs; cleanup zero leaks.
- **E. `allow_fallback=false` strict failure**: mutated snapshot version; Turn 2 `failed`, `turn.failed`
  carries `runtime_version_mismatch`, `actor.failed` emitted, zero `actor.restore_fallback` events, actor
  status `failed`, no active worker, and zero QEMU/QMP/cgroup/TAP/workdir/claim/state leaks.

### Part 2 (`results-part2.json`: **55 passed, 1 scripted assertion issue**; `~/m3-deploy/part2.log`)
- **F. Bidirectional `PATCH /v1/sessions/{id}/actor` gvisor↔kata**:
  gvisor/memory snapshot invalidated on PATCH to `kata-qemu/memory` (`200`, `invalidated_snapshot_id`,
  snapshot status `invalidated`, `last_snapshot_id` cleared); next turn via other replica freshly booted
  Kata memory (`6.12.13`), workspace `p1` hydrated, produced Kata snapshot `runtime_class=kata-qemu`;
  PATCH back to `gvisor/memory` invalidated that Kata snapshot; next turn freshly booted gVisor memory
  (`4.19.0-gvisor`) and cleaned up.
- **G. M1/M2 regression**: default gVisor memory round-trip with real LLM (`GOK`/`GOK2`), markers
  `/tmp=tmp1`, `/var/tmp=root1`, `/agent-home=home1`, workspace `gm1→gm2`/`gextra` preserved on restore;
  native gVisor rootfs turn on `claude-sandbox-pool-gvisor` with kernel `4.19.0-gvisor`; native Kata rootfs
  turn on `claude-sandbox-pool-kata` with kernel `6.12.13`.
- **H. Force-delete `ccs-runtime-agent` pod with warm Kata VM**:
  - Warm Kata memory Holder worker active (`rsb-a57545a56ac7fc7d`), persisted state had QEMU PID, QMP
    socket, TAP `ccstap…`, cgroup and workdir; all present before deletion; orphan workdir + orphan QMP
    socket injected.
  - Force-deleted `ccs-runtime-agent-vfgkm`; new pod started and logged
    `state reconcile kata-qemu: loaded=1 rehydrated=1`, `orphan_workdirs=1`; state file retained same QEMU
    PID; QEMU/QMP/cgroup/workdir/TAP all still present after restart (adopted, not killed); orphan
    workdir/QMP removed; guest still responsive (kernel `6.12.13`, workspace `warm1`), background process
    PID/token/counter untouched.
  - Cleanup via `PATCH runtime_config` (warm actor suspend): **fix verified** — gateway delegated to actor
    manager, destroyed adopted sandbox; zero QEMU/cgroups/TAP/QMP/workdirs/claims/state leaks.
- **I. Legacy session GET / metrics / no cache / PVC**: legacy session (`sess_3daea766dbc6c44f`) GET `200`
  with valid session JSON; final consolidated check confirmed `/metrics` `200` on gateway replicas with
  `ccs_actor_checkpoint_duration_seconds`/`ccs_actor_resume_duration_seconds` and
  `runtime_class="kata-qemu"` labels; DaemonSet hostPaths/args and `/var/lib/ccs-runtime` contain no
  node-local snapshot cache; RustFS PVC remains `20Gi`; final hygiene zero leaks.
  - Part2 run 1 exposed the pre-existing warm-idle PATCH leak (store-only API fallback because
    `sandboxmanager.Manager` lacked `SuspendWarmIdleActor` delegation). Fixed in
    `gateway/sandbox/manager.go` (+ `manager_m3_test.go`), gateway redeployed as `fnos-m3b`, and rerun
    verified zero leaks. Part2's only remaining red mark in JSON is a per-replica metrics assertion (the
    metric was emitted on the sibling replica; verified across both replicas in `results-final.json`).

### Part 3 / Final (`results-part3.json` 9/10; `results-final.json` **6 passed, 0 failed**)
- GC/watermark: aged Kata snapshot (`asnap_a1e8e8052e5d882b`) marked `deleted`, its S3 manifest/objects
  removed (`s3tool stat` MISSING); orphaned `creating` row aged 20m marked `deleted`; latest snapshot
  `asnap_bc1b41d4a42b4049` retained `ready`; ready snapshot total bytes 1,760,548,017 (1.64 GiB) within
  10Gi watermark; PVC 20Gi. (DB/S3 deletion verified; the gateway summary log line was absent because
  `ReapSnapshots` returns early before its `snapshot GC deleted N` log when under watermark — pre-existing
  logging-only behavior, GC itself ran and deleted rows at 11:14:11 UTC.)
- Final consolidated checks (6/6): runtime-agent info pinned + `supports_memory` both true; metrics with
  Kata labels across replicas; legacy session GET 200; GC deleted aged snapshot + removed S3 manifest +
  retained latest; final hygiene zero leaks.

### `validate-runtimes.sh` on fnOS
`OK: runtime validation passed.` (62 PASS, 0 FAIL, log `~/m3-deploy/validate-runtimes.log`), including:
`/dev/net/tun present`, `kata-initrd.img` sha256 `7c6379b9…`, `image-rootfs.ext4` sha present,
runtime-agent `supports_memory.gvisor=true` and `supports_memory[kata-qemu]=true`, gVisor smoke kernel
`4.19.0-gvisor` with DNS/NetworkPolicy checks, Kata smoke kernel `6.12.13` with `/dev/kvm` absent in guest
and NetworkPolicy checks.

### Final cluster state
- Pods: 2× ccs-gateway (`ccs-gateway:fnos-m3b`), ccs-postgres, ccs-runtime-agent (`fnos-m3a`), gVisor/Kata
  native warm pools + 2 Holder warm pool pods, rustfs — all Running/Ready.
- State file `/var/lib/ccs-runtime/work/.state/sandboxes.json` `sandboxes: {}`; no `SandboxClaim`s; no
  leaked QEMU `-name ccs-*` processes, QMP sockets, `ccs-sandbox-*` cgroups, `ccstap*` TAPs, or workdirs.

## 6. Remaining Risks / Limitations

- Native Kata `ApplyRootfsDiff` relies on containerd-Kata shim/virtiofsd mount namespace path
  `/proc/<virtiofsd-pid>/root/<cid>/rootfs`; if a future Kata/containerd version changes this layout,
  `KataDriver.ApplyRootfsDiff` returns `ErrUnsupported` and gateway cleanly degrades `memory → rootfs →
  volumes`. No node-local cache is used (Decision #3).
- Base `image-rootfs.ext4` is rebuilt atomically from the image rootfs with fresh ext4 UUID/timestamps, so
  its file SHA-256 changes across rebuilds; snapshot identity still pins kernel/initrd SHA-256,
  `runtime_version`, `image_digest`, and `build_tag`.
- Production guest runs as UID 1000, so live opaque-directory creation inside the guest is not possible
  against root-owned lower directories without the preflight root hook; live fallback opaque semantics
  were therefore validated with a crafted `fs/rootfs-upper.tar.zst` manifest artifact (real guest
  add/overwrite/delete/whiteout mutation was validated with the real snapshot), while M3-0 preflight and
  unit tests cover real root-generated opaque xattrs.
- Checkpoint uploads optional `fs/agent-home.tar.zst` as a backup artifact (~25 KiB) in addition to the
  required three artifacts; restore uses `overlay-home.ext4` (`/agent-home` inside overlay disk).
- Minor pre-existing logging issue noted above: `Manager.ReapSnapshots` returns before logging the
  `snapshot GC deleted N` summary when total bytes are below the watermark (functional deletion verified
  via DB/S3).
- M4 (golden snapshots / warm-fork) not started per task instruction.
