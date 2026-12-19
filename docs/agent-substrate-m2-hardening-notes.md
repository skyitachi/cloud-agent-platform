# M2 Hardening Fixes (Holder cgroup placement, runtime-agent state reconciliation, overlay whiteouts)

> Date: 2026-12-19. Target: fnOS k3s `v1.37.3+k3s1`, containerd `2.3.7-k3s1`,
> kernel `6.18.18.c1186-trim`. Scope: the three M2 follow-up risks from
> `docs/agent-substrate-m2-validation-notes.md` §6 only — **no M3 Kata/QEMU
> memory migration, no M4 golden snapshots / warm-fork checkpointing**.
> Final live images: `ccs-runtime-agent:fnos-m2fix2`,
> `ccs-gateway:fnos-m2c` (unchanged), `claude-code-sandbox:fnos-m2c` (unchanged).
> Design updates: `docs/agent-substrate-runtime-design.md` §4.2.1/§4.2.2.

## 1. Unit tests & vet

```bash
cd gateway && GOTOOLCHAIN=go1.26.0 go test -count=1 ./... && GOTOOLCHAIN=go1.26.0 go vet ./...
cd ../cmd/runtime-agent && GOTOOLCHAIN=go1.26.0 go test -count=1 ./... && GOTOOLCHAIN=go1.26.0 go vet ./...
```

All packages pass (gateway unchanged, all existing M1/M2 tests still pass;
`runtimeagent` pass). New hardening tests in `cmd/runtime-agent/hardening_test.go`:
- Holder/cgroup + OCI: `TestCPUQuotaMicros`,
  `TestWriteOCIBundleCgroupAndCPU` (absolute `linux.cgroupsPath`, memory limit,
  cpu quota `0.5` -> `50000/100000`, no quota key when unset).
- Tar capture/extract flags: `TestTarArgsPreserveOverlayXattrs`
  (`--xattrs --xattrs-include=* --acls --numeric-owner`).
- Whiteout/opaque apply semantics (`applyRootfsDiffTar`):
  `TestApplyRootfsDiffFileDeletionAddOverwriteAndNonWhiteoutCharSkipped`
  (direct 0:0 char-dev deletion, `.wh.` legacy deletion/marker removal,
  overwrite/add/empty-overwrite in same snapshot, no `.wh.*` leakage),
  `TestApplyRootfsDiffDirectoryDeletionAndNestedWhiteout`,
  `TestApplyRootfsDiffOpaqueDirectory` (opaque dir hides lower children,
  unrelated sibling preserved, overlay xattrs stripped),
  `TestScanRootfsDiffDetectsWhiteoutAndOpaqueUnprivileged`,
  `TestRestoreIntoFreshUpperVsApplyIntoPlainRootfsPrivileged` (privileged
  fresh-upper restore branch documented; live fnOS validation below).
- State persistence/reconcile:
  `TestStateFileAtomicPermissionsAndCorruptHandling` (default path, 0600,
  no temp leftovers, missing->empty, corrupt moved aside + typed error),
  `TestReconcileRehydratesCleansStaleAndOrphans` (fake runsc list/delete:
  live rehydrate, stale sandbox cleanup, orphan runsc/workdir/netns/cgroup
  cleanup, persisted state after reconcile), `TestReconcileListFailurePreservesState`
  (runsc list failure does not delete anything).

## 2. Fix 1 — Holder Pod cgroup placement

### Implementation
- `cmd/runtime-agent/driver_gvisor.go`:
  - `holderPodCgroup()` reads `/proc/<holderPID>/cgroup` to derive the live
    Holder Pod's cgroup v2 slice directory (e.g.
    `/sys/fs/cgroup/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod<uid>.slice`).
  - `sandboxCgroupPaths()` writes OCI `linux.cgroupsPath` as the **absolute
    cgroupfs path** `/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod<uid>.slice/ccs-sandbox-<sandbox-id>`
    (no `.scope`, no systemd colon notation). `runsc` resolves leading-`/`
    cgroupsPath from the cgroup2 mount root; this avoids needing systemd/DBus
    inside the privileged agent container.
  - OCI `linux.resources` keeps `memory.limit` = `sandbox_config.memory_limit_mb`
    (2 GiB in live test), `memory.swap.max=0`, and applies
    `cpu.quota = round(cpu_limit * period)` / `period=100000` when
    `sandbox_config.cpu_limit` is set.
  - `verifySandboxCgroup()` verifies the child cgroup exists with processes after
    BootFresh/Restore (boot fails and cleans up if not).
  - `Destroy()` and restart reconciliation call `cleanupCgroupPath()` to kill
    any remaining processes (`cgroup.kill`) and remove the child cgroup.
  - Sandbox process cgroups are now inside the Holder Pod slice, never in the
    `ccs-runtime-agent` container cgroup; the Holder Pod slice's outer
    `memory.max=4Gi` remains the kernel-enforced ceiling.
- fnOS finding: first live attempt used systemd colon notation
  (`kubepods-...slice:ccs-sandbox:<id>`) and failed inside the agent container:
  `cannot set up cgroup for root: systemd not running on host` then
  `dial unix /run/systemd/private: connect: no such file or directory` (the
  agent container has no `/run/systemd`). Absolute cgroupfs path works from
  inside the agent container and produced the expected per-sandbox cgroup.

### Live evidence (phase1, actor `act_657617cdbc137ee6`)
- Holder Pod `claude-sandbox-pool-holder-47lvs` (UID
  `d2016ea0-791a-487f-84ce-1f90bb2e1a48`), sandbox
  `rsb-75dea5919e4d88e1`, runsc sandbox PID `2480972`.
- `/proc/2480972/cgroup`:
  `0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podd2016ea0_791a_487f_84ce_1f90bb2e1a48.slice/ccs-sandbox-rsb-75dea5919e4d88e1`
  (NOT the `ccs-runtime-agent` pod/container cgroup).
- Child cgroup `/sys/fs/cgroup/.../ccs-sandbox-rsb-75dea5919e4d88e1`:
  `memory.max=2147483648` (2 GiB), `memory.current=53587968`,
  `cpu.max=100000 100000` (1.0 CPU), `cgroup.procs` contains `2480972`.
- Holder Pod slice outer `memory.max=4294967296` (4 GiB).
- 4-way busy load inside sandbox for ~2s produced `cpu.stat nr_throttled > 0`,
  confirming the per-sandbox `cpu.max` is enforced by the kernel cgroup.
- Idle suspend/`Destroy` removed `/sys/fs/cgroup/.../ccs-sandbox-rsb-...`
  (verified absent) along with runsc state/workdir.

## 3. Fix 2 — runtime-agent state persistence & restart reconciliation

### Implementation
- `cmd/runtime-agent/driver_gvisor.go` / `main.go`:
  - Atomic state file `<work-dir>/.state/sandboxes.json` (default
    `/run/ccs-work/.state/sandboxes.json` = host ext4
    `/var/lib/ccs-runtime/work/.state/sandboxes.json`), flags `-state-file` /
    env `CCS_RUNTIME_AGENT_STATE_FILE`; directory `0700`, file `0600`,
    temp+fsync+rename via `writeFileAtomic`.
  - Versioned JSON `{version:1, updated_at, sandboxes:{...}}`; per-sandbox
    non-secret metadata: runtime sandbox ID/class/fidelity, work dir, Holder
    Pod UID/name/IP/namespace/PID, netns identity, cgroup path, sandbox PID,
    runtime/build/image fields, timestamps, last checkpoint ID/time.
  - Saved after every BootFresh, Restore, Checkpoint update, Destroy. Missing
    file -> empty; corrupt/unsupported file -> moved to `.corrupt-<ts>` /
    `.unsupported-<ts>` and startup continues to reconciliation.
  - Startup `Reconcile()` (before HTTP listener, `-state-file` `/run/ccs-work/.state/sandboxes.json`
    added to `k8s/runtime-agent-daemonset.yaml`):
    * live `runsc` sandboxes whose Holder Pod/process still exists are
      rehydrated (SandboxPID/HolderPID refreshed; `/run/netns/ccs-*` bind mount
      reattached via `mount --bind /proc/<sandbox-pid>/ns/net <path>`; inode
      verified);
    * stale entries (runsc not running / Holder Pod gone / Holder process gone)
      are cleaned (`runsc delete --force`, iptables/veth + netns cleanup,
      cgroup cleanup, overlay lazy unmount, workdir removal);
    * orphan `runsc` entries, workdirs (`rsb-*`/`ccs-*`/`.apply-*`), netns
      (`ccs-*`) and `ccs-sandbox-*` cgroups not represented in state are
      cleaned safely without touching unrelated host data;
    * if `runsc list` fails at startup, persisted state is preserved and
      cleanup is skipped (`Skipped=true`).
  - Pod watcher continues using rehydrated state.

### Live evidence (phase1, hard-kill of runtime-agent pod while sandbox warm)
- Before restart: state file mode `600`, contained `rsb-75dea5919e4d88e1`,
  holder pod UID, cgroup path; background listener token/counter and
  `server.mjs` PID/uptime recorded. Also created orphan workdir
  `/run/ccs-work/rsb-orphanlive175041`.
- Force-deleted `ccs-runtime-agent-nqtdt`; new pod `ccs-runtime-agent-2mflp`
  started and logged:
  `reconcile rsb-75dea5919e4d88e1: netns /run/netns/ccs-... reattached to sandbox pid 2480972`;
  `reconcile complete: loaded=1 rehydrated=1 cleaned=0 orphan_runsc=0 orphan_workdirs=1 orphan_netns=0 orphan_cgroups=0`;
  orphan workdir removed.
- Sandbox process `2480972` stayed alive in the same Holder-slice cgroup; same
  `server.mjs` PID/uptime; background listener token/counter continued across
  restart; repaired `/run/netns` inode matched `/proc/2480972/ns/net`.
- Turn 2 via the other gateway replica succeeded with
  `actor.resumed restored_fidelity=warm reused=true` and same worker/Holder Pod.
- Idle checkpoint then executed through the new agent's rehydrated state
  (`actor.checkpointing -> actor.checkpointed -> actor.suspended`); claim
  released, cgroup disappeared, runsc state/workdir/netns cleaned, state file
  became `"sandboxes": {}`.
- Phase 1 final run: **35 passed, 0 failed**.

## 4. Fix 3 — overlayfs whiteout/opaque capture, restore, fallback

### fnOS behavior verified (kernel 6.18 overlayfs on root ext4)
- Deleting a file/dir from the overlay merged view creates a **char device
  0:0 at the deleted target name** in `upperdir` (e.g. `upper/a.txt`,
  `upper/deldir` as `c--------- 0,0`), not `.wh.<name>`; replacing a directory
  with a fresh directory sets `trusted.overlay.opaque=y` on the upper dir.
  Legacy `.wh.<name>` / `.wh..wh..opq` markers are accepted too.
- GNU tar `--xattrs --acls` captured char-dev whiteouts but silently **dropped
  `trusted.overlay.opaque`**; adding `--xattrs-include=*` on archive capture
  preserves `trusted.overlay.*`, and extracting with
  `--xattrs --xattrs-include=* --acls` restores both char-dev whiteouts and
  opaque xattrs (mounting overlay with the restored fresh upper produced the
  exact checkpointed view).

### Implementation (`cmd/runtime-agent/driver_gvisor.go`)
- `tarArchiveArgs()` / `tarExtractArgs()` now pass
  `--xattrs --xattrs-include=* --acls --numeric-owner` for both
  `fs/rootfs-upper.tar.zst` and `/agent-home` tarballs.
- Memory `Restore` extracts `fs/rootfs-upper.tar.zst` into a fresh host ext4
  upperdir with those flags, preserving char-dev whiteouts/opaque xattrs;
  overlay mount then keeps lower files hidden exactly as at checkpoint.
- `ApplyRootfsDiff` (`memory -> rootfs` fallback into a native Pod plain
  rootfs) no longer raw-extracts overlay markers:
  - scans tar for direct char-dev 0:0 whiteouts, legacy `.wh.<name>` /
    `.wh..wh..opq`, and opaque dir headers;
  - deletes whiteout targets recursively, prunes opaque-dir target children
    not present/ancestors in the upper snapshot (leaving unrelated siblings
    untouched), handles nested whiteouts, resolves type conflicts;
  - removes any `.wh.*` marker paths, streams a filtered tar (whiteout entries
    dropped, `trusted.overlay.*`/`user.overlay.*` xattrs stripped) to GNU tar
    for modes/ownership/ACLs/regular xattrs/symlinks, so no `.wh.*` artifacts
    or overlay char devices remain in the target rootfs.

### Live evidence (phase2, actor `act_429c6b0262de6610`, session `sess_418a4cf6420290b2`, workspace `ws_6454ed2dece89c2c`)
- Turn 1 (Holder pod `claude-sandbox-pool-holder-f87nj`, `rsb-3dcb16ad75110e7c`):
  as UID 1000 created `/var/tmp/m2-probe-dir/root.txt=root1`,
  `/tmp/claude-1000/ephemeral.txt=tmp1`, `/agent-home/state.txt=home1`,
  `/home/node/m2fix-added.txt=added`, appended `#m2fix-overwrite` to
  `/home/node/.bashrc`, deleted `/home/node/.bash_logout`; as root (runsc exec
  `--user 0:0`) deleted `/usr/share/base-files/motd` and `/usr/share/doc/base-files`,
  replaced `/usr/share/common-licenses` with new opaque directory containing
  `new.txt=opaq-new`.
- Upper before checkpoint: char devices 0:0 at `home/node/.bash_logout`,
  `usr/share/doc/base-files`, `usr/share/base-files/motd`; opaque dir xattr
  `trusted.overlay.opaque = b'y'`.
- Idle memory checkpoint created snapshot 1; Turn 2 restored memory onto new
  Holder pod `claude-sandbox-pool-holder-v5v84` (`rsb-398a4b92f4815b8d`,
  `restored_fidelity=memory`, `reused=false`, `cache_hit=false`):
  - restored fresh upper had the same char-dev 0:0 whiteouts and
    `trusted.overlay.opaque=b'y'`;
  - all markers held: base file/dir absent, old license files absent, opaque
    `new.txt=opaq-new`, `.bash_logout` absent, added/overwritten files present,
    `/var/tmp`/`/tmp`/`/agent-home` preserved, `/workspace/shared.txt=v2`
    after external CAS mutation; `wh_artifacts=` and `overlay_char_devs=` empty.
- Turn 2 idle snapshot forced incompatible via `runtime_version` mismatch;
  Turn 3 fell back `memory -> rootfs` on native pod
  `claude-sandbox-pool-gvisor-rdpm5` (`restored_fidelity=rootfs`): all the same
  base deletions/opaque content/additions/overwrites survived, `/var/tmp` and
  `/agent-home`/workspace preserved (`/tmp` ephemeral absent as expected for
  rootfs fidelity), and no `.wh.*` artifacts or overlay char devices in the
  target rootfs.
- Phase 2 final run: **20 passed, 0 failed**.

## 5. Live deployment, backup & health

- Backup before changes: `~/m2fix-backup/cloud_agent-20261219173545.sql`,
  `default-workloads.yaml`, `gateway-deploy.yaml`, `runtime-agent-ds.yaml`,
  `holder-template.yaml`, `holder-warmpool.yaml`, `worker-pools-cm.yaml`,
  `images.txt`, `pods.txt`, `m2-deploy-snapshot/`, `credentials.env`.
- Built/imported only `ccs-runtime-agent:fnos-m2fix2`; updated DaemonSet
  `ccs-runtime-agent` (adds `-state-file=/run/ccs-work/.state/sandboxes.json`;
  existing `/sys/fs/cgroup` + `/run/ccs-work` mounts already sufficient).
  Gateway Deployment (`ccs-gateway:fnos-m2c`), DB schema/data (no migration),
  RustFS PVC (`20Gi`), sandbox image (`claude-code-sandbox:fnos-m2c`), holder
  template/warmpool, native pools and legacy pool untouched.
- Final health: warmpools `claude-sandbox-pool` 1/1,
  `claude-sandbox-pool-gvisor` 2/2, `claude-sandbox-pool-holder` 2/2,
  `claude-sandbox-pool-kata` 1/1; 2 gateway replicas, runtime-agent 1/1,
  postgres/rustfs Running; no active workers/claims/cgroups/workdirs/netns;
  state file `{"version":1,"sandboxes":{}}`; `/healthz` ok; legacy pre-M1
  session GET 200; `~/m1-deploy/validate-runtimes.sh` =>
  `OK: runtime validation passed.` (all gvisor/kata/network-policy/module/
  snapshot-dir checks pass).

## 6. Rollback (hardening -> baseline M2)

1. Runtime-agent only was changed. Revert DaemonSet to the pre-hardening
   manifest/image:
   `sudo k3s kubectl set image ds/ccs-runtime-agent runtime-agent=ccs-runtime-agent:fnos-m2b`
   or `apply -f ~/m2fix-backup/runtime-agent-ds.yaml` (old args without
   `-state-file`), then `rollout status ds/ccs-runtime-agent`.
   (Old image `ccs-runtime-agent:fnos-m2b` remains in containerd.)
2. Gateway/DB/sandbox image/manifest changes: none required; `ccs-gateway:fnos-m2c`
   and schema are unchanged. Backups are additive.
3. Optional host cleanup: drain/suspend active memory actors first (old agent
   will not know new cgroup/state layout); remove
   `/var/lib/ccs-runtime/work/.state` and any empty `ccs-sandbox-*` cgroup dirs
   under `/sys/fs/cgroup/kubepods.slice/...` if present. No new kernel modules
   or host paths were added.
4. Snapshots created by the hardened agent include `trusted.overlay.opaque`
   xattrs and restore whiteouts correctly with the hardened agent; rolling back
   to the old `fnos-m2b` agent can still restore additions/char-dev whiteouts
   but its extractor/apply does not restore `trusted.overlay.opaque` or
   interpret whiteouts for rootfs fallback. Restore the old agent only after
   accepting that limitation or use pre-hardening snapshots.
5. Full DB rollback (optional): stop gateway writes and restore
   `~/m2fix-backup/cloud_agent-20261219173545.sql`.

## 7. Remaining limitations / notes

- Local `go test` runs unprivileged, so the privileged fresh-upper whiteout/opaque
  extraction branch is validated live on fnOS; unprivileged tests cover plan
  detection and plain-rootfs apply semantics.
- `ApplyRootfsDiff` assumes the native Pod rootfs is based on the same image and
  applies upper-diff semantics (whiteouts/opaque + filtered extraction); it does
  not modify unrelated paths outside the snapshot's covered directories.
- State reconciliation is scoped to the local node's host ext4 work dir and
  dedicated runsc root; it requires `runsc list` to succeed to perform
  destructive cleanup (on failure it preserves state). Future multi-node
  holder scheduling/M3 Kata state will extend the same state schema/cleanup.
- Cgroup placement relies on the privileged agent container seeing the host
  cgroup2 mount root at `/sys/fs/cgroup` (already mounted in the DaemonSet);
  if container cgroup namespace isolation changes, re-verify absolute
  `cgroupsPath` resolution.
- Memory limit was verified via `memory.max=2Gi` (outer Holder slice 4Gi) and
  active memory charging (`memory.current`), plus CPU quota throttling; we did
  not deliberately OOM-kill a live sandbox during validation.
