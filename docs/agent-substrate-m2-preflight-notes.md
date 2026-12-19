# M2-0 Preflight Notes: gVisor Holder-Pod Rootfs Mode Selection

> Executed on fnOS (`192.168.0.112`, Debian 12, kernel `6.18.18.c1186-trim`,
> 16C/30GiB, `/dev/nvme0n1p2` ext4 `/`, `/vol2` btrfs `trimacl`) on
> 2026-12-19 before writing `cmd/runtime-agent/driver_gvisor.go`.
> Image under test: real `claude-code-sandbox:fnos-20261217044934`
> (build stamp `fnos-20261217044934`), unpacked to root ext4 at
> `/var/lib/ccs-preflight/rootfs`.
> `runsc version release-20261214.0`, spec `1.2.1`.

## 1. Verdict

**All three candidates passed all 6 assertions on an ext4 bundle rootfs.**
Per the deterministic decision rule in design §4.2.2, the selected mode is
**Candidate 1**:

- **Selected `rootfs_mode`:** `overlay2-none-host-overlayfs-tmpfs-tmp`
- **Pinned `runtime_version`:**
  `runsc-release-20261214.0+spec=1.2.1+platform=systrap+rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp`
- **Driver flags:** `--root=/run/ccs-runsc --platform=systrap --network=sandbox --directfs=true --overlay2=none`
- **Rootfs construction:** host ext4 `overlayfs`
  (`lowerdir=<unpacked image rootfs>`, per-sandbox `upperdir`, `workdir`,
  `merged` mode `0755`) + OCI `tmpfs` mount at `/tmp`
  (`mode=1777,size=256m`).
- **Captured artifacts:** `gvisor/{checkpoint.img,pages.img,pages_meta.img}`
  via `runsc checkpoint --compression=none`; `fs/rootfs-upper.tar.zst` via
  `tar --xattrs --acls -cf - -C <upperdir> . | zstd -1`;
  `fs/agent-home.tar.zst` via the same tar method on `/agent-home`.

## 2. Key M1 finding corrected / explained

- M1 observed `EOPNOTSUPP` on `mkdir` (`/tmp/claude-1000`) under containerd's
  overlayfs rootfs (`/vol2` snapshotter, stacked overlayfs on btrfs `trimacl`)
  with any `overlay2` medium.
- In M2-0, Candidate 2 (`overlay2=all:self`) and Candidate 3
  (`overlay2=root:self` + tmpfs `/tmp`) both worked on a **plain ext4 bundle
  rootfs** (all assertions passed). Therefore the M1 failure was caused by
  the **stacked containerd overlayfs / `/vol2` trimacl environment**, not an
  inherent `overlay2` `mkdir` failure in `release-20261214.0`.
- Candidate 1 is still selected per the deterministic rule because it passes
  all 6 assertions first, matches native Pods' `overlay2=none`, avoids
  `overlay2` entirely, keeps `/tmp` in Sentry-checkpointable `tmpfs`, and
  captures `rootfs-upper` directly from the host ext4 `upperdir` without
  needing `runsc tar rootfs-upper` (which requires a running sandbox).

## 3. Probe harness

- Script: `/home/skyitachi/m2-preflight.py` on fnOS (source copy in
  session `/tmp/m2_preflight.py`).
- Results JSON: `/home/skyitachi/m2-preflight/preflight-results-final.json`
  (also `~/m2-preflight/preflight-results.json`).
- Method per candidate:
  - OCI bundle generated with real image rootfs, UID/GID `1000:1000`,
    empty capabilities, `noNewPrivileges`, `HOME=/agent-home`,
    `SANDBOX_BASE_DIR=/workspace`, `CCS_INNER_SANDBOX=off`,
    `SANDBOX_IDLE_TIMEOUT_SECONDS=0`; `/workspace` and `/agent-home`
    bind mounts; `/etc/hosts`, `hostname`, `resolv.conf` binds.
  - Dedicated configured netns per source/restore/fallback: `lo` UP,
    veth with deterministic IP `169.254.200.2/30`, gateway
    `169.254.200.1/30`, fixed MAC `02:cc:5a:00:00:01` (host side veth
    `169.254.200.1/30` for preflight reachability). Source netns was
    destroyed and a fresh netns/bundle created on restore.
  - Candidate 1: host overlayfs on ext4 with fresh `upperdir`, `workdir`,
    `merged`; `overlay2=none`; OCI tmpfs `/tmp`.
  - Candidate 2: copied base rootfs on ext4; `overlay2=all:self`; no `/tmp`
    tmpfs (tests `/tmp/claude-1000` on rootfs overlay).
  - Candidate 3: copied base rootfs on ext4; `overlay2=root:self`; OCI
    tmpfs `/tmp`.
  - Fake Workspace CAS server (`m2ws`, bearer token) on host
    `169.254.200.1:18090`; manifest mutated `v1` → `v2` while suspended
    (`shared.txt=v1` → `shared.txt=v2` + `extra.txt=hello-v2`).
  - In-memory process state: real `server.mjs` (PID 1, `:8888`) plus a
    detached CommonJS Node background HTTP listener on `:19999` (PID 36)
    holding a random token and in-memory counter.
  - Quiesce: the M1 image has no `/v1/runtime/quiesce` endpoint
    (`POST` returned `404`). Per design §4.2.2 fallback "(or clean idle
    connection close)", the harness ensured zero established connections
    to `:8888` before `runsc checkpoint` and waited; M2 `server.mjs` will
    still implement the quiesce endpoint and live M2 validation will use it.
  - `runsc tar rootfs-upper` was captured **while the sandbox was running**
    for Candidates 2/3: running after `checkpoint` fails with
    `TarRootfsUpperLayer failed: sandbox is not running` (rc=128).

## 4. Results matrix (all 6 assertions)

| Assertion | Candidate 1 (`overlay2=none` + host ext4 overlayfs + tmpfs `/tmp`) | Candidate 2 (`overlay2=all:self`) | Candidate 3 (`overlay2=root:self` + tmpfs `/tmp`) |
|---|---|---|---|
| 1. `mkdir /tmp/claude-1000`, `/var/tmp/m2-probe-dir`, `/home/node/m2-probe-dir` + writes as UID 1000 exit 0 (plus root exec `mkdir /opt/m2-probe-dir` + write) | PASS | PASS | PASS |
| 2. clean idle connection close (quiesce endpoint 404 on M1 image) + `runsc checkpoint --compression=none` rc=0 | PASS (0.064s) | PASS (6.434s) | PASS (0.114s) |
| 3. fresh netns/bundle `runsc restore --detach` rc=0; `server.mjs` PID 1 same; bg listener PID 36 same token/counter `1→2→3→4`; HTTP 200 | PASS | PASS | PASS |
| 4. `/tmp/claude-1000/ephemeral.txt=tmp1`, `/var/tmp/m2-probe-dir/root.txt=root1`, `/home/node/m2-probe-dir/root.txt=home2`, `/opt/m2-probe-dir/root.txt=opt1` survive restore | PASS | PASS | PASS |
| 5. `/agent-home/state.txt=home1` survives restore; fresh empty `/workspace` hydrated from CAS v2 (`shared.txt=v2`, `extra.txt=hello-v2`) with process/PID/markers intact | PASS | PASS | PASS |
| 6. extract `fs/rootfs-upper.tar.zst` into fresh rootfs; fresh `overlay2=none` boot preserves `/var/tmp/m2-probe-dir/root.txt=root1` and `/home/node/m2-probe-dir/root.txt=home2` | PASS | PASS | PASS |
| **Overall** | **PASS 6/6 — SELECTED** | PASS 6/6 | PASS 6/6 |

Selected winner by rule: **Candidate 1**.

## 5. Detailed evidence (Candidate 1, selected)

- Source boot `runsc ... --overlay2=none run --bundle ... --detach`: rc=0,
  health `200 {"status":"ok",...,"build":"fnos-20261217044934"}`.
- Marker writes as UID 1000 succeeded (`uid=1000 gid=1000`); root
  `runsc exec --user 0:0` wrote `/opt/m2-probe-dir/root.txt=opt1` (rc=0).
- Checkpoint files: `checkpoint.img` 140,473 B, `pages.img` 36,421,632 B,
  `pages_meta.img` 4,627 B; checkpoint rc=0 (0.064s).
- `fs/agent-home.tar.zst` 261 B (contains `state.txt=home1`).
- `fs/rootfs-upper.tar.zst` archived from host ext4 upperdir with
  `tar --xattrs --acls -cf - -C <upperdir> . | zstd -1`.
- Restore into fresh netns + fresh upper (extracted rootfs-upper) + fresh
  `/agent-home` (extracted agent-home tar) + fresh `/workspace` + fresh
  bundle: `runsc restore --image-path=... --bundle=... --detach` rc=0;
  health reachable immediately (0.004s after command returned in probe;
  real Holder-Pod/S3 path measured in live M2 validation).
- Unchanged server.mjs PID `1`; background listener PID `36`, token
  `m2bg-835997`, counter continued across restore (`1` pre, `2` pre,
  `3` post-restore, `4` post-hydrate).
- Post-restore files: `/tmp/claude-1000/ephemeral.txt=tmp1`,
  `/var/tmp/m2-probe-dir/root.txt=root1`,
  `/home/node/m2-probe-dir/root.txt=home2`,
  `/opt/m2-probe-dir/root.txt=opt1`, `/agent-home/state.txt=home1`.
- CAS hydrate after restore: `POST /v1/workspace/hydrate` returned
  `200 {"ok":true,"entries":4,"bytes":10}`; `/workspace/shared.txt=v2`,
  `/workspace/extra.txt=hello-v2`; markers and process unchanged.
- Fallback extraction: upper tar extracted into fresh upper + overlayfs
  lower=base, booted fresh with `overlay2=none`; `/var/tmp/m2-probe-dir/root.txt=root1`
  and `/home/node/m2-probe-dir/root.txt=home2` preserved; `/tmp` tmpfs
  marker is intentionally absent (`MISSING`), as expected for
  `memory → rootfs` fallback (only memory restore keeps `/tmp`).
- Candidate 2 evidence: checkpoint rc=0 (6.434s), `runsc tar rootfs-upper`
  while running rc=0 (0.016s), restore rc=0, all markers survive; rootfs
  extraction into fresh rootfs copy preserves `/var/tmp` marker and
  `/home/node` marker.
- Candidate 3 evidence: checkpoint rc=0 (0.114s), `runsc tar rootfs-upper`
  while running rc=0 (0.007s), restore rc=0, all markers survive; rootfs
  extraction preserves `/var/tmp` and `/home/node` markers.

## 6. Caveats / input for M2 implementation

1. **`/run` is tmpfs (3.1 GiB) on fnOS**, not root ext4. The design's
   "root ext4 overlayfs at `/run/ccs-work/<id>`" must be implemented with
   host ext4 backing while preserving the container-visible path:
   recommended DaemonSet hostPath `/var/lib/ccs-runtime/work` (root ext4)
   mounted at `/run/ccs-work`, and unpacked image rootfs under
   `/var/lib/ccs-runtime/images/<digest>/rootfs` (also on root ext4, mounted
   into the agent container at a stable path). Do not put overlay
   `upperdir`/`workdir` or unpacked image rootfs on tmpfs `/run`.
2. **`runsc tar rootfs-upper` requires a running sandbox** (`sandbox is not
   running` after `checkpoint`). Under selected Candidate 1 this is avoided
   by archiving host `upperdir` directly with `tar --xattrs --acls | zstd -1`.
3. **OCI tmpfs `/tmp`**: Candidate 1 relies on the OCI `tmpfs` mount for
   `/tmp`; it survived checkpoint/restore in Sentry memory. Keep `/tmp` as
   an OCI tmpfs (`mode=1777,size=256m`), not on the overlay upper.
4. **`/opt` permission**: `/opt` in the image is root-owned `0755`; UID
   1000 `mkdir /opt/...` fails with POSIX `EACCES` (not an overlay bug).
   UID-1000 rootfs-outside-`/tmp` checks use `/var/tmp/m2-probe-dir` and
   `/home/node/m2-probe-dir`; rootfs `/opt` mkdir was verified as root via
   `runsc exec --user 0:0` and persisted through checkpoint/restore/fallback.
5. **Netns**: configured netns with `lo` UP and veth IP/Fixed MAC worked
   for source, fresh restore netns, and fallback. Holder-Pod implementation
   must reproduce fixed IP `169.254.200.2/30`, gateway `169.254.200.1/30`,
   MAC `02:cc:5a:00:00:01` on every Holder Pod before restore.
6. **Backups before M2 changes (fnOS):** DB dump
   `~/m2-backup/cloud_agent-20261219121636.sql`; manifests
   `~/m2-backup/{default-resources.yml,runtimeclasses.yaml,workloads.yaml,sandboxes.yaml}`;
   pre-M2 gateway image `ccs-gateway:fnos-m1` (rollback reference).
