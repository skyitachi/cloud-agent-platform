# M0 Bring-Up & Runtime Verification Probe Notes

> Executed on fnOS (`192.168.0.112`, Debian 12, kernel `6.18.18.c1186-trim`, 16C/30GiB, k3s `v1.37.3+k3s1`, containerd `2.3.7-k3s1`).
> Date: 2026-12-19. Companion design: `docs/agent-substrate-runtime-design.md`.
> No M1–M4 control-plane code or schema changes were made.

## 1. Installed runtimes / versions

| Component | Version / path | Notes |
|---|---|---|
| gVisor `runsc` | `runsc version release-20261214.0`, spec `1.2.1` | `/usr/local/bin/runsc`; also `/usr/local/bin/containerd-shim-runsc-v1` and `/usr/local/bin/gvisor-bin/*` |
| Kata Containers | `kata-runtime 3.14.0` | `/opt/kata` (root ext4); shim symlinks in `/usr/local/bin` |
| Kata QEMU | `QEMU emulator version 9.1.2 (kata-static)` | `/opt/kata/bin/qemu-system-x86_64` |
| Kata virtiofsd | `1.13.0` | `/opt/kata/libexec/virtiofsd` |
| Guest kernel (Kata) | `6.12.13` (`vmlinuz.container` / `kata-containers-initrd.img`) | kernel + initrd boot mode |
| KVM | `/dev/kvm` present; kvm/kvm_amd loaded | amd64, vmx/svm count 16 |

gVisor release distribution changed: `release-20261214.0` is a GitHub release tarball
`gvisor-x86_64.tar.bz2` (+ `SHA512SUMS`), not the old GCS `x86_64/runsc` URL.
The tarball contains `runsc`, `containerd-shim-runsc-v1`, and a `gvisor-bin/` directory of
sidecar helpers (`gvisor_sentry`, `runsc-gofer`, `checkpointgofer`, ...). `gvisor-bin/` must be
installed next to `runsc` (or pointed to via `GVISOR_SIDECAR_BINARIES_DIR`).

Kata `kata-static-3.14.0-amd64.tar.xz` sha256:
`3ec3a62f29042ac0d72f9f28625e053e6dc9f1fe59e31ff6d9437c579821fd19`.

## 2. M0-1: k3s containerd 2.3.7 config schema & template

- Generated config: `/vol2/rancher/k3s/agent/etc/containerd/config.toml`
  - `version = 3`
  - `imports = ["/vol2/rancher/k3s/agent/etc/containerd/config-v3.toml.d/*.toml"]`
  - CRI runtime plugin path: `[plugins.'io.containerd.cri.v1.runtime']`
- k3s `v1.37.3+k3s1` (`pkg/agent/containerd/config.go`) checks `config-v3.toml.tmpl` first,
  then `config.toml.tmpl`. `config-v3.toml.tmpl` is executed with
  `{{ template "base" . }}` supported (validated from k3s source `ParseTemplateFromConfig`).
- Both installers write only marker-delimited blocks into
  `/vol2/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl`, using
  `{{ template "base" . }}`; k3s regenerates `config.toml` on restart.
- Backups (root ext4) before edits: `/var/backups/ccs-containerd/<timestamp>-{gvisor,kata}/`
  (original `config.toml` backed up; later runs include template/config copies).
- `crictl` on fnOS needs `K3S_DATA_DIR=/vol2/rancher/k3s` because the k3s data dir is not
  `/var/lib/rancher/k3s`; the scripts/validator use that env var.
- Registered handlers (verified via `crictl info`):
  - `runsc`: `runtime_type = "io.containerd.runsc.v1"`, `ConfigPath = "/etc/containerd/runsc.toml"`
  - `kata-qemu`: `runtime_type = "io.containerd.kata-qemu.v2"`, `privileged_without_host_devices = true`, `pod_annotations = ["io.katacontainers.*"]`, `ConfigPath = "/etc/kata-containers/configuration-qemu.toml"`
- `/etc/containerd/runsc.toml` final:
  `log_path="/var/log/runsc/%ID%/shim.log"`, `log_level="warning"`,
  `[runsc_config] platform="systrap" network="sandbox" directfs="true" overlay2="all:self"`.

## 3. M0-2: gVisor probes

### Versions / flags

- `runsc --version` → `runsc version release-20261214.0` / `spec: 1.2.1`.
- `platform` default `systrap`; `network` default `sandbox`; `directfs` default `true`;
  `overlay2` default `root:self`.
- Connection/save flags on this release:
  - `-allow-connected-on-save` (bool, default false; "Allow network connections to stay established on save.")
  - `-allow-live-tcp-migration` (bool, default true; if false, connected TCP endpoints are terminated during save/restore)
  - `-net-disconnect-ok` (bool, default true; disconnect open network/unix sockets on save)
  - `-save-restore-netstack` → **DEPRECATED, no effect** (default true)
- Checkpoint flags: `-image-path`, `-compression none|flate-best-speed`, `-direct`,
  `-leave-running`, `-fs-checkpoint-paths value`, `-state-engine wire|graph`.
  There are **no** `--save-fs` / `--with-rootfs` flags on this release; filesystem capture is
  via `-fs-checkpoint-paths` / `runsc fscheckpoint` / `runsc tar rootfs-upper`, restored via
  `-fs-restore-image-path`.
- Restore flags: `-image-path`, `-bundle`, `-detach`, `-fs-restore-image-path`,
  `-direct-io auto|on|off`, `-pid-file`, etc.
- `runsc tar rootfs-upper -file ... <container-id>` exists.
- `runsc fscheckpoint --image-path=... --leave-running --path=/tmp <id>` on our
  `overlay2=all:self` container failed with:
  `checkpointing filesystem for container "...": bundle 0: no checkpointable filesystems`.

### Standalone checkpoint/restore round-trip (PASS)

Probe: OCI bundle with static Go HTTP server (`/app/server`, listens `0.0.0.0:18080`,
in-memory counter + PID), static busybox, rootfs writable, named netns `/run/netns/gvprobe`
with `lo` up, flags:
`--root=/var/lib/ccs-probe/runsc4 --platform=systrap --network=sandbox --directfs=true --overlay2=all:self`.

- Source queries: `{"counter":2..4,"pid":1,...}`; wrote `/tmp/fs-marker` in container writable rootfs.
- `runsc checkpoint --image-path=... --compression=none probe4` → rc 0, container stopped;
  artifacts `checkpoint.img` (74 KB), `pages.img` (1.05 MB), `pages_meta.img` (4.4 KB) for idle server.
- `runsc restore --image-path=... --bundle=... --detach probe4r` → rc 0.
- After restore, `wget` to `127.0.0.1:18080` returned `counter:5`, then `6` with the same
  `started_at`/PID; `/tmp/fs-marker` still present; `/proc/net/dev` shows `lo`; listener accepted
  new connections. **Process memory, listener socket, and writable overlay upper layer survived.**
- With `overlay2=all:self`, the writable rootfs upper layer is in the sentry-side filestore and was
  preserved by the memory checkpoint itself (`/tmp/fs-marker` survived); no separate fs artifact
  was needed in this probe.

### Network / netstack caveats (important)

- gVisor `--network=sandbox` **scrapes addresses/interfaces from the network namespace the sandbox
  is given**. A bare runsc-created/null netns (or a netns whose `lo` is down/unconfigured) shows
  `/proc/net/dev` header only and connecting to `127.0.0.1` returns `Network unreachable`.
  Passing an OCI spec netns path with `lo` up (`127.0.0.1/8`) made loopback work. In k3s, CNI
  already configures the Pod netns (`lo` + `eth0`); Holder-Pod fixed-IP 1:1 NAT must configure the
  Holder Pod netns before restore accordingly.
- With an established loopback TCP connection, default-flags checkpoint to file succeeded
  (`allow-connected-on-save=false`, `allow-live-tcp-migration=true`, `net-disconnect-ok=true`).
  After restore both endpoints/client helper processes were gone (zombies) and `netstat -tn` showed
  no established connections; the listening socket still served new requests. Explicit
  `--allow-connected-on-save=false` behaved the same. The design's `/v1/runtime/quiesce` protocol
  is still required; do not rely on live connected TCP state surviving restore.
- `--network=host` standalone probe still had no host listener visible in our bundle test (PID 1 was
  alive but no host listener/interface), so continue using `--network=sandbox` with a configured
  Pod/Holder netns.

### Native containerd gVisor Pod checkpointing

- With a running `runtimeClassName: gvisor` Pod, the shim's runsc state root is
  **`/run/containerd/runsc/k8s.io`** (not under `/run/k3s/containerd`), while the OCI bundle is
  `/run/k3s/containerd/io.containerd.runtime.v2.task/k8s.io/<container-id>`.
- `runsc --root=/run/containerd/runsc/k8s.io list` shows both sandbox ID and app container ID.
- `runsc --root=/run/containerd/runsc/k8s.io ... checkpoint --image-path=... --compression=none --leave-running <app-container-id>`
  succeeded (rc 0; produced `checkpoint.img/pages.img/pages_meta.img`) and the Pod remained Running.
- Conclusion: native Pods **can be checkpointed** via the exposed runsc root, but restoring requires
  a new sandbox/bundle (containerd/kubelet cannot restore in place; Holder-Pod still required).
  Recommendation stands: `fidelity=memory` actors should boot on Holder Pods from Turn 1.

## 4. M0-3: Kata + QEMU probes

### Host prerequisite bug found & fixed: `xfrm_user`

- Kata 3.14.0's vendored `vishvananda/netlink v1.2.1-beta.2` creates
  `NETLINK_ROUTE`, `NETLINK_XFRM`, and `NETLINK_NETFILTER` sockets when building a netlink handle.
- On fnOS, `CONFIG_XFRM_USER=m` exists as a module (`xfrm_user.ko.xz`) but is **not autoloaded**.
  Inside a fresh Pod netns, `socket(AF_NETLINK, SOCK_RAW, NETLINK_XFRM)` returned
  `EPROTONOSUPPORT (93)`, which surfaced as:
  `failed to create shim task: protocol not supported`.
- `modprobe xfrm_user` fixes it. `install-kata.sh` now loads & persists
  `kvm`, `kvm_amd|kvm_intel`, `vhost_vsock`, `vhost_net`, `tun`, `xfrm_user` in
  `/etc/modules-load.d/kata.conf`.

### QEMU migration capability

- Bundled QEMU 9.1.2 (kata-static) `query-migrate-capabilities` includes:
  `xbzrle, auto-converge, zero-blocks, postcopy-ram, multifd, ..., mapped-ram`.
- `migrate-incoming` command is present; `mapped-ram` capability must be enabled on **both**
  source and destination (`migrate-set-capabilities` before `migrate` / `migrate-incoming`),
  otherwise destination fails with
  `Capability mapped-ram is off, but received capability is on`.
- CPU model: `-cpu help` has no `x86-64-v3` (also no `x86-64-v2/v4`); `-cpu x86-64-v3` fails
  (`unable to find CPU model 'x86-64-v3'`). Kata 3.14 `configuration-qemu.toml` also has no
  `cpu_model` key (only `cpu_features`); Kata launches `-cpu host,pmu=off`. So decision #5
  fallback applies: effective CPU model is `host` on this bundle.

### Standalone QEMU migration probe with sparse ext4 virtio-blk disk (PASS)

Probe: Kata guest kernel `6.12.13` + custom 684 KB busybox initramfs (mounts ext4 `/dev/vda`
sparse 512 MB disk, ticks counter to serial and `/mnt/overlay/counter`), QEMU:
`-machine q35,accel=kvm -cpu host -smp 2 -m 256 -drive file=...,if=virtio,format=raw,cache=none,id=vda`
plus QMP unix socket, `-serial file:...`.

- **mapped-ram**: source `stop` → `migrate-set-capabilities mapped-ram=true` →
  `migrate file:.../vm-state.bin` → `status: completed` (downtime ~7–8 ms, 256 MB RAM).
  Dest `-incoming defer` → `migrate-set-capabilities mapped-ram=true` →
  `migrate-incoming file:...` → `status: completed` → `cont`.
  Dest serial console continued `QEMU_PROBE_TICK 4` after source stopped at tick 3; no fresh boot
  marker. PASS. `du` sparse file: ~51 MB allocated, 263 MB logical.
- **exec:zstd**: source `migrate exec:zstd -1 -T2 > .../vm-state.zst` → completed (25 MB);
  dest `migrate-incoming exec:zstd -d -c .../vm-state.zst` → completed → `cont`; dest ticks
  continued at 4. PASS.
- Sparse ext4 overlay disk worked with virtio-blk: guest mounted `/dev/vda` ext4, wrote counter,
  disk allocation grew ~456 KB → ~584 KB; destination continued writing after restore.
- QMP socket path for native Kata Pods: `/run/vc/vm/<sandbox-id>/qmp.sock` exists (QEMU is also
  started with `-qmp unix:fd=3,server=on,wait=off`). Kata's native QEMU argv uses
  `-machine q35,accel=kvm -cpu host,pmu=off -m 1024M,slots=10,maxmem=32516M`,
  `-device virtio-scsi-pci -chardev ... vhost-fs.sock -device vhost-user-fs-pci`,
  `-netdev tap,vhost=on`, `-object memory-backend-file,id=dimm1,size=1024M,mem-path=/dev/shm,share=on -numa node,memdev=dimm1`,
  `-kernel vmlinuz-6.12.13-147 -initrd kata-alpine-3.18.initrd`.

### virtiofsd migration probe

- Installed `virtiofsd 1.13.0` supports `--migration-mode` (default `find-paths`,
  or `file-handles`) and `--migration-on-error`.
- Full QEMU migration round-trip with `virtiofsd` (`vhost-user-fs-pci` + shared memfd backend,
  from source `migrate file:` to dest `migrate-incoming file:` with separate virtiofsd instances)
  **completed and the destination continued execution** (`PASS`). virtiofsd logged a warning:
  `Front-end did not announce migration to begin, so we failed to prepare for it; collecting data now.
  If you are doing a snapshot, that is OK; otherwise migration downtime may be prolonged.`
- So on this installed bundle, virtiofsd is **not a hard migration blocker** for a snapshot-to-file
  round trip, but it collects path data at migration time (potential downtime) and couples source/
  destination to the shared directory. `virtio-blk` sparse ext4 remains the cleaner design for
  `kata-qemu` `memory` fidelity (quiescent disk, no host path coupling), but the design's
  "virtiofsd blocks migration" premise should be corrected to this measured behavior.

## 5. RuntimeClass validation (fnOS smoke Pods)

`deploy/fnos/validate-runtimes.sh` PASS (final run after cleanup; 8.5s):

- Cluster: 1/1 nodes Ready, all existing Pods Running/Ready (`ccs-gateway` ×2, `ccs-postgres`,
  `rustfs`, `claude-sandbox-pool`, controller, CoreDNS, local-path, metrics-server).
- RuntimeClasses: `gvisor` handler `runsc` nodeSelector `sandbox.gvisor=true`;
  `kata-qemu` handler `kata-qemu` nodeSelector `sandbox.microvm=true` (no taint on fnOS).
- Node `fnos` labeled `sandbox.gvisor=true` and `sandbox.microvm=true`; no taint applied.
- gVisor Pod (busybox 1.38.0): `uname -r` = `4.19.0-gvisor` vs host `6.18.18.c1186-trim`;
  `dmesg` contains `Starting gVisor...`; DNS resolves `ccs-gateway.default.svc.cluster.local`
  (`10.43.45.29`); host showed `runsc` process.
- Kata Pod: `uname -r` = `6.12.13` vs host; `/dev/kvm` absent (`KVM_ABSENT`); DNS resolves;
  host showed `qemu-system-x86_64` process.
- k3s stayed `active` and node Ready across both containerd template edits/restarts; existing
  workloads unaffected.

## 6. Recommended corrections / notes for M1–M3

1. **fnOS kernel module prerequisite (M1/M3)**: `install-kata.sh` (and `build/deploy docs`) must
   load/persist `xfrm_user` (+ `vhost_vsock`, `vhost_net`, `tun`, KVM module). Without `xfrm_user`,
   every Kata Pod fails at shim Create with `protocol not supported`.
2. **gVisor packaging (M1/M2)**: update `build-assets.sh` to fetch the current GitHub release
   tarball (`gvisor-x86_64.tar.bz2` + `SHA512SUMS`, verified `release-20261214.0`), and install
   `gvisor-bin/` sidecar helpers next to `runsc`. The old GCS per-binary URL returns 404 for
   current releases.
3. **`runsc` checkpoint/restore flags (M2)**: design §4.2.2 should replace `--save-fs` / `--with-rootfs`
   references; this release exposes `-fs-checkpoint-paths` / `runsc fscheckpoint` /
   `-fs-restore-image-path` and `runsc tar rootfs-upper`. `-save-restore-netstack` is deprecated/no-op.
   `overlay2=all:self` includes writable upper in the memory checkpoint; confirm rootfs-upper
   extraction strategy in M2 (e.g., `runsc tar rootfs-upper` or dir-backed overlay) rather than
   assuming `fscheckpoint` works on all configs (our `overlay2=all:self` probe reported
   `no checkpointable filesystems`).
4. **gVisor connected sockets (M2)**: default flags are `allow-connected-on-save=false`,
   `allow-live-tcp-migration=true`, `net-disconnect-ok=true`; checkpoints with active connections
   succeeded but connections did not survive restore. Keep the `/v1/runtime/quiesce` protocol and
   `Connection: close` teardown; do not expect migrated client flows.
5. **gVisor netns (M2)**: `--network=sandbox` scrapes the provided netns; Holder-Pod netns must
   have `lo` configured/up (and fixed-IP veth/NAT) before restore. Native Pod runsc root is
   `/run/containerd/runsc/k8s.io` (bundles under `/run/k3s/containerd/...`); update the
   `ccs-runtime-agent` DaemonSet mount list accordingly if it needs native state (also mount
   `/run/containerd`).
6. **Native Pod checkpoint conclusion (M2)**: native gVisor Pods can be checkpointed via
   `runsc --root=/run/containerd/runsc/k8s.io checkpoint` (tested with `--leave-running`, Pod stayed
   Running), but restore needs a new Holder Pod with matching bundle/netns; keep the design decision
   to always boot `memory`-fidelity actors on Holder Pods from Turn 1.
7. **Kata CPU model (M3)**: QEMU 9.1.2 lacks `x86-64-v3`; Kata 3.14 config has no `cpu_model` key.
   Record effective CPU model (`host`) in `runtime_version`; if `x86-64-v3` portability is required,
   upgrade QEMU/Kata or verify a supported named model (`Skylake-Server` etc.). Current fallback to
   `host` follows decision #5.
8. **Kata virtiofsd (M3)**: measured `virtiofsd 1.13.0` + QEMU 9.1.2 supports snapshot migration
   round-trip (with warning/downtime). Update §4.3 risk wording; still use `virtio-blk` sparse ext4
   for `memory` fidelity because it avoids host-path coupling and gives clean quiescent disk
   capture (validated working: 512 MB sparse ext4, virtio-blk, mounted and continued after
   migration).
9. **QEMU mapped-ram (M3)**: enable `mapped-ram` on both source and destination before migrate /
   migrate-incoming; `exec:zstd` fallback works (`zstd -1 -T2` / `zstd -d -c`). Native Kata QMP
   socket is at `/run/vc/vm/<sandbox-id>/qmp.sock`; Kata native Pods use `virtio-scsi` + `virtio-fs`
   and `-cpu host,pmu=off`, `-m 1024M` (configured default), `-smp 2` (`maxcpus=4`).
10. **Single-node fnOS RuntimeClass (M1/M2)**: `kata-qemu` RuntimeClass retains its existing
    `sandbox.microvm=true:NoSchedule` toleration (harmless on untainted fnOS, supports multi-node
    tainted pools); both labels must be set and no taint applied on single-node fnOS.
