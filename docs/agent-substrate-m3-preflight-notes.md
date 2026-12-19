# M3-0 Preflight Notes — Kata + QEMU Memory Snapshots (Mandatory Gate)

> Date: 2026-12-19. Target: fnOS (`192.168.0.112`, 16C/30GiB, kernel
> `6.18.18.c1186-trim`, k3s `v1.37.3+k3s1`, containerd `2.3.7-k3s1`).
> Image: real `claude-code-sandbox:fnos-m2c` (build `fnos-m2c`, digest
> `sha256:a2ccdde8...`); guest kernel `/opt/kata/share/kata-containers/vmlinuz.container`
> (`6.12.13`); QEMU `9.1.2 (kata-static)`; static busybox initramfs v1.
> Result: **ALL 10 M3-0 assertions PASS (30/30 checks, 0 failures)**.
> Raw result JSON on fnOS: `~/m3-preflight/preflight-results.json`.

## 1. Pinned decision (locked before `driver_kata.go`)

| Item | Selected / verified value |
|---|---|
| Migration mode | **`mig=exec-zstd`** primary (checkpoint 3.03s, restore 1.28s, 135.79 MiB total at 1024 MiB RAM; `mapped-ram` not needed) |
| Rootfs apply mode | **`rootfs_apply_mode=host-virtiofs`** (host path resolved through containerd shim/virtiofsd mount namespace: `/proc/<virtiofsd-pid>/root/<container-id>/rootfs`; coherency verified immediately inside native Kata guest with `virtio_fs_cache = "auto"`; no Plan B-1/B-2/Plan C required) |
| QEMU machine | `-machine q35,accel=kvm,usb=off,vmport=off` (works for migration; no `kernel_irqchip=split` needed) |
| CPU model | `-cpu host,pmu=off` (Decision #5; `x86-64-v3` unavailable) |
| PCI layout | **`pci=v1`**: `0x4` `virtio-net-pci` MAC `02:cc:5a:00:00:01`; `0x5` RO `drv_base` `ccs-base`; `0x6` `drv_state` `ccs-state` (2048 MiB); `0x7` `drv_ws` `ccs-ws` (4096 MiB); **no** `virtio-serial`/`vhost-vsock` |
| Guest init version | `CCS_KATA_INIT_VERSION=v1` (`kata-initrd.img`, `/init` stamped `v1`) |
| Kernel SHA-256 | `2023def758f394a3755b40f93176677165b76e5870885f87793234fd0111dd4c` |
| Initrd SHA-256 | `7c6379b9eef08255b5fd3f0ffa73de7dcab942aeb89ec8ebb89cd07a5399cc4f` |
| Base rootfs ext4 SHA-256 | `c963b005ba9929666208444cf807802528bf727fa38f6385691b4587399a20b1` (built from current image rootfs; image digest/build tag tracked separately) |
| `runtime_version` | `kata=3.14.0+qemu=9.1.2+machine=q35+kernel=2023def758f3+initrd=7c6379b9eef0+cpu=host+mig=exec-zstd+pci=v1` |
| Guest DNS | inherited from Holder Pod kubelet resolv.conf: nameserver `10.43.0.10`, search `default.svc.cluster.local svc.cluster.local cluster.local`, `ndots:4` |

`manifest.json` `hardware_profile` pins: `machine_type: "q35"`,
`machine_opts: "accel=kvm,usb=off,vmport=off"`, `cpu_model: "host,pmu=off"`,
`vcpus`, `memory_mb`, full `kernel_sha256`, full `initrd_sha256`,
`guest_init_version: "v1"`, `migration_mode: "exec-zstd"`, `pci_layout: "v1"`,
`pci_devices` (slots `0x4..0x7`, MAC/IP/serials/disk sizes), `net_mac`,
`net_ip`.

## 2. Built artifacts & boot setup

- `kata-initrd.img`: 1,140,101 bytes, built by `scripts/build-kata-initrd.sh`
  (`v1`, static busybox, reproducible cpio+gzip; SHA-256 above). Guest kernel
  6.12.13 has `virtio_blk`, `virtio_net`, `virtio_pci`, `ext4` and `overlay`
  built-in (no guest modules needed in initrd).
- `/var/lib/ccs-runtime/image-rootfs.ext4`: 1,174 MiB ext4 (`mke2fs -t ext4 -O
  ^has_journal -m 0 -d image-rootfs`), mode `0444`, built from the live unpacked
  `claude-code-sandbox:fnos-m2c` rootfs.
- Holder-like environment: existing `claude-sandbox-pool-holder` Pods used as
  source (`claude-sandbox-pool-holder-fgghf`, UID
  `27846e8c-539b-4596-aa04-c385a5c9f108`, IP `10.42.0.225`) and destination
  (`claude-sandbox-pool-holder-vpjgf`, UID
  `6a259670-b468-4fb3-a1b2-7c05419c8aff`, IP `10.42.0.224`) Holder netns/IPs.
  TAP device `169.254.200.1/30` in each Holder netns, `lo` UP, IPv4 forwarding,
  1:1 DNAT/SNAT (`podIP <-> 169.254.200.2`), per-sandbox cgroup under Holder
  slice (`memory.max = (1024+256) MiB`, `cpu.max = 200000 100000`). QEMU PID
  verified in Holder-slice cgroup, not runtime-agent cgroup.
- `/var/lib/ccs-runtime/work` root ext4 per-sandbox work dir with sparse
  `overlay-home.ext4` (2 GiB logical) and `workspace.ext4` (4 GiB logical).
- Fresh ext4 workspace disks have a root-owned `lost+found`; the initrd removes
  `/newroot/workspace/lost+found` on boot and `create_sparse_ext4` removes it via
  `debugfs` for fresh restore disks so UID 1000 `server.mjs` workspace hydrate
  can `scandir('/workspace')` cleanly.
- Checkpoint rootfs-upper capture uses `mount -o loop,ro,noload` (plain `ro`
  mount fails because the guest ext4 journal needs recovery) and GNU tar
  `--xattrs --xattrs-include=* --acls --numeric-owner` piped to `zstd -1 -T2`.
- M3-0-only `/init` hook: optional `ccs.root_exec_b64` kernel cmdline script run
  as root in the new root before `switch_root` (used only by the preflight
  harness to perform root-only system-path whiteout/opaque mutations; production
  `driver_kata` never passes this parameter).

## 3. Assertion results (30/30 PASS)

1. **Boot & real LLM turn** — source VM booted in **1.21s** to `/healthz 200`;
   `server.mjs` running as PID 1 UID 1000; `/etc/ccs-kata-init-version=v1`; env
   cmdline hook exported (`M3_PREFLIGHT=1`); guest resolves
   `ccs-gateway.default.svc` (`10.43.45.29`) and `api.deepseek.com`; real
   DeepSeek LLM turn completed through gateway LLM proxy in **2.73s** with
   assistant text `M3OK`.
2. **Filesystem/process mutations** — UID 1000 wrote
   `/tmp/claude-1000/ephemeral.txt=tmp1`,
   `/var/tmp/m3-probe-dir/root.txt=root1`, `/agent-home/state.txt=home1`,
   `/workspace/shared.txt=v1`, `/home/node/m3-added.txt=m3-added`, appended
   `#m3-overwrite` to `/home/node/.bashrc`, deleted
   `/home/node/.bash_logout`; root hook deleted `/usr/share/base-files/motd`,
   deleted `/usr/share/doc/base-files`, replaced `/usr/share/common-licenses`
   with opaque dir containing `new.txt=opaq-m3`, added
   `/opt/m3-root-added.txt=root-added`. Detached background HTTP listener
   `127.0.0.1:19999` started with random token/PID/counter.
3. **Quiesce + QMP checkpoint (`exec:zstd`)** — `/v1/runtime/quiesce` 200 in
   **9 ms**; QMP `stop` + `migrate "exec:zstd -1 -T2 > .../vm-state.zst"`
   completed in **3.03s** (downtime 24 ms); `fs/overlay-home.ext4.zst`
   (~118 KB) and `fs/rootfs-upper.tar.zst` (4.2 KB, contains char-dev 0:0
   whiteouts + `trusted.overlay.opaque=y`) captured in 0.89s; total checkpoint
   **3.93s** (≤4.5s SLO). Source QEMU quit cleanly.
4. **Fresh Holder restore** — new QEMU PID launched in second Holder netns/IP
   and fresh Holder-slice cgroup with `-incoming defer`; QMP
   `migrate-incoming exec:zstd -d -c` completed in **0.36s**; `cont` +
   `/healthz 200`; total restore **1.28s** (≤3.5s SLO); disk decompress 0.74s.
5. **State survival after restore** — same `server.mjs` PID 1; background
   listener same PID/token, counter incremented; `/tmp/claude-1000/ephemeral.txt`,
   `/var/tmp/m3-probe-dir/root.txt`, `/agent-home/state.txt`, rootfs additions,
   overwrites, deletions and opaque directory all preserved; zero `.wh.*` files
   or overlay char devices leaked inside guest.
6. **External Workspace CAS reconciliation** — gateway workspace updated
   `shared.txt=v2` + `extra.txt=hello-m3-v2`; guest `POST /v1/workspace/hydrate`
   via `http://ccs-gateway.default.svc:8080` hydrated fresh `/dev/vdc` to
   `ws=v2`/`extra=hello-m3-v2` while restored `server.mjs`/listener stayed alive
   and kept incrementing.
7. **Snapshot layout & 20Gi budget** — `qemu/vm-state.zst` 142,264,488 B;
   `fs/overlay-home.ext4.zst` 117,869 B; `fs/rootfs-upper.tar.zst` 4,221 B;
   total **142,386,578 B = 135.79 MiB** (well under 350 MiB target and 500 MiB
   escalation threshold at 1024 MiB guest RAM).
8. **Native Kata Pod `ApplyRootfsDiff` coherence** — standalone
   `runtimeClassName: kata-qemu` Pod (`claude-code-sandbox:fnos-m2c`) launched
   successfully. **Important fnOS/Kata 3.14 finding**: the host path
   `/run/kata-containers/shared/sandboxes/<sandbox-id>/mounts/<cid>/rootfs`
   exists but is empty; the container rootfs overlay mount lives in the
   containerd-Kata shim/virtiofsd mount namespace and is accessed on the host via
   **`/proc/<virtiofsd-pid>/root/<container-id>/rootfs`** (hostPID/privileged
   agent can resolve it). Applying `fs/rootfs-upper.tar.zst` to that path with
   whiteout/opaque semantics was **immediately visible inside the Kata guest**
   under default `virtio_fs_cache = "auto"`: all additions/overwrites/deletions/
   opaque-dir replacement reflected with zero `.wh.*`/char-dev leakage.
   (`virtio_fs_cache` valid values in Kata 3.14 are `auto|always|never`;
   `"none"` is rejected as invalid; back-to-back Plan B-1 was not needed and the
   original config was restored unchanged. Backup at
   `~/m3-preflight/configuration-qemu.toml.orig`.)
9. **State reconcile & cleanup dry-run** — QMP `query-status` returned
   `running`, `/proc/<qemu-pid>/cmdline` matched the sandbox `-name`; after QMP
   `quit` + cleanup, zero leaked QEMU processes, QMP sockets, `ccst*` TAPs,
   `ccs-sandbox-m3*` cgroups, or work dirs remained.
10. **Kernel modules / `/dev/net/tun`** — `kvm`, `kvm_amd`, `vhost_vsock`,
    `vhost_net`, `tun`, `xfrm_user` loaded; `/dev/net/tun` char device accessible
    inside privileged `ccs-runtime-agent` container.

## 4. Decision-rule outcome & escalation check

- `mig=exec-zstd` selected: all migration assertions pass with checkpoint 3.03s
  (≤4.5s) / restore 1.28s (≤3.5s), total snapshot 135.79 MiB (<350 MiB).
- `rootfs_apply_mode=host-virtiofs` selected: host write to
  `/proc/<virtiofsd-pid>/root/<cid>/rootfs` is coherent immediately with default
  `virtio_fs_cache = "auto"`; Plan B-1 (`virtio_fs_cache=never`), Plan B-2
  (guest `kata-runtime exec`), and Plan C (`memory → volumes`) are not needed.
- No escalation trigger fired: real Claude image booted and completed a real
  DeepSeek turn under minimal initrd + virtio-blk; exec:zstd passed; snapshot
  135.79 MiB < 500 MiB.
- Implementation implications pinned for M3:
  - `runtime_version` / `hardware_profile` values in §1 above.
  - `KataDriver.ApplyRootfsDiff` must resolve the native Kata Pod rootfs through
    the shim/virtiofsd mount namespace (scan `virtiofsd` processes for
    `/proc/<pid>/root/<cid>/rootfs`), not the empty host `/run/kata-containers/.../mounts/<cid>/rootfs`.
  - Kata rootfs fallback archive excludes/ignores the guest `/tmp` (tmpfs) and
    treats `/workspace` and `/agent-home` as authoritative separately; fresh
    workspace disks remove `lost+found`; checkpoint loop mount uses
    `ro,noload`.
