# M2 Implementation & Live Validation Notes

> Scope: **Milestone M2 ONLY** — M2-0 preflight, `ccs-runtime-agent` privileged
> per-node DaemonSet, Holder-Pod WarmPool, gVisor memory checkpoint/restore
> (Candidate 1 rootfs mode), `memory → rootfs → volumes → cold` fallback,
> `PATCH /v1/sessions/{id}/actor`, snapshot GC/watermark, M2 metrics, and fnOS
> packaging/scripts. No M3 Kata+QEMU memory migration and no M4 golden snapshot /
> warm-fork checkpointing / node-local cache.
> Date: 2026-12-19. Target: fnOS k3s `v1.37.3+k3s1` / containerd `2.3.7-k3s1`.
> Preflight artifact: `docs/agent-substrate-m2-preflight-notes.md` (selected
> Candidate 1 `rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp`).

## 1. Unit tests & vet

```bash
cd gateway && GOTOOLCHAIN=go1.26.0 go test -count=1 ./... && go vet ./...
cd ../cmd/runtime-agent && GOTOOLCHAIN=go1.26.0 go test -count=1 ./... && go vet ./...
```

All packages pass (`gateway/actor`, `gateway/api`, `gateway/runtime`,
`gateway/store`, `gateway/snapshot`, `gateway/metrics`, etc.; `runtimeagent`).
Added M2 tests:
- `gateway/runtime/compat_test.go`: every compatibility mismatch field
  (`snapshot_not_ready`, `snapshot_stale`, `fidelity_mismatch`, `arch_mismatch`,
  `runtime_class_changed`, `runtime_version_mismatch`, `rootfs_mode_mismatch`,
  `image_changed`, `build_tag_mismatch`, `sandbox_config_changed`), pool image
  override, config hash, `FakeNodeAgentClient` defaults.
- `gateway/actor/manager_m2_test.go`: fresh memory Holder-Pod boot, memory
  snapshot restore on Holder Pod, runtime_version mismatch → rootfs fallback
  (ApplyRootfsDiff invoked), corrupt snapshot → rootfs → volumes double fallback
  + events/metrics, `allow_fallback=false` fail behavior, uncommitted turn never
  checkpoints, idle checkpoint success/failure (previous `last_snapshot_id`
  preserved), per-actor `IdleTTLSeconds` reaper checkpoint, stale `resuming`
  recovery, `ReapSnapshots` keep=1/stale-ttl/orphan-creating cleanup and
  watermark eviction.
- `gateway/api/runtime_m2_test.go`: PATCH auth (403 editor), validation 400,
  active-turn/transient 409, warm-idle suspend + snapshot invalidation + audit
  `actor.update` before/after, unrelated actor & parent Agent isolation, config
  change invalidation, memory rejected without Holder pool.
- `gateway/store/memory_runtime_test.go`: `UpdateActorRuntime` (clear pointer +
  invalidate snapshot), `ListCreatingActorSnapshots`, `ListAllActorSnapshots`.
- `cmd/runtime-agent/driver_gvisor_test.go`: pinned Candidate 1 flags, sandbox
  env, `tar --xattrs --acls | zstd`/extract round-trip, manifest artifact lookup
  and key sanitization.

## 2. Delivered files (M2)

- `server.mjs`: `GET /v1/runtime/info` (`build,pid,uptime_ms,rss_bytes,active_turn,
  workspace_dirty,harness_preloaded,quiescing`), `POST /v1/runtime/quiesce`
  (`409` active turn, `503` new turns while quiescing, `sync`, idle close,
  `Connection: close`), `POST /v1/runtime/warmup`, `POST /v1/runtime/resume-ack`,
  `/healthz` clears quiescing + `touch()`, incremental
  `/v1/workspace/hydrate` (`incremental:true`, sha256/size diff, stale removal,
  `.workspace` read-only reopen, checksum verification). Existing routes intact.
- `cmd/runtime-agent/`: `main.go`, `netns.go`, `driver.go`,
  `driver_gvisor.go` (Candidate 1, exact verified `release-20261214.0` flags),
  `s3.go`, `Dockerfile`, `go.mod`/`go.sum`, `driver_gvisor_test.go`.
  No `cache.go` (deferred per Decision #3).
- `gateway/runtime/client.go`: `NodeAgentClient`, `HTTPNodeAgentClient`
  (K8s Node InternalIP discovery + static URL override, bearer token),
  `FakeNodeAgentClient` with injectable errors/latency, `PodResolver`/
  `KubePodResolver`/`FakePodResolver`, `CheckMemorySnapshotCompat`,
  `SandboxConfigHash`, pinned `GVisorPinnedRuntimeVersion`.
- `gateway/actor/manager.go`: Holder-Pod Turn-1 boot/restore, warm holder health
  check (2s), memory→rootfs→volumes fallback (`actor.restore_fallback`,
  `ApplyRootfsDiff`), idle checkpoint + `actor.checkpointing/checkpointed/
  checkpoint_failed`, destructive cleanup (`NodeAgent.Destroy`, claim release,
  worker release), `Reap` per-actor idle TTL + stale transitions
  (`suspending=2*CheckpointTimeout+1m`, `resuming=2m`), `SuspendWarmIdleActor`,
  `ReapSnapshots` (keep=1, stale-ttl, orphan creating <10m, 10Gi watermark),
  `SandboxClient` interface for testability.
- `gateway/api/runtime.go`, `api.go`: `PATCH /v1/sessions/{id}/actor`.
- `gateway/store/{store,postgres,memory}.go`: `UpdateActorRuntime`,
  `ListCreatingActorSnapshots`, `ListAllActorSnapshots`.
- `gateway/snapshot/{local,s3}.go`: `PrefixDeleter` + `DeletePrefix`; S3 delete
  now supports sibling `actor-snapshots/` / `golden-snapshots/` keys under the
  shared bucket root.
- `gateway/metrics/metrics.go`: labeled counters/gauges + histograms
  (`ccs_actor_resume_duration_seconds`, `ccs_actor_checkpoint_duration_seconds`,
  `ccs_actor_snapshot_bytes`, `ccs_actor_restore_fallback_total`,
  `ccs_actor_checkpoint_failures_total`, `ccs_workers_active`; `ccs_actor_ctfi_seconds`
  hook reserved).
- `gateway/main.go`: new flags `-runtime-agent-port`, `-runtime-agent-url`,
  `-runtime-agent-token` (env `CCS_RUNTIME_AGENT_TOKEN`),
  `-actor-checkpoint-timeout=30s`, `-actor-restore-timeout=15s`,
  `-actor-snapshot-keep=1`, `-snapshot-stale-ttl=1h`, `-snapshot-gc-interval=5m`,
  `-snapshot-max-total-bytes=10Gi` (bytes); K8s client/pod resolver wiring;
  leader `ccs-snapshot-gc` loop.
- `k8s/claude-sandbox-holder-template.yaml`,
  `k8s/claude-sandbox-holder-warmpool.yaml` (`replicas: 2`),
  `k8s/runtime-agent-daemonset.yaml`, updated
  `k8s/worker-pools-configmap.yaml` (holder pool),
  `gateway/k8s/gateway.yaml` (nodes ClusterRole/Binding + token env + M2 flags).
- `deploy/fnos/build-assets.sh` (runtime-agent build/image/tar + new manifests),
  `deploy/fnos/deploy-platform.sh` (imports runtime-agent, token secret,
  root ext4 dirs, unpacked sandbox rootfs + digest/build-tag files, applies
  runtime-agent/Holder pool, waits health).

## 3. Live deployment on fnOS

Backups before changes:
- DB dump: `~/m2-backup/cloud_agent-20261219121636.sql`
- Resources/manifests: `~/m2-backup/{default-resources.yaml,runtimeclasses.yaml,workloads.yaml,sandboxes.yaml}`
- Previous images still present: `ccs-gateway:fnos-m1`,
  `claude-code-sandbox:fnos-20261217044934`.
- Credentials remain in `~/fnos-deploy/credentials.env` (not modified).

Deployed artifacts:
- Images imported: `claude-code-sandbox:{fnos-m2,fnos-m2c}`,
  `ccs-gateway:{fnos-m2,fnos-m2b}`, `ccs-runtime-agent:{fnos-m2,fnos-m2b}`
  (final live: sandbox `fnos-m2c`, gateway `fnos-m2c`, runtime-agent `fnos-m2b`).
- Secret `ccs-runtime-agent` created (token, 64-hex); `ccs-worker-pools`
  ConfigMap updated with `claude-sandbox-pool-holder` (mode `holder`,
  `supports_memory_snapshot: true`).
- Host root ext4 paths: `/var/lib/ccs-runtime/{work,image-rootfs,image-digest,
  image-build-tag}` (image rootfs unpacked via `ctr images mount` + `cp -a`).
- Holder template/warmpool (`claude-sandbox-pool-holder`, 2 ready) and
  `ccs-runtime-agent` DaemonSet (privileged, hostNetwork, hostPID,
  `dnsPolicy: ClusterFirstWithHostNet`, mounts `/usr/local/bin` RO,
  `/opt/kata` RO, `/dev/kvm`, `/run/ccs-runsc`, `/run/ccs-qemu`,
  `/var/lib/ccs-runtime/work`→`/run/ccs-work`, `/run/ccs-runtime` RO,
  `/run/k3s/containerd` (HostToContainer), `/run/containerd` RO, `/run/vc/vm`,
  `/var/lib/kubelet`, `/sys/fs/cgroup`; no snapshot cache mount).
- Gateway Deployment 2 replicas `ccs-gateway:fnos-m2c` with M2 flags and
  `CCS_RUNTIME_AGENT_TOKEN`; RBAC ClusterRole `ccs-gateway-node-reader`.
- Native `claude-sandbox-template-gvisor` / `-kata` image updated to
  `claude-code-sandbox:fnos-m2c`; legacy pool and M1 pools untouched/healthy.

### Live-discovered fixes applied during M2 bring-up
1. **Nodes RBAC is cluster-scoped**: namespaced Role cannot grant `nodes`
   get/list; added ClusterRole/ClusterRoleBinding in `gateway/k8s/gateway.yaml`.
2. **Holder DNS search domains**: guest `/etc/resolv.conf` now inherits the
   agent Pod's kubelet-provided resolv.conf (search
   `default.svc.cluster.local svc.cluster.local cluster.local`), fixing
   `ccs-gateway.default.svc:18080` resolution inside restored/fresh sandboxes.
3. **Holder Service port**: holder template container declares
   `containerPort: 8888` so the controller-created headless Service exposes
   `8888/TCP` (endpoints + DNS worked).
4. **GC S3 prefix**: gateway snapshot S3 store prefix is `ccs/snapshots`;
   actor snapshot keys live under sibling `ccs/actor-snapshots/...`. S3
   `Delete`/`DeletePrefix` now accept safe sibling actor/golden keys so GC
   removes actual objects (`s3tool stat` verified `MISSING` after deletion).
5. Live actual kubelet path is `/var/lib/kubelet/pods` (not
   `/vol2/rancher/k3s/agent/kubelet/pods` on fnOS); runtime-agent host dirs
   configurable and mount actual path. `/run` on fnOS is 3.1GiB tmpfs, so work
   dirs use host ext4 `/var/lib/ccs-runtime/work` bind-mounted at `/run/ccs-work`.
6. One transient external upstream LLM stall (DeepSeek 5m
   `ResponseHeaderTimeout`, then retry succeeded) was observed in an
   intermediate run; not an M2 defect.

## 4. Live validation results (final state)

All M2 acceptance checks passed on fnOS. Detailed scripts/results live on
fnOS at `~/m2-deploy/{m2_live_validate.py,m2_live_part2.py,m2_final_smoke.py,
live-results.json,s3tool}`.

### A. gVisor `fidelity=memory` full round-trip (real DeepSeek LLM)
- Agent `m2-live-mem-130422`: gvisor/memory, `idle_ttl_seconds=8`,
  `allow_fallback=true`; workspace pre-loaded CAS `shared.txt=v1`, `note.txt=n1`.
- Turn 1 via replica A: `done`, assistant `OK`; worker holder
  `claude-sandbox-pool-holder-tdzd9`, `rsb-cda2206640181f5f`; sandbox UID 1000;
  CAS hydrated `ws=v1`; wrote `/tmp/claude-1000/ephemeral.txt=tmp1`,
  `/var/tmp/m2-probe-dir/root.txt=root1`, `/agent-home/state.txt=home1`;
  background Node listener on `127.0.0.1:19999` token/counter (PID 69).
- Idle TTL checkpoint: events `actor.suspending(will_checkpoint=true) →
  actor.checkpointing → actor.checkpointed → actor.suspended`; snapshot
  `asnap_85dbdb16156c9f2d` ready memory
  (`ws_ver=1, cp_ver=1`, ~6.4MB); SandboxClaim released, no active worker,
  `/run/ccs-runsc` + `/run/ccs-work` cleaned.
- External workspace mutation while suspended via API: workspace version
  `2 → 5`.
- Turn 2 via replica B: `done`; `actor.resumed` `restored_fidelity=memory`,
  `reused=false`, `cache_hit=false`, `restore_ms=...`; fresh Holder Pod
  `claude-sandbox-pool-holder-p64f6` (was `tdzd9`), new `rsb`;
  `/workspace/shared.txt=v2`, `extra.txt=hello-v2`,
  `/tmp/...=tmp1`, `/var/tmp/...=root1`, `/agent-home/state.txt=home1`;
  background process alive same PID/token counter `2 → 3`; server.mjs PID 1.
- Turn 2 idle checkpoint produced snapshot 2 `asnap_cd044e1cef0d96bb` (~7.9MB).

### B. Fallback `memory → rootfs → volumes → cold` (runtime_version mismatch)
- Updated snapshot 2 `runtime_version` to
  `runsc-release-20260101.0+spec=1.2.1+platform=systrap+rootfs_mode=overlay2-none-host-overlayfs-tmpfs-tmp`.
- Turn 3: `done`; `actor.restore_fallback {from: memory, to: rootfs,
  reason: runtime_version_mismatch}`; `actor.resumed restored_fidelity=rootfs`;
  native gVisor pool pod (`claude-sandbox-pool-gvisor-nrqm2`);
  `/var/tmp/m2-probe-dir/root.txt=root1` preserved via
  `ApplyRootfsDiff(fs/rootfs-upper.tar.zst)`, `/agent-home/state.txt=home1`
  (from `.ccs-home.tgz`), `/workspace/shared.txt=v2`, `/tmp/...` missing as
  expected for rootfs fallback.

### C. Corrupt snapshot fallback
- Fresh memory agent/actor; idle snapshot `asnap_e37797bd860c3397`; overwrote
  RustFS `gvisor/pages.img.zst` with corrupt bytes (`s3tool corrupt`).
- Turn 2: agent restore checksum mismatch (`size got=27 want=6434924`);
  `actor.restore_fallback memory→rootfs reason=snapshot_corrupt`;
  `restored_fidelity=rootfs`; turn succeeded; `/var/tmp...=root1`,
  `/workspace/shared.txt=c2` preserved.

### D. `allow_fallback=false`
- Memory agent with `allow_fallback=false`; Turn 1/idle snapshot normal; aged/
  mismatched snapshot runtime_version; Turn 2 `failed`;
  `turn.failed` includes `runtime_version_mismatch`; actor `failed` with
  `actor.failed`; zero `actor.restore_fallback` events; no leaked worker/claim.

### E. `PATCH /v1/sessions/{id}/actor`
- PATCH while turn queued/running → `409 Conflict`.
- Idle suspended memory actor with ready snapshot → PATCH
  `runtime_class=kata-qemu, fidelity=rootfs` → `200`; response
  `invalidated_snapshot_id`; actor updated & `last_snapshot_id` cleared;
  snapshot status `invalidated`; `audit_log` `actor.update` detail contains
  before/after + invalidated snapshot; unrelated actor unchanged; parent Agent
  unchanged.
- Next turn on same session resumed on Kata native pool
  (`claude-sandbox-pool-kata-897r7`), `restored_fidelity=rootfs`,
  `runtime_class=kata-qemu`; workspace CAS hydrated `shared.txt=p1`; kernel
  `6.12.13`.

### F. Cross-replica warm reuse
- Memory actor Turn 1 via replica A, Turn 2 via replica B before idle TTL:
  `actor.resumed restored_fidelity=warm, reused=true`, same `worker_id` and
  Holder Pod, holder `/healthz` check passed.

### G. Crash/stale recovery, GC & storage hygiene
- Injected crashed gateway states: two live holder workers/claims/runsc
  sandboxes; actors set `suspending` (worker expired/stale threshold 2m) and
  `resuming` threshold 2m; force-deleted leader gateway pod
  `ccs-gateway-64cf7b74c5-wpkvz`.
- Surviving replica acquired `ccs-actor-reaper` + `ccs-snapshot-gc` leader
  locks; within ≤2.5m reaper recovered both actors to `suspended` with
  `actor.suspended` recovery events; claims deleted; workers released; runsc
  state/workdirs removed; zero leaked claims/runsc/netns.
- New leader startup GC deleted aged snapshot
  `asnap_85dbdb16156c9f2d` (DB status `deleted`, RustFS manifest/objects
  `MISSING` via `s3tool stat`) while keeping protected latest snapshot
  `asnap_cd044e1cef0d96bb` ready; orphan `creating` row older than 10m marked
  `deleted`.
- Watermark/PVC: ready actor snapshot total ~66.6MB across 10 rows at that
  check (≤ `10Gi` watermark); `ccs-rustfs-data` PVC remains `20Gi`; unit test
  covers watermark eviction of oldest inactive actor snapshot.

### H. M1 regression & runtime isolation
- Native gVisor rootfs session (`claude-sandbox-pool-gvisor`, kernel
  `4.19.0-gvisor`) and Kata opt-in rootfs session
  (`claude-sandbox-pool-kata`, kernel `6.12.13`) completed real-LLM turns and
  hydrated workspace CAS files.
- `deploy/fnos/validate-runtimes.sh` final run: `OK: runtime validation passed.`
  (modules persisted/loaded incl. `xfrm_user`, runsc/kata-qemu handlers,
  containerd snapshot dirs 0755, RuntimeClass smoke probes, `/tmp` mkdir, all
  NetworkPolicy egress block/allow assertions for both gvisor and kata-qemu).
- Legacy pre-M1 session GET `200`; all pods healthy; `/metrics` exposes
  `ccs_actor_resume_duration_seconds_*` etc. after a turn.
- Final cluster: 2 ccs-gateway Running, ccs-runtime-agent 1/1, ccs-postgres,
  rustfs, legacy pool 1 + gvisor 2 + kata 1 + holder 2 ready; 0
  SandboxClaims; runtime-agent `runsc_states=0 workdirs=0 netns=0`.

### Final smoke on final image (`claude-code-sandbox:fnos-m2c`)
- Agent `m2-final-smoke-*`, memory/idle 8, workspace `shared.txt=v1`:
  Turn 1 → markers/identified build `fnos-m2c`; idle checkpoint
  `asnap_6f573c8a0d59eb91` (`build_tag=fnos-m2c`, digest
  `sha256:a2ccdde8...`); external workspace `shared.txt=v2`;
  Turn 2 via replica B restored `restored_fidelity=memory`, `reused=false`,
  `cache_hit=false`, `restore_ms=120`; `/tmp=tmp1`, `/var/tmp=root1`,
  `/agent-home=home1`, `/workspace=v2`; `/v1/runtime/info` build `fnos-m2c`,
  PID 1.

## 5. Rollback (M2 → M1)

1. Restore gateway Deployment from pre-M2 backup:
   `sudo k3s kubectl apply -f ~/m2-backup/default-resources.yaml` contains old
   resources; simpler set image back to `ccs-gateway:fnos-m1` and restore M1
   gateway Deployment YAML saved at `~/m1-backup/gateway-deploy.yaml`
   (old args, no `-runtime-agent-*`/snapshot GC flags). Run
   `rollout status deploy/ccs-gateway`.
2. Remove M2-only objects:
   `kubectl -n default delete -f ~/m2-deploy/manifests/runtime-agent-daemonset.yaml
   -f ~/m2-deploy/manifests/claude-sandbox-holder-warmpool.yaml
   -f ~/m2-deploy/manifests/claude-sandbox-holder-template.yaml`
   and delete ClusterRole/ClusterRoleBinding `ccs-gateway-node-reader`;
   optionally delete Secret `ccs-runtime-agent` and revert
   `ccs-worker-pools` ConfigMap to M1 version (no holder pool).
3. Revert native SandboxTemplate images to `claude-code-sandbox:fnos-20261217044934`
   if desired (old image still present). Legacy/M1 pools untouched.
4. DB schema 0012 is additive and already applied in M1; M2 adds only rows
   (`actor_snapshots`), no new migration. For full DB rollback stop gateway
   writes and restore `~/m2-backup/cloud_agent-20261219121636.sql`.
5. Optional host cleanup: remove `/var/lib/ccs-runtime/{image-rootfs,work}`
   and `/var/run/netns/ccs-*` if present (none currently); keep containerd
   0755 snapshot fix, `/etc/containerd/runsc.toml overlay2=none`, and kernel
   modules. RustFS snapshots created under `ccs/actor-snapshots/...` are
   additive; remove prefixes if desired.

## 6. Remaining risks / follow-ups (input to M3–M4 review)

> **Update 2026-12-19**: items 1–3 below were fixed and live-validated in
> `docs/agent-substrate-m2-hardening-notes.md` (Holder Pod per-sandbox cgroup
> placement, runtime-agent atomic state persistence/startup reconciliation,
> and overlayfs whiteout/opaque capture/restore/fallback). Items 4–6 remain.

1. **Cgroup placement**: gVisor `runsc` is launched by the privileged
   `ccs-runtime-agent` container and therefore currently charged to the agent
   Pod cgroup (DaemonSet limit 4Gi) rather than directly joining the Holder
   Pod cgroup slice; OCI spec passes the 4Gi memory limit and per-sandbox
   cgroup is created by runsc. Follow-up: join Holder Pod cgroup slice
   explicitly for strict per-Holder enforcement / density targets.
2. **Runtime-agent restart**: sandbox state map is in-memory; a
   `ccs-runtime-agent` restart kills its child `runsc` sandboxes (observed
   during rollout) while gateway relies on agent tracking for Destroy; the pod
   watcher only destroys sandboxes when Holder Pods disappear. Follow-up:
   persist state metadata and reconcile on agent startup for production.
3. **Rootfs fallback whiteouts**: `ApplyRootfsDiff` extracts
   `fs/rootfs-upper.tar.zst` with GNU tar into the native Pod rootfs; file
   additions/overwrites and `/var/tmp` markers are verified, but overlay
   whiteout (`.wh.*`) deletion semantics are not yet interpreted for full
   rootfs-fidelity parity. Memory fallback behavior and `/agent-home`/workspace
   reconciliation are fully validated.
4. **Kata QEMU memory** remains M3 (`memoryUnavailable` for kata-qemu falls
   back cleanly in M2); **golden snapshots, warm-idle checkpoint-then-fork,
   pressure eviction, node-local cache** remain M4/Decision #3.
5. **fnOS path deviations documented**: kubelet pods dir `/var/lib/kubelet/pods`
   (mount `/var/lib/kubelet`); `/run` tmpfs workaround via host ext4
   `/var/lib/ccs-runtime/work` mounted at `/run/ccs-work`; original sandbox
   image rootfs unpacked on root ext4 and refreshed by deploy script.
6. **Live test data**: M2 validation created test agents/sessions/workspaces
   (`m2-*`, `agent_*`) and ~12 small ready snapshots (~70–85MB total) under
   `ccs/actor-snapshots/`; all claims/workers cleaned, nothing user-owned was
   deleted or modified. Existing M0/M1 test sessions were preserved.
