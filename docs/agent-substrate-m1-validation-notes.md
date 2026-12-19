# M1 Implementation & Live Validation Notes

> Scope: Milestone M1 only (multi-runtime abstraction, dual native WarmPools,
> `0012_substrate_runtime.sql`, PoolRegistry, ResolveResult hydration fast path,
> fnOS packaging/scripts). No M2–M4 code (no `ccs-runtime-agent`, Holder pool,
> memory checkpoint/restore, golden snapshots, warm-fork checkpointing, or
> node-local snapshot cache).
> Date: 2026-12-19. Target: fnOS k3s `v1.37.3+k3s1` / containerd `2.3.7-k3s1`.

## 1. Unit tests

```bash
cd gateway
GOTOOLCHAIN=go1.26.0 go test -count=1 ./...
GOTOOLCHAIN=go1.26.0 go vet ./...
```

All packages pass (`ok gateway/api`, `gateway/runtime`, `gateway/store`,
`gateway/directory`, etc.) and `go vet` is clean. Added tests cover:
- `gateway/runtime/registry_test.go`: runtime/fidelity precedence, exact vs
  wildcard harness pool resolution, `runc` allowlist, holder/memory availability,
  pool validation, legacy single-pool fallback, inline JSON / YAML parsing.
- `gateway/api/runtime_test.go`: agent create/update runtime/fidelity/sandbox_config
  validation (400s), `runc`/`memory` rejection, session resolution precedence,
  actor runtime fields in GET, fork inheritance.
- `gateway/store/memory_runtime_test.go`: actor/worker runtime fields, legacy
  actor runtime backfill, `MarkActorSuspendedWithSnapshot`,
  `UpdateWorkerHydratedWorkspace`, actor/golden snapshots, `ListPrunableActorSnapshots`
  reference protection, `ListStaleActorsByStatus`.

## 2. M1 live deployment on fnOS

Live backups before changes (on fnOS, passwordless sudo host):
- DB dump: `~/m1-backup/cloud_agent-20261219033722.sql`
- Manifests: `~/m1-backup/{gateway-deploy,gateway-svc,gateway-rbac,legacy-template,legacy-warmpool,all-warmpools,networkpolicies,runtimeclasses,default-core}.yaml`
- Previous gateway image: `ccs-gateway:fnos-actor1`; new image: `ccs-gateway:fnos-m1`
  (imported via `sudo k3s ctr images import`).

Applied/changed live:
- ConfigMap `ccs-worker-pools` (`k8s/worker-pools-configmap.yaml`) with pools
  `claude-sandbox-pool-gvisor` (gvisor, native, `*`) and `claude-sandbox-pool-kata`
  (kata-qemu, native, `*`); `supports_memory_snapshot: false` (M1).
- Updated `ccs-postgres-init` ConfigMap with `0012_substrate_runtime.sql`.
- Dual `SandboxTemplate` + `SandboxWarmPool` (`gvisor` replicas 2, `kata-qemu`
  replicas 1) with `runtimeClassName` and `100.64.0.0/10` egress exception;
  legacy `claude-sandbox-template` / `claude-sandbox-pool` left untouched and
  healthy.
- Node `fnos` labels `sandbox.gvisor=true`, `sandbox.microvm=true` (no taint);
  RuntimeClasses `gvisor` (handler `runsc`) and `kata-qemu` (handler `kata-qemu`).
- Gateway Deployment `ccs-gateway:fnos-m1`, 2 replicas; added flags
  `-default-runtime-class=gvisor -default-fidelity=rootfs -allow-runc=false
  -worker-pools=/etc/ccs/worker-pools.yaml`, ConfigMap mount `/etc/ccs`.

### fnOS environment findings fixed during M1 bring-up

1. **`trimacl` snapshot rootfs permissions (high impact)**: containerd's
   overlayfs snapshot directories under `/vol2/rancher/k3s/agent/containerd`
   were mode `0700`, so container rootfs `/` was `0700`. runc tolerates this,
   but non-root (UID 1000) containers fail under gVisor (root directory search
   permission -> loader `Permission denied`) and Kata (guest entrypoint lookup
   -> `the file /usr/local/bin/entrypoint.sh was not found`).
   Fix: `chmod 755` the snapshotter `snapshots` root and all existing
   `snapshots/*/fs` roots; new snapshots then inherit/use 0755. Added to
   `deploy/fnos/deploy-platform.sh` and asserted by `validate-runtimes.sh`.
2. **gVisor `overlay2` breaks `mkdir` (high impact, M2 design input)**:
   `runsc release-20261214.0` with any `overlay2` medium (`all`/`root` ×
   `self`/`memory`/`dir`) returns `EOPNOTSUPP` for `mkdir`
   (`Claude Code process exited ... ENOTSUP ... mkdir '/tmp/claude-1000'`).
   Containerd's overlayfs rootfs is already writable, so native gVisor Pods now
   use `/etc/containerd/runsc.toml` `overlay2 = "none"` (`directfs = "true"`).
   Updated `deploy/fnos/install-gvisor.sh` and added a `/tmp` mkdir check to
   `validate-runtimes.sh`. **M2 must re-validate `overlay2=all:self` behavior
   before relying on it for gVisor memory checkpoint/restore** (M0 only tested
   file write, not `mkdir`).

## 3. Runtime validation (`deploy/fnos/validate-runtimes.sh`)

Final run: `OK: runtime validation passed.` (exit 0), output saved at
`~/m1-deploy/validate-runtimes-final.out` on fnOS. Checks:
- host modules persisted in `/etc/modules-load.d/kata.conf` and loaded:
  `kvm`, `kvm_amd`, `vhost_vsock`, `vhost_net`, `tun`, `xfrm_user`;
- containerd runtime handlers `runsc` + `kata-qemu` via
  `K3S_DATA_DIR=/vol2/rancher/k3s crictl info`;
- containerd snapshots dir and all `snapshot fs` roots are 0755;
- gVisor Pod: uname `4.19.0-gvisor` vs host `6.18.18.c1186-trim`, dmesg
  `Starting gVisor...`, DNS works, `/tmp` mkdir works;
- Kata Pod: uname `6.12.13` vs host, `/dev/kvm` absent, DNS works, `/tmp` mkdir works;
- generated NetworkPolicies (pod selector label copied to smoke Pods):
  blocks `100.64.0.0/10`, `ccs-postgres:5432`, `rustfs:9000`,
  `ccs-runtime-agent:9443`, node private IP `192.168.0.112:6443`; allows
  `ccs-gateway:8080`, `ccs-gateway:18080`, and `api.deepseek.com:443`
  (smoke Pod sleeps 3s before probing because kube-router programs new Pod
  NetworkPolicy rules asynchronously).

## 4. Live API validation (real LLM via existing DeepSeek token)

- Migration auto-applied on gateway startup: log
  `database migrations: applied 1 migration(s)`; `schema_migrations` includes
  `0012_substrate_runtime.sql`; `actors`/`workers`/`snapshots` existing rows
  preserved (6 snapshot rows before new turns).
- Legacy compatibility: startup log `legacy actor runtime backfill: migrated 3
  actor(s) runc -> gvisor`; pre-existing session `sess_6b4f86655abf6200` GET 200
  with actor `runtime_class=gvisor`, `fidelity=rootfs`; all 3 legacy sessions
  listed. Rationale: legacy 0011 actors get schema default `runc`; if `runc` is
  not permitted/configured, startup migrates them to platform default so their
  runtime-agnostic workspace/agent-home snapshots remain usable.
- gVisor default session (`agent_dev`, workspace upload `m1-gvisor.txt`):
  response `runtime_class=gvisor`, `fidelity=rootfs`; Turn 1 via replica A
  completed `收到`; worker row pool `claude-sandbox-pool-gvisor`,
  `runtime_class=gvisor`, `runtime_mode=native`; pod `runtimeClassName=gvisor`,
  exec `uname -r=4.19.0-gvisor`, uid 1000, workspace file hydrated; Turn 2 via
  replica B completed `再次收到`, `actor.resumed` with `reused=true`,
  `restored_fidelity=warm`, same `worker_id` and pod; files written while warm
  survived fast-path hydrate and were committed to Workspace CAS; fork inherited
  `gvisor/rootfs`.
- Kata opt-in agent (`runtime_class=kata-qemu`, `default_fidelity=rootfs`,
  `sandbox_config` validated) + session: Turn completed `收到`; worker pool
  `claude-sandbox-pool-kata`, pod `runtimeClassName=kata-qemu`, exec
  `uname -r=6.12.13`, `/dev/kvm` absent, workspace file hydrated.
- Session override `runtime_class=kata-qemu`, `fidelity=volumes` accepted (201).
- Rejections verified 400: `fidelity=memory` session/agent, `runtime_class=runc`
  session/agent.
- Cluster health after rollout: 1/1 node Ready (no taints), 2 gateway replicas
  Ready, postgres/rustfs/legacy pool + dual pools Running, PVCs unchanged
  (`ccs-rustfs-data` 20Gi), `validate-runtimes.sh` passes.

## 5. Rollback

1. Restore gateway Deployment from backup:
   `kubectl -n default apply -f ~/m1-backup/gateway-deploy.yaml`
   (previous image `ccs-gateway:fnos-actor1`, old args, no worker-pools mount).
2. Optionally remove M1-only workload objects:
   `kubectl -n default delete -f ~/m1-deploy/manifests/claude-sandbox-warmpool-gvisor.yaml
   -f ~/m1-deploy/manifests/claude-sandbox-warmpool-kata.yaml
   -f ~/m1-deploy/manifests/claude-sandbox-template-gvisor.yaml
   -f ~/m1-deploy/manifests/claude-sandbox-template-kata.yaml`
   and `kubectl -n default delete configmap ccs-worker-pools`.
   The legacy `claude-sandbox-pool` was never modified and keeps running.
3. 0012 is additive and old `ccs-gateway:fnos-actor1` queries remain compatible;
   old gateway will ignore `actors.runtime_class` (backfilled rows stay `gvisor`
   in DB but old code uses the legacy pool). For a full DB restore, use
   `~/m1-backup/cloud_agent-20261219033722.sql` (stop gateway writes first).
4. Keep fnOS host fixes: containerd snapshot `fs` dirs 0755 and
   `/etc/containerd/runsc.toml` `overlay2="none"` — reverting these reintroduces
   non-root gVisor/Kata failures.
