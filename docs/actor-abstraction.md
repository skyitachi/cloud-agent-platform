# Actor 抽象（MVP：控制面 + Worker 池）

> 目标：把 Agent Substrate 的 actor 模型迁移到当前网关：**Session 是对话 API 面，
> Actor 是有状态执行身份，Worker 是从 WarmPool 认领的 Sandbox Pod**。
> P0 采用文件系统保真度（`fidelity=rootfs`）：`/workspace` 走共享 workspace CAS，
> `/agent-home` 走每 session 的 checkpoint 快照；内存/进程级恢复留给后续
> gVisor/Kata 运行时。

## 1. 模型与映射

| Agent Substrate | 本实现 | 存储 |
|---|---|---|
| Actor | `actors` 表：`act_...`，与 session 1:1，状态机 + worker 绑定 + idle 时间 | PG / Memory |
| Worker | `workers` 表：一次从 WarmPool 认领的 Sandbox Pod（claim/sandbox/pod/fqdn/lease/claim_expires_at） | PG / Memory |
| ActorTemplate | `agents`（harness/model/prompt/policy）+ `SandboxTemplate`（镜像/资源） | PG + K8s |
| WorkerPool | 现有 `SandboxWarmPool`（`claude-sandbox-pool`） | K8s |
| atespace | `tenant_id` + K8s namespace | — |
| suspend/resume | `actors.status` 状态机 + `/workspace` CAS 同步 + `/agent-home` checkpoint | workspace / snapshot store |
| router / 唤醒 | gateway 提交 Turn 时 `ResumeForTurn`；Turn 结束 `AfterTurn`（idle 保留或挂起） | — |

> 注意：`turns.actor_id` 在既有 schema 中表示**提交 Turn 的用户（principal）**；
> 执行 Actor 在 `actors` 表，事件里以 `actor_id` 字段携带执行 Actor ID。

## 2. 状态机与并发控制

```text
CreateSession / 迁移回填
        │
        ▼
   SUSPENDED ──Turn arrives──► RESUMING ──claim worker──► RUNNING
       ▲                                                    │
       │                                          Turn ends（提交成功且 IdleTTL>0）
       │                                                    ▼
       │                                              RUNNING + idle_since
       │                                                    │
       │                                     复用到期 / 租约过期 / 失败 / IdleTTL
       │                                                    ▼
       └──── SUSPENDED ◄── 释放 claim/worker ◄──────── SUSPENDING
```

状态转换用 PostgreSQL CAS 更新（`CASBeginResume` / `CASBeginSuspend`）保护，2 个
gateway 副本同时处理同一 actor 时只有一个能成功：

- `CASBeginResume(expectWorkerID)`：有 worker 时要求 `status=running AND
  worker_id=? AND idle_since IS NOT NULL`（warm 复用）；无 worker 时要求
  `status IN ('suspended','failed')`（冷恢复）。
- `CASBeginSuspend(expectWorkerID, expectIdleSince)`：idle reaper 用
  `idle_since = ?` 做精确匹配；Turn 结束/失败用 `worker_id = ?` 匹配；过期
  worker 清理允许 `worker_id=''`（resuming 中途崩溃的 actor）。
- `MarkActorIdle` / `MarkActorSuspended` / `MarkActorFailed` 完成其余转换。

进程内另有 per-actor mutex 串行化 Resume/AfterTurn/Reap，减少同副本竞争。

## 3. Warm Worker 复用 + 每 Turn 同步 Workspace

Turn 结束且提交成功：
- `IdleTTL > 0`（默认 `2m`）：`MarkActorIdle` 记录 `idle_since`，worker 租约延长
  到 `now + IdleTTL`，调用 `sb.Disconnect()` 只断开本副本的 SDK transport，
  **保留 SandboxClaim/Pod**。
- `IdleTTL = 0` 或 Turn 未提交（失败/取消）：`suspend` 释放 claim，actor 回到
  `suspended`；下次从上一个已提交版本冷恢复。

下一个 Turn 到达：
1. 同副本或其他副本都能复用：`CreateSandbox(WithClaimName(wk.ClaimName),
   WithAdoptExisting())` 认领已有 claim（SDK 在 409 时 attach 现有 claim）。
   比较 `sb.SandboxName()/PodName()` 与 worker 行记录：
   - 相同 → 真正复用（`reused: true`）；
   - 不同 → 原 claim 已不存在，SDK 用同名新建了 claim，按冷恢复处理
     （更新 worker 行，`reused: false`）；
   - attach 失败 → 删除旧 claim、释放 worker，改走全新 claim。
2. 复用或冷恢复后，`runTurn` 都会执行现有的 `hydrate`：
   - `/workspace`：运行时先 `clearWorkspaceForHydrate` 再按当前 workspace manifest
     重建（`hydrateWorkspaceCAS`），因此即使 actor 空闲期间**其他 session 修改了
     共享 workspace**，复用 worker 也能看到最新版本；
   - `/agent-home`：从 session 最新 checkpoint 快照恢复。
3. 每次 Turn 仍按现有逻辑获取 workspace lease/fencing、`ValidateWorkspaceWrite`、
   `CommitTurn` 原子推进 workspace 版本与 checkpoint。

Claim 生命周期：创建 claim 时 `WithShutdownAfter(ClaimTTL=30m)`；worker 行记录
`claim_expires_at`。复用时要求剩余寿命 > `TurnTimeout + 5m`，否则先释放旧
claim 再重新认领，避免在 Turn 中途被 controller 回收。空闲期间 claim 到期被
回收也安全：下一次 resume 会检测到 claim 不存在并按冷恢复处理。

## 4. Reaper（leader 执行）

`main.go` 用 `runAsLeader(ctx, store, "ccs-actor-reaper", ...)` 启动，每
`-actor-reap-interval`（默认 15s）调用 `actor.Manager.Reap`：

1. **idle actor**：`ListIdleActors(now - IdleTTL)` → CAS → 按 claim name 删除
   claim → worker 行标记 `released` → actor `suspended`。
2. **过期 worker**（`expires_at < now`，如 gateway 崩溃/Turn 超时）：
   - actor 为 running/resuming 且 worker 匹配（或 `worker_id` 为空）→ CAS
     suspend、删除 claim、释放 worker、actor `suspended`；
   - 否则只释放孤儿 worker 行。
3. **卡住的瞬态 actor**：`ListStaleActors(now - (TurnTimeout+5m))` 回收停在
   `resuming`/`suspending` 的 actor（gateway 在 CAS 与 claim/release 之间退出），
   删除其 claim/worker 并回到 `suspended`。

所有清理操作幂等；即使 leadership 切换或旧 leader 晚到也不会破坏状态。

## 5. 数据模型（`gateway/store/migrations/0011_actors.sql`）

- `actors(id, tenant_id, session_id UNIQUE, agent_id, workspace_id, status,
  fidelity, worker_id, fencing_token, idle_since, suspended_at, ...)`
- `workers(id, tenant_id, pool, claim_name, sandbox_name, pod_name, pod_fqdn,
  lease_id, status, actor_id, fencing_token, assigned_at, claim_expires_at,
  expires_at, released_at, ...)`
  - 部分唯一索引保证一个 actor 最多一个 active worker。
- `snapshots` 增加 `actor_id`、`fidelity`（默认 `rootfs`）。
- 迁移为既有 session 回填 `suspended` actor；新 session 在
  `POST /v1/sessions` 与 fork 时立即创建 actor。
- 文件由 `store/migrate.go` 的 `//go:embed migrations/*.sql` 自动执行
  （gateway 启动时 `RunMigrations`），无需手工 psql。

## 6. 代码结构

| 文件 | 职责 |
|---|---|
| `gateway/contracts/contracts.go` | `Actor`、`ActorStatus`、`Fidelity`、actor 事件类型 |
| `gateway/store/store.go` | `Store` 增加 actor/worker 方法与 `Worker` 类型 |
| `gateway/store/memory.go` / `postgres.go` | 两套实现（含 CAS 状态转换） |
| `gateway/actor/manager.go` | Resume/Adopt/AfterTurn/Suspend/Reap、actor 事件 |
| `gateway/sandbox/manager.go` | 通过 `Config.Actors ActorLifecycle` 接入；Turn 执行/workspace/hydrate 逻辑不变 |
| `gateway/api/api.go` | 创建 Session 时创建 Actor；`GET /v1/sessions/{id}` 返回 `actor` |
| `gateway/api/fork_usage_audit.go` | fork session 同时创建 actor |
| `gateway/main.go` | 构造 actor manager、leader reaper、新增 flags |

### 事件

控制面写入 session 事件流（经 `StoreBroker` 推给 SSE）：

- `actor.created`、`actor.resuming`、`actor.resumed`（`reused` / `worker_id` / `pod` / `claim`）
- `actor.suspending`、`actor.suspended`（`reason`）
- `actor.failed`（`message`）

`GET /v1/sessions/{id}` 响应新增 `actor` 字段；`POST /v1/sessions` 响应新增
`actor_id`。

### 配置

| 参数 | 默认 | 说明 |
|---|---|---|
| `-actor-idle-ttl` | `2m` | Turn 结束后保留 warm worker 的时长；`0` = 立即挂起 |
| `-actor-reap-interval` | `15s` | leader reaper 周期 |
| `-job-timeout` | `10m` | 单 Turn 上限，也是 worker 租约基准 |

## 7. P0 限制与后续

- `fidelity=rootfs`：恢复是“重启 agent 进程 + 同步 workspace + 还原 /agent-home”，
  不是内存/进程级续跑；`MEMORY` 级需要 gVisor `runsc` 或 Kata/Cloud Hypervisor
  checkpoint/restore（已有 `k8s/microvm` 配置可接）。
- 1 Session = 1 Actor；分支/多 actor 需要放宽 `actors.session_id UNIQUE` 并定义
  Turn 选择 actor 的规则。
- Golden snapshot（模板级首次启动快照）尚未实现；首次 Turn 从 workspace 当前
  manifest（空工作区）开始。
- Warm worker 复用在 2 副本下依赖 claim adoption（每次 resume 会重新 attach）；
  若交接期间 claim 被回收则自动回退冷恢复。
- 遗留 `session_leases` 表与 `/v1/jobs` 旧接口保留，但不再被 actor manager
  使用。
