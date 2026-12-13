# Cloud Agent 平台实施方案

> 基于 `claude-code-sandbox` 现有原型演进  
> 架构决策：**Pod 内 Runtime + 外置状态（选项 b）**  
> 日期：2026-12-13  
> 状态：Draft / 待实施

---

## 0. 一页摘要

目标是把当前的"一次性 Claude Code Job Runner"演进为多租户 Cloud Agent 平台，满足三条产品需求：

1. 用户可通过飞书 Bot 指派任务，也可登录 Web 与同一个 Agent 对话（首批渠道 Web + 飞书，Slack/Telegram 后置）；
2. 用户创建的 Skill 和对话必须持久化；
3. Agent 的 SDK / Harness 可替换，用户无感知。

已确定的架构选择：

| 决策 | 选择 | 理由 | 代价 |
|---|---|---|---|
| Agent Runtime 位置 | **Sandbox Pod 内** | 保留 Claude Code 原生 Bash/Read/Edit 工具链；实现简单 | 每个活跃 Turn 占一个 Pod；换 Harness 需新镜像 + 新暖池 |
| 权威状态 | **PostgreSQL + Redis + S3** | Pod 可丢弃；Gateway 可多副本 | 需要外部依赖与运维 |
| Workspace | **Pod 本地 emptyDir + S3 快照** | 隔离强；暖池友好；无共享卷 | claim 时需要 hydrate，大仓库首次较慢 |
| 多用户共享会话 | **控制面共享 + 单写者 Pod 租约** | 不需要共享文件系统 | 需要租约、权限、事件流、fencing token |
| Harness 替换 | **HarnessAdapter + 新镜像/新暖池** | 用户无感；边界清晰 | 不支持在线热切换（下一 Turn 生效） |
| 隔离边界 | **microVM（Kata Containers + Firecracker）** | 比 gVisor 更强隔离；syscall 与 CSI/virtio-fs 兼容性更好；Firecracker 启动快、攻击面小 | 需要 KVM / 裸金属或嵌套虚拟化；无 GPU/复杂设备直通；每 Pod 有 guest 内存开销 |
| 首批渠道 | **Web + 飞书** | 聚焦核心场景，降低适配面 | Slack / Telegram 后置 |
| LLM 凭证 | **不新增独立 LLM Gateway；由现有 API Gateway/控制面内置 LLM 代理** | 少一个服务；仍保持零密钥沙箱 | 代理与 Gateway 耦合；需 per-Turn Token 与计量 |

核心原则：

> **Session 是永久逻辑实体，SandboxClaim 是分钟级算力租约。**  
> 常驻的是会话状态和事件流，不是某个 Pod。

本轮确定（2026-12-13）：

- 隔离：microVM（Kata Containers + Firecracker）代替 gVisor；
- 渠道：首批只做 Web + 飞书；
- LLM 凭证：不新增独立 LLM Gateway，代理并入现有 Gateway/控制面。

---

## 1. 总体架构

```text
+-----------------------------------------------------------------------+
| Channel & Access                                                      |
|  Feishu Adapter | Web BFF (SSE/WS)        | future: Slack/TG       |
+----------------------------------+------------------------------------+
                                   | HTTPS / Webhook / SSE
                                   v
+-----------------------------------------------------------------------+
| API Gateway（无状态边缘）                                              |
|  AuthN/AuthZ | Tenant Context | Rate Limit | SSE Fanout | LLM Proxy   |
+----------------------------------+------------------------------------+
                                   |
                                   v
+-----------------------------------------------------------------------+
| Control Plane（无状态服务）                                            |
|  Session & Conversation Service | Skill & Policy Service | Identity   |
|  Turn Queue / Dispatcher        | Approval / Audit       | Billing    |
+--------+--------------------------+------------------+----------------+
         |                          |                  |
         v                          v                  v
+------------------+      +---------------------+   +---------------------+
| Sandbox Manager  |      | Redis               |   | PostgreSQL + S3     |
| claim/release    |      | Streams/Lease/Lock  |   | Messages/Skills/    |
| hydrate/dehydrate|      | Last-Event-ID       |   | Checkpoints/Usage   |
+--------+---------+      +---------------------+   +---------------------+
         | SandboxClaim
         v
+-----------------------------------------------------------------------+
| Agent Sandbox（sigs.k8s.io/agent-sandbox）                             |
|  SandboxWarmPool -> Sandbox Pod                                       |
|  runtimeClass: kata-fc（Kata + Firecracker）                          |
|    +---------------------------------------------------------------+  |
|    | server.mjs（Session Runtime）                                 |  |
|    |   -> harness/claude.mjs（HarnessAdapter）                     |  |
|    |       -> @anthropic-ai/claude-agent-sdk                       |  |
|    |   -> 工具执行（Bash/Read/Edit/Grep）                           |  |
|    | /workspace: emptyDir（本地）  /skills: 只读投影                |  |
|    +---------------------------------------------------------------+  |
+-----------------------------------------------------------------------+
```

组件职责：

| 组件 | 负责 | 不负责 |
|---|---|---|
| Channel Adapter | 渠道协议、验签、3 秒 ACK、身份映射、消息渲染 | Agent 逻辑、会话状态 |
| API Gateway | TLS、鉴权、租户上下文、限流、SSE/WS、Trace、内置 LLM 代理 | 内存 Job/Session、K8s 调用 |
| Session Service | Session/Turn/Message 状态机、队列、成员权限、事件回放 | LLM 调用、工具执行 |
| Sandbox Manager | Claim/Release、租约、Hydrate/Dehydrate、Pod 故障恢复 | 业务状态 |
| Sandbox Pod | Runtime、HarnessAdapter、工具执行 | 权威状态持久化 |
| PostgreSQL | 会话、消息、Skill、Checkpoint、审批、账单 | 大文件 |
| Redis | 实时事件流、租约、锁、幂等、限流 | 权威历史 |
| S3/OSS | Workspace 快照、Skill 资产、产物、长日志 | 频繁小字段更新 |

---

## 2. 核心模型

### 2.1 实体

- **Tenant**：租户，所有数据强制带 `tenant_id`。
- **User / Principal**：平台用户；通过 `identity_links` 绑定飞书/Web 身份（Slack/TG 后置）。
- **Agent**：Agent 配置（Harness 类型、模型、系统提示、工具策略、Skill 绑定）。
- **Session**：一次长期对话/任务上下文；可跨天/月；可被多个用户共享。
- **Turn**：Session 内的一次用户输入 + Agent 执行；同一 Session 同时最多一个 active Turn。
- **Message**：Canonical 消息，role + parts（text/reasoning/tool_call/tool_result/file）。
- **Event**：Canonical 事件，带 `seq`，用于 SSE 与审计。
- **Skill / SkillVersion**：平台标准 Skill 包，版本化。
- **HarnessCheckpoint**：Harness 私有 resume 状态（不透明 blob）。
- **SessionLease**：Session -> 活跃 Pod 的租约，带 `fencing_token`。
- **Snapshot**：Workspace 在 S3 的增量快照，带版本号。

### 2.2 状态机

Session：

```text
created -> active -> idle -> hibernated -> active -> ... -> archived/deleted
```

Turn：

```text
queued -> running -> done | failed | canceled
```

Sandbox Lease：

```text
COLD -> CLAIMING -> ACTIVE -> IDLE_WARM -> DEHYDRATING -> COLD
```

故障分支：

```text
ACTIVE/IDLE_WARM --Pod OOM/Evicted--> LEASE_DEAD
  -> 删除旧 Claim -> 重新 Claim -> Hydrate -> 重试/失败当前 Turn
```

### 2.3 Canonical 契约

平台只认自己的规范模型，不把 Anthropic/OpenAI 的私有结构暴露到 API 和数据库：

- Canonical Message：`parts[]`，统一 text / reasoning / tool_call / tool_result / file。
- Canonical Event：`turn.*`、`assistant.text.delta`、`tool.started/output/completed`、`approval.*`、`skill.updated`。
- Tool SPI：`sandbox.exec`、`sandbox.fs_*`、`skill.upsert`、外部 MCP 工具，统一注册与权限校验。
- HarnessAdapter：

```ts
interface HarnessAdapter {
  name: string; // "claude-agent-sdk" | "openai-agents-sdk" | ...
  runTurn(req: TurnRequest, emit: (ev: CanonicalEvent) => void): Promise<TurnResult>;
}
```

`TurnRequest` 包含：Canonical 历史、Active Skills、Tool 定义、权限策略、Workspace 路径、取消信号、可选 NativeCheckpoint。

---

## 3. 存储设计

### 3.1 分层

| 数据 | 存储 | 说明 |
|---|---|---|
| Tenant/User/Agent/Session/Turn/Message | PostgreSQL | 权威真相；全表带 `tenant_id`，建议 RLS |
| Skill 元数据 / 版本 | PostgreSQL | `skills`、`skill_versions` |
| Harness Checkpoint | PostgreSQL（小）/ S3（大） | `harness_type`、`schema_version`、`head_message_id` |
| 实时事件 / 租约 / 锁 / 幂等 | Redis | Streams + KV + 分布式锁 |
| Workspace（可写） | Pod 内 `emptyDir` + S3 快照 | 每 Session 私有，不共享 |
| Skill 资产 / 产物 / 长日志 | S3/OSS | 预签名 URL 分发 |
| 审计 / 账单 | PostgreSQL | 不可变表，按 `tenant_id` 分区 |

### 3.2 为什么默认不用共享文件系统

- 同一租户内所有 Pod 通常以同一 uid 运行，共享可写卷无法做租户/session 隔离；
- 暖池要求成员同构，Claim 时注入 per-session PVC/Env 会强制冷启动；
- 共享卷的并发写、脑裂、Mount Pod 故障会放大平台复杂度。

### 3.3 JuiceFS 的定位

JuiceFS 不作为默认 `/workspace` 存储。仅建议：

- **只读大数据集 / 超大 Monorepo**：作为只读卷挂载，热构建与写入仍在本地盘；
- **少数重型租户的可选 tier**：每租户独立 JuiceFS 卷 + 独立 pool，配额 + 快照；上线前必须验证 microVM（Kata + Firecracker）virtio-fs/FUSE 兼容性与真实仓库性能。

### 3.4 Workspace 快照与恢复

- Claim 后：从 S3 拉取 `sessions/{id}/workspace/latest` 到 `emptyDir`；
- Turn 结束 / 定时：增量快照上传 S3，带 `fencing_token` CAS 更新 `snapshot_ver`；
- Pod 崩溃 / 休眠后：新 Pod 凭更高 `fencing_token` 接管，恢复最新快照并加载 PG 历史续跑；
- 大仓库优化：内容寻址分块、node-local cache、基础仓库预烘焙镜像。

---

## 4. 多用户共享会话

共享会话是**控制面问题**，不是存储问题。

| 共享什么 | 机制 |
|---|---|
| 共享历史 | PG 中的 Canonical 消息 + S3 产物索引；支持只读分享与 Fork |
| 并发参与 | 多用户订阅同一 `session_id` 事件流并提交 Turn，控制面串行调度 |
| 共享 Workspace | 同一 Session 只有一个活跃 Pod 持有写租约；所有 Turn 顺序执行 |
| 共享 Agent | 多用户复用同一常驻 Pod 内的 Runtime，按空闲 TTL 回收 |

### 4.1 权限模型

```text
session_members(tenant_id, session_id, principal_id, role)
role: owner | editor | viewer
```

- `owner`：管理成员、销毁 Session、Fork；
- `editor`：发言、Interrupt、审批；
- `viewer`：只读历史与产物；
- 全链路强制 `tenant_id` 校验，禁止跨租户共享。

### 4.2 Turn 串行化

- 同一 Session 同时只允许一个 `active_turn`：PG 行锁/版本号或 Redis 锁；
- 并发消息写入 `session_turns`，带 `actor_id`、`client_msg_id` 幂等键；
- 默认策略 `queue`（FIFO）；可选：
  - `steer`：注入当前 Turn 的下一个 LLM step/tool 边界；
  - `interrupt`：校验权限后取消当前 Turn，落盘截断结果，再跑新 Turn。
- **Interrupt Turn ≠ 删除 Session**；不要杀掉整个 Pod。

### 4.3 实时同步

- 每个 Session 一条 Redis Stream：`sess:{id}:events`，事件带严格递增 `seq`；
- 下行 SSE，上行 REST；复用现有心跳与 `X-Accel-Buffering: no`；
- 断线重连带 `Last-Event-ID`：
  1. `XRANGE` 追平热窗口；
  2. 超出窗口回退 PG 分页；
  3. 以最后一条 seq 为起点 `XREAD` 订阅实时流；
  4. 客户端按 `seq` 去重。
- 常见坑：`XRANGE` 与 `XREAD` 切换缝隙丢/重事件；用单调游标连续读。

### 4.4 单写者与 fencing token

```text
session_leases(session_id, pod_fqdn, fencing_token, expires_at)
```

- 只有持有租约的 Pod 能写 workspace；
- 每次接管租约 `fencing_token` 单调递增；
- S3 快照写入必须校验 token，防止网络分区的旧 Pod 脑裂覆盖；
- Gateway 多副本时，租约回收器 + `ShutdownAfter` 兜底，避免 Pod 泄漏。

### 4.5 文件视图

- 运行态：Gateway 按 `session_id -> pod_fqdn` 代理只读 List/Download/Diff API；
- 产物：异步上传 S3，返回预签名 URL；
- 文件代理必须做：Session 成员校验 + `realpath` 限制 + 禁止 symlink 逃逸。

---

## 5. Harness 可替换

- 镜像内提供 `HarnessAdapter` 接口；Claude Adapter 包装 `@anthropic-ai/claude-agent-sdk`；
- 未来 OpenAI Agents SDK / LangGraph Adapter 实现同一接口；
- **一个 Harness 一个镜像/暖池**，Session 记录 `harness_type`，下一 Turn 从对应池 claim；
- 同一 Harness 优先原生 resume（Claude `resume: session_id`）；切换 Harness 时用 Canonical 历史 + Skills + Workspace 重建上下文；
- 用户只看到无缝延续的对话，感知不到底层 SDK 已切换。

---

## 6. 多渠道接入（首批：Web + 飞书）

- **渠道范围**：首批只实现 Web BFF 与飞书 Adapter；Slack / Telegram 保留扩展点，暂不投入。
- **飞书 Adapter**：事件订阅（`im.message.receive_v1`）、Challenge/验签、3 秒内 ACK、先落库再异步回复；群聊/话题映射到 `session_id`；审批用交互卡片。
- **Web BFF**：登录鉴权、会话列表、SSE 流式输出、审批弹窗、文件/产物下载。
- **身份绑定**：`identity_links(tenant_id, principal_id, provider, external_uid)`；飞书用 `open_id`/`union_id`，Web 用平台账号或 OAuth；`channel_bindings` 把飞书群聊/Thread 映射到 `session_id`。
- **输出渲染**：Web 走 SSE；飞书 Bot 订阅同一 Redis Stream，做节流更新（800ms–1.5s）、长文本分片、卡片渲染与审批按钮。
- **发言归属**：多用户共享时，prompt 内标注 `[Alice]: ...`，避免模型混淆意图。

---

## 7. 安全设计

### 7.1 零密钥 Sandbox（不新增独立 LLM Gateway）

- 移除 `/config/settings.json` 真实 Key 挂载；
- **不部署独立 LLM Gateway**；在现有 API Gateway/控制面内置 LLM 代理端点（如 `/internal/llm/*`），真实 Key 只存在控制面；
- Sandbox 只拿每 Turn 短效 Token（绑定 `turn_id`、15min、带预算上限），指向该代理；
- 代理负责模型路由、计量、限流、预算熔断与审计；第三方工具凭证由 Credential Broker 托管，经 MCP Proxy 注入。

### 7.2 隔离

- 不可信负载强制 **microVM：Kata Containers + Firecracker**，`runtimeClassName: kata-fc`（实际名称以集群安装为准），不再使用 gVisor；
- Firecracker 需要 `/dev/kvm`；依赖裸金属或支持嵌套虚拟化的节点，kind 默认不支持，需要独立节点池；无 GPU/复杂设备直通；guest 内存与启动开销由暖池抵消；
- `automountServiceAccountToken: false`、`runAsNonRoot: true`、`allowPrivilegeEscalation: false`、`capabilities.drop: ["ALL"]`；
- NetworkPolicy：ingress 仅 Gateway；egress 仅 DNS + 内置 LLM Proxy（显式放行 Gateway 命名空间/Pod 与端口），其余私网段显式屏蔽 `10/8`、`172.16/12`、`192.168/16`、`169.254/16`、**`100.64/10`**；
- 沙箱 `:8888` 加 token/mTLS，不再暴露无鉴权 `/execute`。

### 7.3 文件与命令

- `safePath` 必须 `realpath + O_NOFOLLOW`，禁止 symlink 逃逸；
- Prompt 以 JSON body 传给 Runtime，不再经 shell/argv（避免 128KB `MAX_ARG_STRLEN`、注入、`/proc/cmdline` 泄漏）；
- 命令日志脱敏，不打印 Prompt 前缀。

---

## 8. Agent Sandbox 集成约束（已核对 v1.0.13 源码）

| 约束 | 影响 | 应对 |
|---|---|---|
| Claim 带 `Env` / `VolumeClaimTemplates` 强制冷启动 | 破坏暖池秒级领取 | 暖池成员保持纯净；workspace 用 emptyDir + S3 |
| PVC 归 Sandbox 所有，Sandbox 删除时 GC | 不能靠 per-session PVC 持久化 | 用 S3 快照；重型 tier 直接管理 Sandbox |
| Claim `ShutdownPolicy: Retain` 会删除 Sandbox、保留 Claim | PVC 仍会丢 | 不要用它保 workspace |
| `OperatingMode: Suspended` 保留 Sandbox 与 PVC | 可做重型 session 专用模式 | 绕过 Claim，直接管理 Sandbox；接受冷启动 |
| Go SDK 无 lease 续期 API | 长 session 的 claim 会到期 | 用足够长 `ShutdownAfter` + idle reaper，或 client-go patch CR |
| 默认 Runtime 是 `RuntimeLegacyPython` | 当前 `server.mjs` 契约 | 可继续用；或切 `RuntimeSandboxd`（`:8080` REST / `:9090` gRPC） |
| 暖池 `replicas` 是突发容量，不是并发上限 | 并发 > 池子会等新 Pod | `max-concurrent <= pool size` 或动态扩缩 |
| `runtimeClassName: kata-fc` | 需要节点安装 Kata + Firecracker 和 `/dev/kvm` | 独立 microVM 节点池 + nodeSelector/tolerations；kind 不支持，需真实集群验证 |

---

## 9. 分阶段实施

### P0（1–2 周）：会话化 + 状态外置 + 凭证出沙箱

交付：

- `gateway/contracts/`：Session/Turn/Message/Event/TurnRequest/HarnessAdapter；
- `gateway/store/`：PG schema + `SessionStore` 接口 + 内存测试实现；
- Session API：`POST /v1/sessions`、`POST /v1/sessions/{id}/turns`、`GET /v1/sessions/{id}/events`、`POST /v1/sessions/{id}/interrupt`；
- Runtime `POST /v1/turns`：JSON 入参，Canonical NDJSON 出参；
- `agent.mjs` 拆为 `harness/claude.mjs`；
- Sandbox Manager：Claim/Release、Session→Pod 映射；
- 删除 `client.DeleteAll`；移除 `/config` 真实 Key，在现有 Gateway 内置 LLM 代理 + per-Turn Token；
- 加 microVM runtimeClass（Kata + Firecracker，`kata-fc`）、Pod 安全基线、CPU/ephemeral-storage limits。

验收：

- Gateway 两副本滚动重启不丢 Turn、不断 SSE；
- 沙箱内 `cat /config` / `env` 拿不到真实 LLM Key；
- 单 Session 可连续多 Turn，Pod 复用。

### P1（2–3 周）：Workspace / Skill 持久化 + 共享只读

交付：

- S3 Workspace 快照 hydrate/dehydrate；
- `skills` / `skill_versions` 表 + `skill.upsert` 平台工具 + `/skills` 只读投影；
- 多人只读共享 + SSE 断线重放（Last-Event-ID）；
- `session_members` + RBAC；
- 会话 Fork（复制历史 + S3 快照派生新 Session）。

验收：

- 手动删除运行中的 Sandbox Pod，下一条消息自动重建并恢复文件/对话/Skill；
- 两个用户可同时查看同一 Session，后加入者能看到完整历史；
- Skill 在 Pod 重建、跨渠道、跨 Turn 后仍生效。

### P2（2–3 周）：并发参与 + 单写者租约 + Harness 抽象

交付：

- Turn 队列 + Session 锁 + `queue/steer/interrupt` 策略；
- `session_leases` + `fencing_token` + 租约回收器；
- 多用户并发发言、发言归属、审计；
- `HarnessAdapter` 接口固化；第二个 Adapter（OpenAI/LangGraph）或镜像切换演练；
- Pod 故障恢复：作废旧 Claim、重新 claim、hydrate、重试/失败。

验收：

- 两个用户同时发消息，Turn 串行执行且事件不丢不重；
- 旧 Pod 网络分区恢复后不能覆盖新快照（fencing token 生效）；
- 修改 Agent 的 `harness_type` 后，下一 Turn 用新 Harness 继续同一 Session。

### P3（2–4 周）：多渠道 + 审批 + 计费 + 弹性

交付：

- Web BFF + 飞书 Adapter + 统一身份绑定（Slack/TG 后置）；
- Tool 审批：`approval.requested/resolved`，任意渠道批准/拒绝；
- 三维计量（Token / Sandbox vCPU-sec / 存储）+ 预算熔断 + 账单；
- WarmPool 动态扩缩 + Spot 节点池；
- Prometheus / OpenTelemetry / 结构化日志。

验收：

- 飞书指派任务，Web 实时看工具输出并点击审批；
- 高并发压测下暖池自动扩容，无租户越权；
- 单 Turn 超预算被熔断并返回明确错误。

---

## 10. 数据模型（核心表）

```text
tenants(id, name, created_at)
users(id, tenant_id, email, display_name)
agents(id, tenant_id, name, harness_type, model, system_prompt, policy_json)
sessions(id, tenant_id, agent_id, owner_id, status, workspace_ref, created_at, updated_at)
session_members(tenant_id, session_id, principal_id, role)
turns(id, tenant_id, session_id, actor_id, status, client_msg_id, created_at, finished_at)
messages(id, tenant_id, session_id, turn_id, role, parts_json, created_at)
events(id, tenant_id, session_id, turn_id, seq, kind, data_json, created_at)
skills(id, tenant_id, agent_id, name, description, scope, current_version)
skill_versions(id, skill_id, version, instructions_md, files_json, created_at)
harness_checkpoints(id, tenant_id, session_id, harness_type, schema_version, head_message_id, blob_ref)
session_leases(session_id, pod_fqdn, fencing_token, expires_at)
snapshots(id, tenant_id, session_id, version, s3_uri, fencing_token, created_at)
approvals(id, tenant_id, session_id, turn_id, tool_call_id, status, requested_by, resolved_by, resolved_at)
usage_ledger(id, tenant_id, session_id, turn_id, kind, amount, unit, created_at)
audit_log(id, tenant_id, actor_id, action, target, detail_json, created_at)
identity_links(tenant_id, principal_id, provider, external_uid)
channel_bindings(tenant_id, provider, channel_id, thread_id, session_id)
```

---

## 11. API 设计（面向业务/前端）

```text
POST   /v1/sessions                        创建 Session
GET    /v1/sessions/{id}                   元数据 + 最近消息
POST   /v1/sessions/{id}/turns             提交用户消息，返回 turn_id（202）
GET    /v1/sessions/{id}/events            SSE，支持 Last-Event-ID
POST   /v1/sessions/{id}/interrupt         取消当前 Turn
GET    /v1/sessions/{id}/members           成员列表
POST   /v1/sessions/{id}/members           添加/变更成员
GET    /v1/sessions/{id}/files/{path}      代理活跃 Pod 的只读文件
GET    /v1/sessions/{id}/artifacts         产物列表（S3 预签名）
POST   /v1/sessions/{id}/fork              派生新 Session
DELETE /v1/sessions/{id}                   归档/删除
```

Runtime（Pod 内，仅 Gateway 可达）：

```text
POST /v1/turns          JSON 入参，Canonical NDJSON 出参
POST /v1/turns/{id}/interrupt
GET  /healthz
GET  /build
```

---

## 12. 关键流程

### 12.1 首次 Turn

1. Channel Adapter 验签、映射身份、(user, session) 落库、3 秒 ACK；
2. Session Service 写 Canonical Message，获取 Session 锁，入队 Turn；
3. Dispatcher 发现 Session 无活跃 Pod → Sandbox Manager claim 暖池 Pod；
4. 从 S3 hydrate workspace，投影 `/skills`；
5. `POST /v1/turns` 到 Pod，流式接收 Canonical 事件；
6. 事件写 PG、发 Redis Stream、SSE 推客户端；
7. Turn 结束：快照上传 S3，释放 Session 锁，Pod 进入 `IDLE_WARM`。

### 12.2 后续 Turn

- 租约有效：直接复用 Pod；
- 租约过期/Pod 已回收：重新 claim + hydrate + 加载历史；
- 历史较长：用 Canonical 摘要 + 最近消息 + NativeCheckpoint。

### 12.3 Pod 故障

1. 检测到连接重置 / 5xx / Pod Evicted；
2. 作废旧 Claim，标记 `LEASE_DEAD`；
3. 重新 claim，hydrate 最近快照；
4. 幂等读工具可重试；非幂等写工具返回明确状态，由模型/用户决策。

### 12.4 并发用户

1. 用户 A Turn 运行中，用户 B 发消息；
2. B 的消息入队，广播 `turn.queued` 与 presence；
3. A 结束后，B 的 Turn 自动开始；
4. 若 B 有 `editor` 权限并选择 interrupt，取消 A 的 Turn 后执行 B。

### 12.5 切换 Harness

1. 更新 Agent 的 `harness_type`；
2. 下一 Turn 从新 Harness 的暖池 claim；
3. 用 Canonical 历史 + Skills + Workspace 重建上下文；
4. 旧 NativeCheckpoint 标记失效，生成新 Harness 的首个 Checkpoint；
5. 用户看到对话无缝延续。

---

## 13. 风险与对策

| 风险 | 后果 | 对策 |
|---|---|---|
| 旧 Pod 分区后回写 S3（脑裂） | 覆盖新数据 | `fencing_token` 单调递增 + CAS 校验 |
| Gateway 多副本 / 退出导致 Pod 泄漏 | 资源浪费 | 独立租约回收器 + `ShutdownAfter` 兜底；删除 `DeleteAll` |
| SSE 历史与实时切换缝隙 | 丢事件/重复 | 单调 seq + `XRANGE`→`XREAD` 连续游标 + 客户端去重 |
| 共享 Session 复用 owner 凭证 | 提权 | 工具审批按调用者最小权限；审批记录 actor |
| microVM + FUSE/JuiceFS | virtio-fs/FUSE 转发有开销 | 默认不用 JuiceFS；重型 tier 先做基准 |
| Firecracker 依赖 KVM / 裸金属 | 本地 kind 无法验证；节点不足 | 独立 microVM 节点池 + 容量预留；CI 用真实集群 |
| LLM 代理与 API Gateway 耦合 | 代理故障/扩容影响全站 | 代理无状态、独立路由与限流；监控 P99 与错误率 |
| Claim 时注入 PVC/Env | 暖池冷启动 | 暖池成员纯净；workspace 用 emptyDir + S3 |
| Prompt 经 argv 传递 | 128KB 崩溃/泄漏 | JSON body + stdin，删除 shell 包装 |
| `safePath` symlink 逃逸 | 任意文件读写 | `realpath` + `O_NOFOLLOW` + 成员鉴权 |
| NetworkPolicy 漏 `100.64/10` | 云元数据/内网暴露 | egress 白名单 + 显式封禁保留网段 |
| 暖池 `replicas` 与并发失配 | claim 变慢/排队 | `max-concurrent <= pool size`，动态扩缩 |

---

## 14. 近期行动清单（Next 2 Weeks）

- [ ] 定义 Canonical 契约（Go types + JSON Schema）；
- [ ] 建 PG schema（tenants/sessions/turns/messages/skills/leases/snapshots）；
- [ ] 实现 `SessionStore` 接口 + PG 实现 + 内存测试实现；
- [ ] 把 `/v1/jobs` 改为 `/v1/sessions` + `/turns`；
- [ ] `server.mjs` 增加 `POST /v1/turns`，去掉 shell/`/execute_stream` 主路径；
- [ ] `agent.mjs` 拆为 `harness/claude.mjs`；
- [ ] Sandbox Manager：claim/release + Session→Pod 映射；
- [ ] 删除 `client.DeleteAll`；
- [ ] 移除 `/config` 真实 Key；在现有 Gateway 内置 LLM 代理 + per-Turn Token；
- [ ] 模板加 microVM runtimeClass（Kata + Firecracker，`kata-fc`）、安全上下文、CPU/ephemeral-storage limits；
- [ ] 建立最小可观测性：Turn 状态、claim 耗时、SSE 连接数、错误率。

---

## 15. 验收标准（平台级）

1. **持久性**：任意删除运行中的 Sandbox Pod，下一条消息自动重建并恢复对话、workspace、Skill。
2. **多副本**：Gateway 滚动重启不丢 Turn、不断 SSE；重复请求幂等。
3. **共享**：两个用户同时参与同一 Session，Turn 串行、事件不丢不重、发言归属清晰。
4. **安全**：Sandbox 内拿不到真实 LLM Key；文件 API 无 symlink 逃逸；跨租户不可读写。
5. **可替换**：更换 Harness 镜像后，同一 Session 下一 Turn 继续，用户无感。
6. **成本**：空闲 Session 释放 Pod；纯问答不产生额外 Sandbox 常驻成本（按 Turn claim）。
7. **可观测**：每个 Turn 可追踪 claim 耗时、推理耗时、工具耗时、Token 用量与失败原因。

---

## 16. 待确认事项

已确定（2026-12-13）：

- 隔离：microVM（Kata Containers + Firecracker，runtimeClass `kata-fc`）代替 gVisor。
- 渠道：首批只做 Web + 飞书。
- LLM 凭证：不新增独立 LLM Gateway，代理并入现有 Gateway/控制面。

仍需确认：

1. Harness 替换的严格程度：是否需要"同一 Agent 在线切换 Harness"，还是"发新镜像 + 新暖池"即可（当前按后者设计）。
2. 共享 Session 的默认冲突策略：`queue`（推荐）还是允许 `steer` / `interrupt`。
3. 重型 Session 是否需要 JuiceFS 专用 tier（建议后置验证）。
---

# 附录 A：现有原型设计（As-Is）

> 对应仓库：`claude-code-sandbox/`  
> 本附录描述"当前已经实现的形态"，与正文的目标方案区分开。

## A.1 定位

现有原型是一个**单镜像双模**的 Claude Code 执行器：

- 无参数启动 → `server.mjs` 常驻运行时（`:8888`，兼容 Agent Sandbox legacy-python 契约）；
- 有参数启动 → `agent.mjs` 一次性执行（`docker run image "prompt"`）。

同一镜像被三种方式调度：

1. `run.sh`：本地 Docker 一次性执行；
2. `go/` 的 `ccs` CLI：`run` 单跑、`batch` 并发批跑、`cluster` 从 k8s 暖池 claim；
3. `gateway/`：业务侧 HTTP 服务，claim 暖池 Pod 后执行 Job。

## A.2 镜像内部

| 文件 | 作用 |
|---|---|
| `Dockerfile` | `node:22-bookworm-slim`；安装 bubblewrap/socat/ripgrep/git/curl/jq；安装 `@anthropic-ai/claude-agent-sdk`；`BUILD_TAG` 写入 `/opt/claude/build.txt` |
| `entrypoint.sh` | 有参数 → `agent.mjs`；无参数 → `server.mjs`；`CCS_INNER_SANDBOX=off` 时 unset `CLAUDE_CODE_SUBPROCESS_ENV_SCRUB` |
| `agent.mjs` | 读取 `/config/settings.json`，叠加镜像策略（`Bash(*)`、读写不出 workspace、bubblewrap、deny 凭证环境变量），调用 SDK `query()`，文本走 stdout、工具调用走 stderr |
| `server.mjs` | 常驻 HTTP Runtime：`GET /`、`POST /execute`、`POST /execute_stream`（NDJSON）、`GET /exists`、`/list`、`/download`、`POST /upload`；路径限制在 `SANDBOX_BASE_DIR`；32MB 请求体、16MB 单流上限；进程组超时杀；可选 idle 自毁 |
| `claude-run` | `node /opt/claude/agent.mjs "$@"` 的薄包装 |

## A.3 本地编排

- `run.sh`：`docker run --rm`，只挂载 workspace 和只读 settings；为 bwrap 加 `seccomp=unconfined`、`systempaths=unconfined`；不发布端口。
- `ccs`：
  - `run`：单容器，TTY 探测 + 失败降级；
  - `batch`：按行读 prompt，N 个 worker 各开一个一次性容器，汇总 Markdown 表；
  - `cluster`：用 `sigs.k8s.io/agent-sandbox` SDK 从 warm pool claim，`sb.Run("claude-run '<prompt>'")`，`ShutdownAfter=idle` 兜底，结束 `Close` 归还。
- `go/sandbox/runner.go`：docker 参数构造、超时 force-remove、stderr 尾部采样。

## A.4 K8s 编排

- `SandboxTemplate`：
  - `service: true`，每个 sandbox 一个 headless Service；
  - Managed NetworkPolicy：入口只放行 sandbox-router + gateway；出口 DNS + 公网（排除 10/8、172.16/12、192.168/16、169.254/16）；
  - Pod 以 uid 1000 运行，Secret `claude-settings` 只读挂到 `/config`；
  - 每个 sandbox 一个 1Gi RWO PVC（`volumeClaimTemplatesPolicy: Overrides`）；
  - 探针打 `GET /`；`CCS_INNER_SANDBOX=off`。
- `SandboxWarmPool`：`replicas: 1`。
- `deploy.sh`：每次新 tag → `docker save` + `ctr import` 进 kind → 同步 settings Secret → 渲染模板 → 删除暖池 sandbox 强制换镜像 → 轮询 build stamp。

## A.5 业务 Gateway

- Go 服务，`FROM scratch` 静态二进制；RBAC 只给 sandboxclaims CRUD 和 sandboxes/pods 读。
- API：`POST /v1/jobs`、`GET /v1/jobs/{id}`、`GET /v1/jobs/{id}/events`（SSE）、`DELETE /v1/jobs/{id}`。
- 执行链路：信号量排队 → `CreateSandbox` claim → `cat /opt/claude/build.txt` 记录构建 → 写 `.ccs-prompt.txt` → `POST :8888/execute_stream` → NDJSON 转 SSE → `Close + DeleteSandbox` 释放。
- 状态：进程内内存 `store` + `subs` + 4000 条历史；单副本。

## A.6 当前数据流

```text
Client
  -> gateway
  -> CreateSandbox(claim)
  -> cat /opt/claude/build.txt
  -> write /workspace/.ccs-prompt.txt
  -> POST :8888/execute_stream
  -> server.mjs spawn sh -c 'claude-run "$(cat ...)"'
  -> agent.mjs -> claude-agent-sdk -> LLM
  -> NDJSON -> gateway -> SSE -> Client
  -> Close + DeleteSandbox
```

## A.7 现有原型的优点

- 单镜像双模，本地与集群行为一致；
- 对外契约薄，兼容官方 Agent Sandbox SDK；
- build stamp 贯穿构建、运行、Job 记录；
- 暖池秒级 claim；
- 失败兜底较全：容器超时 force-remove、断连杀进程树、idle/ShutdownAfter 防泄漏；
- 安全上已有容器边界 + 内层 bwrap（Docker）或 Pod 边界（K8s）、NetworkPolicy、路径限制。

## A.8 已知问题与差距

| 类别 | 现状 | 目标方案 |
|---|---|---|
| 会话模型 | 一 Job 一 Sandbox，结束即释放 | Session 长期存在，Claim 是短租约 |
| 状态 | 内存 store/SSE | PostgreSQL + Redis Streams |
| 执行协议 | `/execute_stream` + shell + prompt 文件 | `POST /v1/turns` JSON body |
| 多用户 | 无 | 成员/RBAC + Turn 串行 + 单写者租约 |
| Workspace | 每 Sandbox 独立 RWO PVC，删除即 GC | emptyDir + S3 快照 |
| 隔离 | K8s 关闭 bwrap，无 gVisor/microVM | microVM（Kata + Firecracker，`kata-fc`） |
| 凭证 | `/config/settings.json` 真实 Key 进 sandbox | 现有 Gateway 内置 LLM 代理 + per-Turn Token |
| 渠道 | 无 Bot/Web 接入 | Web + 飞书 |
| Harness | `agent.mjs` 硬编码 Claude SDK | HarnessAdapter + 新镜像/新暖池 |
| 可靠性 | 单副本、`DeleteAll`、SSE 内存历史 | 多副本、租约回收器、Redis Streams |
| 安全 | `/execute` 无鉴权、`safePath` symlink 逃逸、128KB argv | 鉴权 + realpath/O_NOFOLLOW + JSON body |
| 资源 | 无 CPU limits；`max-concurrent=2` vs `replicas=1` | limits + 池/并发联动 |
| 工程 | 无测试；仓库提交 100MB 二进制；硬编码个人路径 | CI/测试；清理二进制；配置化 |

## A.9 演进关系

**保留**：单镜像思路、build stamp、暖池、Gateway 薄契约、失败兜底、双层隔离思想。

**替换**：Job → Session/Turn；内存 → PG/Redis；shell 执行 → 结构化 Turn API；per-job claim → session lease；PVC → emptyDir + S3；gVisor 计划 → microVM（Kata + Firecracker）；`/config` Key → 内置 LLM 代理；单副本 → 多副本 + 多用户共享；新增 Web/飞书渠道与 HarnessAdapter。
