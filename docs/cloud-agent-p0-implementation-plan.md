# Cloud Agent 平台 P0 实施计划

> 依据：飞书 wiki《Cloud Agent 平台实施方案》revision 34  
> 范围：P0（1–2 周）具体任务拆解 + P1–P3 里程碑  
> 日期：2026-12-13

---

## 0. 口径确认（先看）

| 项目 | 当前口径 | 说明 |
|---|---|---|
| 隔离 | **Kata + QEMU（`runtimeClassName: kata-qemu`）** | 文档已从 Firecracker 改为 QEMU，理由是 QEMU 原生支持 `virtio-fs` 与标准卷挂载；Firecracker 设备模型有限 |
| P0 状态层 | **PostgreSQL + S3，不引入 Redis** | PG 存完整 Message/Turn/元数据，不存逐 token delta；实时流用 `EventBroker` 内存实现 |
| 实时流 | **P0 单副本内存直推** | 多副本/断线不丢字在 P1/P2 切 Redis Streams |
| 持久化 | **双快照：`/workspace` + `/agent-home/.claude`** | 不可变 S3 对象 + PG 原子切版本指针 + 短效预签名 URL |
| 渠道 | **首批 Web + 飞书** | 文档阶段表中渠道落在 P3；P0 只做后端/API |
| LLM 凭证 | **不新增独立 Gateway；现有 Gateway 内置 LLM 代理（独立内部端口）** | 真实 Key 只在控制面；沙箱拿 per-Turn 短效 Token |

> 注意：文档 3.1 的存储表仍列了 Redis，但 4.3 与 P0 明确 P0 不引入 Redis。本计划按 **P0/4.3** 执行。
>
> 注意：上一条对话确认的是 Kata + Firecracker，文档 revision 34 已改为 Kata + QEMU。本计划按文档执行；如果要以 Firecracker 为准，P0b 的 virtio-fs/卷挂载验证需要重做。

---

## 1. P0 目标与验收

### 目标

把现有"一 Job 一 Sandbox、内存状态、shell 驱动"的原型，改成"**Session/Turn 模型 + PG 状态 + 结构化 Runtime + 双快照 + microVM**"的最小闭环。

### 验收标准

1. 单 Session 可连续多 Turn，Pod 复用；页面刷新可从 PG 完整恢复历史。
2. 沙箱内 `cat /config`、`env` 拿不到真实 LLM Key；只能访问内部 LLM 代理端口，不能访问外部业务接口。
3. 预发/测试集群验证 `kata-qemu` WarmPool 秒级 Claim 跑通；本地 kind 可降级 runc 联调。
4. Turn 结束双快照成功后才提交 PG；Turn 中途 Pod 崩溃，下次 Claim 回退到上一个已对齐版本。
5. P0 不要求 Gateway 多副本 SSE 不丢字（随 Redis Stream 后移）。

---

## 2. 工作分解（WBS）

### 2.1 P0a：控制面骨架（不依赖 Redis / 裸金属）

| ID | 任务 | 交付物 | 依赖 | 预估 |
|---|---|---|---|---|
| A1 | Canonical 契约 | `gateway/contracts/`：Go types + JSON Schema；Session/Turn/Message/Event/TurnRequest/HarnessAdapter | — | 1d |
| A2 | PG schema 与迁移 | `gateway/store/migrations/`：tenants/users/agents/sessions/turns/messages/events/snapshots/session_versions；不建 Redis 依赖 | A1 | 1d |
| A3 | SessionStore | `gateway/store/store.go` 接口 + PG 实现 + 内存测试实现 | A2 | 1.5d |
| A4 | EventBroker | `gateway/broker/broker.go`：`Publish` / `Subscribe`；P0 内存实现（per-session ring buffer + 订阅者） | A1 | 0.5d |
| A5 | Session API | `gateway/api/sessions.go`：create/get/turns/events/interrupt；SSE 心跳与 `X-Accel-Buffering: no`；租户中间件 | A3/A4 | 2d |
| A6 | Runtime `/v1/turns` | `server.mjs` 新增 JSON Turn 接口，Canonical NDJSON 输出；删除 shell/`/execute_stream` 主路径 | A1 | 1.5d |
| A7 | Harness 拆分 | `harness/claude.mjs` 包装 SDK；`agent.mjs` 退化为本地 CLI 或删除；`entrypoint.sh` 单入口 + `--once` | A6 | 1d |
| A8 | Sandbox Manager | `gateway/sandbox/manager.go`：Claim/Release、Session→Pod 映射、idle reaper；删除 `client.DeleteAll` | A3 | 1.5d |
| A9 | 内置 LLM 代理 | `gateway/llmproxy/`：独立内部端口、per-Turn Token、计量/预算/流式转发；移除 `/config` 真实 Key | A5 | 2d |
| A10 | 双快照骨架 | `gateway/snapshot/`：`/workspace` + `/agent-home` 打包、S3 不可变路径、PG 版本指针；P0 先串行实现 | A2/A8 | 1.5d |
| A11 | 测试与可观测性 | 单元测试 + E2E 脚本；Turn 状态、claim 耗时、SSE 连接数、错误率 | A5/A6/A8 | 1d |

### 2.2 P0b：基础设施与安全基线（可与 P0a 并行）

| ID | 任务 | 交付物 | 依赖 | 预估 |
|---|---|---|---|---|
| B1 | `kata-qemu` 节点池 | KVM 节点池 + Kata + QEMU + containerd 配置；`kubectl get runtimeclass` 可见 `kata-qemu` | — | 2d |
| B2 | SandboxTemplate 改造 | `runtimeClassName: kata-qemu`、nodeSelector/tolerations、securityContext、`emptyDir.sizeLimit`、`ephemeral-storage` limits、探针 | B1 | 1d |
| B3 | WarmPool 验证 | microVM 节点池上 WarmPool Claim 延迟、120–200MiB/Pod 内存开销、virtio-fs 挂载 | B2 | 1d |
| B4 | kind 降级开关 | `RUNTIME_CLASS` 可配置；本地 kind 用 runc，预发用 `kata-qemu` | B2 | 0.5d |
| B5 | NetworkPolicy | ingress 仅 Gateway；egress 仅 DNS + Gateway LLM 代理端口；屏蔽 `10/8`、`172.16/12`、`192.168/16`、`169.254/16`、`100.64/10` | A9 | 1d |
| B6 | 凭证清理 | 移除 `claude-settings` Secret 挂载；验证沙箱内无真实 Key | A9 | 0.5d |

### 2.3 依赖关系

```text
A1 -> A2 -> A3 -> A5/A8
A1 -> A4 -> A5
A1 -> A6 -> A7
A5 -> A9 -> B5/B6
A2/A8 -> A10
B1 -> B2 -> B3
B2 -> B4
```

---

## 3. 10 个工作日排期

| 天 | 轨道 A（控制面） | 轨道 B（基础设施） |
|---|---|---|
| D1 | A1 契约 | B1 节点池/RuntimeClass |
| D2 | A2 PG schema | B1 继续 |
| D3 | A3 SessionStore | B2 模板改造 |
| D4 | A4 EventBroker + A5 API 骨架 | B5 NetworkPolicy 草案 |
| D5 | A5 SSE / interrupt | B3 WarmPool + virtio-fs |
| D6 | A6 `/v1/turns` | B3 压测与开销测量 |
| D7 | A7 Harness 拆分 | B4 kind 降级 + B6 凭证清理 |
| D8 | A8 Sandbox Manager | 联调准备 |
| D9 | A9 LLM 代理 | B5/B6 联调 |
| D10 | A10 双快照骨架 + A11 E2E | 验收 |

> 如果只有 1 人：先做 A1→A2→A3→A5→A6→A7，再做 A8/A9/A10；B 轨用现成集群验收，不阻塞 A 轨。

---

## 4. 接口与数据契约

### 4.1 核心 Go 类型

```go
type Session struct {
    ID        string
    TenantID  string
    AgentID   string
    OwnerID   string
    Status    string
    CreatedAt time.Time
    UpdatedAt time.Time
}

type Turn struct {
    ID          string
    TenantID    string
    SessionID   string
    ActorID     string
    Status      string // queued|running|done|failed|canceled
    ClientMsgID string
    CreatedAt   time.Time
    FinishedAt  *time.Time
}

type Message struct {
    ID        string
    TenantID  string
    SessionID string
    TurnID    string
    Role      string
    Parts     []Part
    CreatedAt time.Time
}

type Part struct {
    Type      string // text|reasoning|tool_call|tool_result|file
    Text      string
    CallID    string
    Name      string
    Args      json.RawMessage
    Status    string
    Output    string
    Artifact  string
}

type Event struct {
    Seq       int64
    TenantID  string
    SessionID string
    TurnID    string
    Kind      string
    Data      json.RawMessage
    At        time.Time
}
```

### 4.2 Session API

```text
POST /v1/sessions
  req:  { "agent_id": "...", "title": "..." }
  resp: { "session_id": "...", "status": "created" }

GET /v1/sessions/{id}
  resp: { metadata, recent_messages[] }

POST /v1/sessions/{id}/turns
  req:  { "client_msg_id": "...", "message": { "parts": [{ "type": "text", "text": "..." }] } }
  resp: 202 { "turn_id": "...", "status": "queued" }

GET /v1/sessions/{id}/events
  SSE；P0 先回放 PG 已提交事件，再订阅内存 EventBroker
  event: status|stdout|stderr|done|failed|canceled

POST /v1/sessions/{id}/interrupt
  resp: 202 { "status": "interrupting" }
```

### 4.3 Runtime `POST /v1/turns`

```json
{
  "session_id": "sess_...",
  "turn_id": "turn_...",
  "input": { "role": "user", "parts": [{ "type": "text", "text": "..." }] },
  "history": [ { "role": "user", "parts": [] } ],
  "skills": [ { "name": "...", "instructions_md": "...", "files": [] } ],
  "policy": { "allowed_tools": ["Bash", "Read", "Edit"], "approval_required": [] },
  "workspace": "/workspace",
  "agent_home": "/agent-home",
  "resume": { "harness_type": "claude-agent-sdk", "checkpoint_ref": "s3://..." },
  "model": "claude-sonnet-5-5",
  "max_turns": 30
}
```

输出 NDJSON（示例）：

```json
{"seq":1,"kind":"turn.started","turn_id":"turn_..."}
{"seq":2,"kind":"assistant.text.delta","data":"..."}
{"seq":3,"kind":"tool.started","data":{"call_id":"tc1","name":"Bash","args":{"cmd":"pytest"}}}
{"seq":4,"kind":"tool.completed","data":{"call_id":"tc1","exit_code":0,"output":"..."}}
{"seq":5,"kind":"turn.completed","data":{"usage":{"input_tokens":123,"output_tokens":45},"exit_code":0}}
```

P0 只把完整消息、工具结果、Turn 终态写 PG；`*.delta` 不落库。

### 4.4 EventBroker

```go
type EventBroker interface {
    Publish(ctx context.Context, sessionID string, ev Event) error
    Subscribe(ctx context.Context, sessionID string, fromSeq int64) (<-chan Event, func(), error)
}
```

P0 实现：每 Session 一个有界 ring buffer + 订阅者 map；慢订阅者丢弃并由 PG 回放补偿。
P1/P2：替换为 Redis Streams 实现，接口不变。

### 4.5 HarnessAdapter

```go
type HarnessAdapter interface {
    Name() string
    RunTurn(ctx context.Context, req TurnRequest, emit func(Event)) (TurnResult, error)
}

type TurnRequest struct {
    SessionID   string
    TurnID      string
    History     []Message
    Skills      []SkillSpec
    Policy      Policy
    Workspace   string
    AgentHome   string
    Resume      *ResumeState
    Model       string
    MaxTurns    int
}

type TurnResult struct {
    ExitCode int
    Usage    Usage
    Error    string
}
```

### 4.6 PG DDL（P0 最小集）

```sql
CREATE TABLE tenants (
  id text PRIMARY KEY, name text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE users (
  id text PRIMARY KEY, tenant_id text NOT NULL REFERENCES tenants(id),
  email text, display_name text
);
CREATE TABLE agents (
  id text PRIMARY KEY, tenant_id text NOT NULL REFERENCES tenants(id),
  name text, harness_type text NOT NULL, model text,
  system_prompt text, policy_json jsonb
);
CREATE TABLE sessions (
  id text PRIMARY KEY, tenant_id text NOT NULL REFERENCES tenants(id),
  agent_id text NOT NULL REFERENCES agents(id), owner_id text NOT NULL,
  status text NOT NULL, workspace_ref text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE turns (
  id text PRIMARY KEY, tenant_id text NOT NULL, session_id text NOT NULL REFERENCES sessions(id),
  actor_id text NOT NULL, status text NOT NULL, client_msg_id text,
  created_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz,
  UNIQUE (session_id, client_msg_id)
);
CREATE TABLE messages (
  id text PRIMARY KEY, tenant_id text NOT NULL, session_id text NOT NULL,
  turn_id text, role text NOT NULL, parts_json jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE events (
  id text PRIMARY KEY, tenant_id text NOT NULL, session_id text NOT NULL,
  turn_id text, seq bigint NOT NULL, kind text NOT NULL, data_json jsonb,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (session_id, seq)
);
CREATE TABLE snapshots (
  id text PRIMARY KEY, tenant_id text NOT NULL, session_id text NOT NULL,
  kind text NOT NULL CHECK (kind IN ('workspace', 'checkpoint')),
  harness_type text, version bigint NOT NULL, s3_uri text NOT NULL,
  lease_id text, fencing_token bigint,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (session_id, kind, version)
);
CREATE TABLE session_versions (
  session_id text PRIMARY KEY REFERENCES sessions(id),
  workspace_snapshot_id text, checkpoint_snapshot_id text,
  head_message_id text, updated_at timestamptz NOT NULL DEFAULT now()
);
```

### 4.7 S3 路径

```text
sessions/{session_id}/workspace/{lease_id}-{ver}.tar.zst
sessions/{session_id}/checkpoints/{harness}/{lease_id}-{ver}.tar.zst
```

- 只写不可变新对象，不覆盖 `latest`；
- PG `session_versions` 原子切换指针；
- 沙箱只拿单对象、5–10 分钟预签名 URL；
- `.snapshotignore` 排除 `node_modules/`、`.venv/`、`target/`、`__pycache__/`、`.cache/`。

### 4.8 内置 LLM 代理

```text
Sandbox -> http://gateway.{ns}.svc:18080/internal/llm/v1/messages
Authorization: Bearer <turn-token>
```

- 独立内部监听端口，不通过 Service 暴露；
- Token  claims：`tenant_id`、`session_id`、`turn_id`、`exp`（15m）、`budget_usd`；
- 代理持有真实 Key，负责流式转发、计量、限流、预算熔断、审计；
- NetworkPolicy 只放行沙箱到该端口 + DNS。

---

## 5. 文件级改动清单

| 文件/目录 | 改动 |
|---|---|
| `gateway/main.go` | 路由改为 Session API；删除 `client.DeleteAll`；租户中间件；启动内部 LLM 监听 |
| `gateway/job.go` | 替换为 `store/` + `broker/` + `contracts/`；保留可复用的 SSE 代码 |
| `gateway/runner.go` | 改为 `sandbox/manager.go`；去掉 prompt 文件与 `/execute_stream`；调用 `POST /v1/turns` |
| `gateway/llmproxy/` | 新增：Token 校验、Anthropic 流式转发、计量 |
| `gateway/snapshot/` | 新增：打包/解包、S3 预签名、PG 版本指针 |
| `server.mjs` | 新增 `POST /v1/turns`；移除 `/execute_stream` 主路径；保留 `/healthz`、`/build` |
| `agent.mjs` | 拆为 `harness/claude.mjs`；保留本地 CLI 作为 `server --once` |
| `entrypoint.sh` | 单入口；`--once` 模式；`CCS_INNER_SANDBOX=off` 逻辑保留 |
| `k8s/claude-sandbox-template.yaml` | `runtimeClassName: kata-qemu`、emptyDir sizeLimit、securityContext、资源 limits、NetworkPolicy |
| `k8s/deploy.sh` | `RUNTIME_CLASS` 可配置；移除 settings Secret 同步；kind 降级 |
| `docs/` | 本计划 + 架构文档 + As-Is 附录 |

---

## 6. 测试计划

| ID | 场景 | 预期 |
|---|---|---|
| T1 | 单 Session 连续 3 个 Turn | Turn 串行、Pod 复用、历史完整 |
| T2 | 页面刷新/重新订阅 | 从 PG 恢复完整历史与终态 |
| T3 | Turn 中途 kill Pod | 下次 Claim 回退到上一个已对齐快照；系统提示已回滚 |
| T4 | 沙箱内 `cat /config`、`env`、访问外部 IP | 拿不到 Key；只能访问 LLM 代理端口 |
| T5 | `kata-qemu` WarmPool claim | 秒级 Claim；内存开销 120–200MiB/Pod |
| T6 | SSE 断线重连（P0 单副本） | 从 PG 回放已提交事件，不重复终态 |
| T7 | LLM 代理越权 | 沙箱不能访问 Gateway 其他路由；Token 过期/预算超限被拒 |
| T8 | 快照失败 | PG 不切换指针；下轮使用旧版本，不产生半提交 |

---

## 7. 风险与缓解

| 风险 | 缓解 |
|---|---|
| QEMU/Firecracker 口径不一致 | 以文档 revision 34 的 `kata-qemu` 为准；若改 Firecracker，重做 B3 的 virtio-fs/卷挂载验证 |
| P0 单副本 SSE 无跨副本续传 | 明确 P0 验收不包含；P1/P2 切 Redis Streams |
| S3 快照大/慢 | `.snapshotignore`、工具链预烘焙、后续内容寻址/节点缓存 |
| `kata-qemu` 节点不足 | 独立 KVM 节点池 + 容量预留；kind 降级 runc |
| LLM 代理与 Gateway 耦合 | 独立内部端口、无状态、独立限流；监控 P99/错误率 |
| 双快照不一致 | 两快照都成功才在 PG 同一事务提交指针；失败回退 |
| emptyDir 写爆 | `sizeLimit` + `ephemeral-storage` limits；监控 eviction |
| 租约到期 | `ShutdownAfter` 长 TTL + idle reaper；P2 引入 fencing token |

---

## 8. P1–P3 里程碑

| 阶段 | 目标 | 关键交付 |
|---|---|---|
| **P1（2–3 周）** | Workspace/Skill 持久化 + 共享只读 | 完整双快照、skills 表与投影、多人只读、SSE 重放、RBAC、Fork、Redis Stream 迁移 |
| **P2（2–3 周）** | 并发参与 + 单写者租约 + Harness 抽象 | Turn 队列、`session_leases` + fencing token、多用户并发、第二个 Harness Adapter、故障恢复 |
| **P3（2–4 周）** | 多渠道 + 审批 + 计费 + 弹性 | Web BFF + 飞书 Adapter、审批卡片、三维计量、WarmPool 扩缩、Prometheus/OTel |

---

## 9. 待确认

1. **QEMU vs Firecracker**：文档已改为 `kata-qemu`，是否最终确认？  
2. **P0 渠道范围**：文档把 Web/飞书放在 P3；是否接受 P0–P2 只做后端 API？  
3. **P0 Redis 取舍**：单副本内存 EventBroker 是否接受？多副本 SSE 后移到 P1/P2。  
4. **租约续期**：P0 用长 `ShutdownAfter` + idle reaper，还是直接 client-go patch `SandboxClaim`？  
5. **认证**：已确定 P0 使用 API Key（`X-API-Key` 或 `Authorization: Bearer`）；租户/用户模型先简化。
