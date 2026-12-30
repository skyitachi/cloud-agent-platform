# Google Agent Substrate 中的 Actor：定义、原理与架构设计

> 整理日期：2026-12-28
> 资料来源：Agent Substrate 官方文档（ate.dev Architecture / Glossary / Resource Model）、GKE 官方文档《Agent Substrate on GKE 简介》、Google Cloud 官方博客（2026，Agent Substrate 1.0 / 捐赠 CNCF）、开源仓库 github.com/agent-substrate/substrate。
> 说明：项目仍处快速迭代期（1.0 前后 proto 与模块路径有调整），具体字段与默认值以最新版官方文档为准；文中性能数字均为官方自述口径，未见独立第三方测量。

---

## 1. 一句话理解

Agent Substrate 是 Google 发起、已捐赠给 CNCF 的零信任沙箱运行时，核心做法是：**把"有状态的 agent 会话（Actor）"与"实际消耗算力的沙箱（Worker）"解耦**——Actor 空闲时把内存与文件快照到对象存储并释放 Worker，请求到来时把快照恢复到任意空闲 Worker 上继续运行。用少量预热 Worker 在时间维度上复用，支撑海量 Actor。

官方定位：`Zero-trust sandboxing for millions of agents on Kubernetes`，1.0 已发布并在 GKE 上 GA。

---

## 2. Actor 的定义

### 2.1 官方术语定义

- **Actor**：从 `ActorTemplate` 派生出的**单个运行实例**，由 DNS-1123 名称标识，地址为 `(atespace, name)`。它是**挂起与恢复的基本单位**，生命周期内会在不同 Worker 之间迁移。控制面数据库中的 Actor 记录跟踪其生命周期状态与快照引用。
- 官方特别强调："agent-like workloads" 不一定是字面意义上的 AI agent；Actor 指的就是这类工作负载的一个实例。

### 2.2 Actor 持有三样东西

| 维度 | 内容 | 承载方式 |
|---|---|---|
| Memory（内存/进程） | 进程树、内存页、打开的文件描述符、监听 socket、后台进程等 | `MEMORY` 快照（runsc checkpoint 或 microVM 内存快照） |
| Files（文件） | 容器可写 rootfs 改动 + `DurableDir` 持久卷 | `ROOTFS` / `VOLUMES` 快照，或随 `MEMORY` 一并捕获 |
| Discrete identity（独立身份） | 与 Pod 解耦的身份：SPIFFE 身份 + JWT（ate-idp-server 签发 OIDC/JWKS） | 控制面记录 + 身份服务，Gateway 基于身份做访问控制与凭证注入 |

### 2.3 Actor 不是什么

- **不是 Kubernetes Pod / 不是 CRD**：Actor 记录存放在控制面 PostgreSQL 中，而不是 etcd；高频的 create/suspend/resume 不经过 kube-apiserver。
- **不与 Worker 绑定**：一个 Actor 在生命周期内可反复 suspend/resume，可落在不同 Worker 上；Worker 只是"被借用的执行位"。
- **创建时不占进程**：`CreateActor` 只写入一条 `ACTOR_STATE_SUSPENDED` 记录，并挂上模板的 Golden Snapshot 引用，真正运行要等第一次 `ResumeActor`。
- **不会被系统自动挂起**：Substrate 无法判断 agent 是空闲、在思考还是在等工具返回，挂起由应用调用 `SuspendActor` 决定（常见做法是在路由器前放一层网关统计空闲时长）。

### 2.4 相关概念速查

| 概念 | 作用 | 存储/形态 |
|---|---|---|
| **Atespace** | 逻辑租户与隔离边界，Actor 身份的前半部分（`(atespace, name)`）；全局作用域，不是 K8s Namespace；挂载 AccessPolicy / EgressPolicy | 控制面数据库记录 |
| **ActorTemplate** | Actor 的"类"定义：OCI 镜像、entrypoint、环境变量、卷、CPU/内存上限、`workerSelector`、`snapshotConfig.preferredFidelity` 等；视为不可变（改版本就新建模板）；创建时默认触发 Golden Snapshot 构建 | 控制面数据库记录（ate API 资源，非 CRD） |
| **Worker** | 一个预热好的沙箱 Pod，活跃 Actor 在其沙箱内运行；有容量信封（CPU/内存上限）和 Actor 数量上限；池内 Worker 被大量 Actor 在时间上复用 | 控制面数据库记录 + K8s Pod |
| **WorkerPool** | 一组预启动空闲 Worker 的声明式定义，由 atecontroller 调和成 Deployment | Kubernetes CRD |
| **SandboxConfig** | 集群级 CRD，固定某个沙箱类（gVisor / microVM）的运行时二进制、内核/固件与 pause 镜像 | Kubernetes CRD |
| **Snapshot / Fidelity** | 挂起时对 Actor 状态做的检查点；三档保真度（见 §6） | 对象存储（GCS/S3）+ 节点本地副本 |
| **Golden Snapshot** | 模板级初始快照，由一次临时"golden actor"冷启动后捕获，供该模板所有新 Actor 首次恢复使用 | 对象存储，通过 Tag 暴露 |
| **Tag** | 对某份快照的具名不可变引用与保留钉（自带一份拷贝），可发布供其他 Atespace 复用 | 控制面记录 + 对象存储拷贝 |

---

## 3. 原理：为什么要把 Actor 与 Worker 解耦

### 3.1 Agent 负载的特征

- **强突发、长空闲**：agent 执行几秒工具调用后就要等模型推理、等外部 API、等人工输入；空闲时间可能是无界的，官方口径约 95% 生命周期处于空闲。
- **不可信代码**：agent 生成的代码需要隔离运行，通常是单租户沙箱，实例数量极大（可达百万级）。

### 3.2 标准 Kubernetes "一 Pod 一 agent" 的四个硬伤

1. **空闲成本**：常驻 Pod 即使什么都不做也占着 CPU/内存/IP；容量有限且真实计费。
2. **控制面规模**：百万级 Actor 的高频创建/删除会压垮 kube-apiserver 与 etcd（存储上限与写速率瓶颈）。
3. **唤醒延迟**：调度 Pod、拉镜像、起容器需要数秒，对毫秒到秒级的任务不可接受。
4. **状态管理**：Pod 结束即丢内存；PV 机制不是为百万级、频繁挂载/卸载、大小差异巨大的卷设计的。

### 3.3 核心解法

- **多路复用**：大量 Actor 映射到少量预热 Worker；空闲即挂起释放 Worker，事件到来即恢复。
- **快照恢复而非冷启动**：把内存 + rootfs + 持久卷一起 checkpoint，恢复到任意 Worker，官方口径恢复 < 500ms、每秒 > 500 次激活、密度约为标准容器的 10 倍。
- **请求驱动激活**：网络代理拦截入站请求，发现目标 Actor 未运行就先触发恢复，再把请求转发过去——应用无需显式唤醒。
- **专注的控制面**：把高频、低延迟的 Actor 状态放进 PostgreSQL，绕开 K8s 的最终一致性；Kubernetes 只负责低频的基础设施供给（Worker Pod）。

### 3.4 北极星指标（官方）

| 指标 | 目标 |
|---|---|
| 激活延迟（收到唤醒事件到可接收流量，P95） | 100ms |
| 单集群可支撑的 Actor 总数（活跃 + 空闲） | 10 亿 |
| 单集群每秒可处理的唤醒事件 | 1000/s |

### 3.5 设计权衡

- **用"大数据管理问题"换掉"大量空闲 Pod"**：百万 Actor 的状态需要存储且频繁更新；Substrate 用"节点本地副本 + 对象存储"两级平衡恢复速度与持久性——异步挂起在节点故障时存在状态丢失窗口，同步挂起可对单个 Actor 消除该窗口。
- **控制面与 K8s 的分工**：控制面通过 mTLS/OIDC 认证、按 Atespace 用内嵌 OpenFGA 模型授权；WorkerPool 等基础设施仍以 CRD 交给 K8s 治理。
- **可观测性**：Actor 在 Worker 间复用后，运营需要 Actor 级与池级视角，系统输出 OpenTelemetry 指标、结构化日志与生命周期事件。

---

## 4. 架构设计

### 4.1 总体分层

```
                      ┌───────────────────────────── 控制面 ─────────────────────────────┐
   kubectl ate / SDK →│ ate-api-server (ateapi)                                            │
                      │  · gRPC API：CreateActor / ResumeActor / SuspendActor /           │
                      │    RevertActor / DeleteActor / CreateTag ...                       │
                      │  · 工作流引擎：编排 Resume/Suspend 多步序列                        │
                      │  · 调度器：为恢复请求挑选有空余容量的 Worker                        │
                      │  · 模板 reconciler：周期构建 Golden Snapshot                       │
                      │  · 状态存储：PostgreSQL（atespace / template / actor / worker / tag）│
                      └───────────────┬────────────────────────────────────────────────────┘
                                      │ gRPC
            ┌─────────────────────────┴──────────────────────────┐
            │                                                    │
   ┌────────▼─────────┐      ┌──────────────────────┐   ┌────────▼─────────┐
   │ atenet-router    │      │ atecontroller (K8s)  │   │ 对象存储插件       │
   │ Envoy + ext_proc │      │ WorkerPool CRD →     │   │ objectstore.v1    │
   │ 按 ate-target-   │      │ Deployment           │   │ GCS / S3          │
   │ actor 头触发恢复  │      └──────────────────────┘   │ NodeProvider /    │
   │ mTLS CONNECT 8443│                                 │ ControlProvider   │
   └────────┬─────────┘                                 └────────▲─────────┘
            │ 隧道                                                 │ 快照上传/下载
   ┌────────▼──────────────────────────────────────────────────────┴─────────┐
   │ 节点：atelet（DaemonSet，节点级监护）                                      │
   │   · 拉镜像、组装 OCI bundle、驱动沙箱生命周期、流式搬运快照                 │
   │   · 节点本地快照副本（异步挂起后的本地上传前缓存）                           │
   │   · 沙箱二进制内容寻址缓存（硬链接给各 Actor，按字节预算淘汰）                │
   │                                                                          │
   │ Worker Pod：ateworker（按沙箱类分二进制 ateworker-gvisor / -microvm）      │
   │   · gRPC：RunWorkload / CheckpointWorkload / RestoreWorkload              │
   │   · 内嵌 atunnel：接收路由流量并转发给 Actor 的私有 veth；出口流量走 atenet-egress │
   │   · 物理 Pod 生命周期 与 沙箱内 agent 进程 解耦                            │
   └──────────────────────────────────────────────────────────────────────────┘
```

### 4.2 控制面 `ate-api-server`（二进制 `ateapi`）

- **gRPC API**：面向 `kubectl ate`、数据面与上层系统，管理 Actor 全生命周期（Create/Resume/Suspend/Revert/Delete、CreateTag、ActorTemplate、Atespace 等）。
- **状态存储 PostgreSQL**：保存 Atespace、ActorTemplate、Actor、Worker、Tag 等动态记录；高频写不经过 etcd。
- **调度器**：为恢复请求选择匹配 `workerSelector`、剩余容量满足模板上限的 Worker。
- **工作流引擎**：编排"获取锁 → 下载快照 → 沙箱恢复 → 状态落库"等多步序列。
- **认证与授权**：每个 RPC 先 mTLS/OIDC 认证，再按 Atespace 用内嵌 OpenFGA 模型授权。
- **模板 reconciler**：进程内循环（`--template-resync-interval` 默认 20s），扫描尚未完成 Golden Snapshot 的模板，经 PostgreSQL 租约保证多副本不交叉执行，通过调用与客户端相同的 Control RPC 驱动一个临时 golden actor 完成构建（详见 §6.2）。

### 4.3 节点侧 `atelet` + `ateworker`

- **`atelet`**：每节点一个的 DaemonSet 守护进程。负责拉镜像、组装 OCI bundle、驱动节点上的沙箱生命周期、把快照流式推送到对象存储或从对象存储拉回；在异步挂起后保留一份**节点本地快照副本**，使同节点再次恢复免去对象存储往返，直到 `--snapshot-detach-delay`（默认 30 分钟）到期删除。
- **`ateworker`**：运行在每个 Worker Pod 内的协调器，按沙箱类分二进制（`ateworker-gvisor`、`ateworker-microvm`），通过 gRPC 向 `atelet` 暴露 `RunWorkload`、`CheckpointWorkload`、`RestoreWorkload`。这样**物理 Pod 生命周期与沙箱内 agent 进程解耦**。
- **`atunnel`**：内嵌在 `ateworker` 中的网络服务，接收 `atenet-router` 的 mTLS CONNECT 隧道流量并转发给 Actor 的私有 veth 接口；同时把出口流量引向 `atenet-egress`。
- **对象存储插件（objectstore plugin）**：以 Unix socket 提供 `objectstore.v1` gRPC API。`atelet` 侧的 sidecar 叫 `NodeProvider`（上传/下载快照文件），`ate-api-server` 侧的 sidecar 叫 `ControlProvider`（复制/删除整份快照）。主进程不直接接触对象存储；`atelet` 不持有对象存储凭据，插件只把 sha256 校验通过的下载文件放入其缓存，且拒绝任何指向快照目录的 URL。内置插件 `cmd/objectstore-plugin` 支持 GCS 与 S3。
- **沙箱资产缓存**：`atelet` 维护节点级内容寻址的沙箱二进制缓存，以硬链接方式给各 Actor 使用，超预算时淘汰未被引用的项。

### 4.4 沙箱类（Sandbox Classes）

| 沙箱类 | 隔离实现 | 快照与恢复 | 说明 |
|---|---|---|---|
| **gVisor**（默认） | `runsc` 用户态内核 | gVisor 原生 checkpoint/restore 进程树；`DurableDir` 卷与 rootfs overlay 作为独立的 `fs/`、`rootfs/` 文件系统 bundle 保存；`MEMORY` 将两者从进程检查点中拆出 | `ateworker-gvisor`；依赖支持 `--allow-connected-on-save` 的 runsc 版本 |
| **microVM** | Kata Containers guest + Cloud Hypervisor | 仅捕获内存的 VM 快照，恢复时用 `userfaultfd` 做内存按需分页；rootfs 可写层在宿主机侧组装（只读镜像 lower + 每 Actor 可写 upper）经单一 virtio-fs 共享给 guest；`ROOTFS`/`MEMORY` 以独立 tar 交付 upper；`DurableDir` 卷走同一共享，也以 tar 形式随快照保存 | `ateworker-microvm`；容器 rootfs 写入占用的是可回收的宿主机 page cache 而非 guest RAM |

WorkerPool 通过 `spec.sandboxClasses[].name` 选择沙箱类；沙箱二进制不烘焙进 worker 镜像，而是运行时从集群级 `SandboxConfig`（显式 `configRef` 或类默认）解析。每份快照记录生成它的沙箱运行时版本，`MEMORY` 恢复只落在仍提供该版本的 Worker 上，以保证跨版本升级时恢复可复现。

### 4.5 网络栈 `atenet` + `atunnel`

- **入站路由**：`atenet-router` 运行 Envoy + `ext_proc`。上层系统以 `ate-target-actor: <atespace>/<actor>` 头指定目标（`Host` 头仍表示应用层权威，不用于选 Actor）。`ext_proc` 调用控制面触发 `ResumeActor` 并拿到当前 Worker 分配，再经 **mTLS CONNECT 隧道**连到该 Worker 的 `atunnel`（8443 端口；`--upstream-connect=false` 时走 HTTPS 443），由 `atunnel` 经私有 veth 转发给活跃 Actor。Worker Pod 的 80 端口不是 Actor 的直接入口。
- **任意端口**：客户端对非默认端口发 `CONNECT <actor-dns>:<port>`，路由器在专用 listener 上终结并重新进入同一入站路径，长连接隧道内的每个请求仍可独立触发恢复与重新路由（目前仅支持 HTTP(S)）。
- **出站策略与凭证注入**：Actor 出站流量经 `atunnel` 到 `atenet-egress`，由其执行目的策略并做凭证替换，使环境密钥不进入沙箱（Zero-Secrets）。

### 4.6 两类资源：声明式 vs 动态状态

| 类别 | 资源 | 存储 | 原因 |
|---|---|---|---|
| 声明式、低频 | `WorkerPool`、`SandboxConfig` | Kubernetes CRD（`atecontroller` 调和） | 复用 K8s 的 RBAC、审计与基础设施治理 |
| 动态、高频 | `Atespace`、`ActorTemplate`、`Actor`、`Worker`、`Tag`、`EgressPolicy` | 控制面 PostgreSQL | 百万级对象的实时读写、低延迟查找与原子分配，绕开 etcd 与 apiserver |

### 4.7 安全与隔离要点

- 强制内核/网络隔离，默认屏蔽 Actor 全部出站流量，按 `EgressPolicy` 放行。
- 凭证由网关按 Actor 身份注入，密钥不进沙箱。
- `ate-api-server` 每个 RPC 认证 + 按 Atespace 授权；Atespace 是隔离边界（全局作用域，非 K8s Namespace）。
- 系统组件（ate-api-server、atenet-router、atenet-egress、postgres）可通过 `--cordon-system-infra-components` 调度到独立节点，避免 Worker/Actor 突发负载挤占控制面。

---

## 5. Actor 生命周期

### 5.1 状态机（官方文档出现的状态）

```
          CreateActor                ResumeActor
  (无) ───────────────► SUSPENDED ───────────────► RUNNING
                          ▲   │                      │  │
              RevertActor │   │ SuspendActor         │  │ SuspendActor
                          │   ▼                      │  ▼
                       SUSPENDED ◄────────────── SUSPENDING
                                                   （同步/异步上传）
  RUNNING / SUSPENDED ──► DeleteActor ──► 记录删除 + 快照回收
  RUNNING ──(沙箱异常/节点故障)──► CRASHED ──RevertActor──► SUSPENDED（回到持久快照）
```

### 5.2 阶段一：创建 `CreateActor`

- 写入一条 `ACTOR_STATE_SUSPENDED` 记录，无专属 Pod、无运行进程。
- 记录携带模板派生出的元数据与 **Golden Snapshot（版本 0）**引用，使首次请求到来时可立即恢复到预热 Worker。

### 5.3 阶段二：激活 `ResumeActor`

1. **触发**：入站请求被 `atenet-router` 拦截，请求被暂挂，路由器向控制面查询 Actor 位置。
2. **分配**：控制面从 `WorkerPool` 中认领一个剩余容量足够的预热 Worker。
3. **恢复**：`atelet` 协调 Worker 内的 `ateworker`，把快照恢复进沙箱——首次运行用模板的 Golden Snapshot，后续用该 Actor 自己的最新快照。
4. **状态**：Actor 变为 `ACTOR_STATE_RUNNING`，记录活跃 Worker IP。
5. **响应**：控制面把分配结果返回网关，网关向该 Worker 的 `atunnel` 建立认证隧道并转发原请求。

恢复优先走快照而非冷启动；仅当没有匹配运行时版本的 Worker 有空位时，才降级为 `ROOTFS` 恢复并冷启动进程。

### 5.4 阶段三：休眠 `SuspendActor`

1. **Checkpoint**：`atelet` 指示 `ateworker` 冻结进程并捕获内存 + 磁盘快照。
2. **持久化**：`atelet` 在节点保留一份本地副本，并上传到对象存储（GCS/S3）。
   - **同步挂起**（`DURABILITY_MODE_SYNCHRONOUS`）：上传完成后 `SuspendActor` 才返回，`durableSnapshot` 立即为 `COMPLETED`。
   - **异步挂起（默认）**：本地 checkpoint 写完即返回，`durableSnapshot` 为 `PENDING`；`atelet` 后台按 `--snapshot-upload-delay`（默认 5 分钟）上传，完成后置为 `COMPLETED`。
3. **回收**：物理 Worker 被清空并归还 `WorkerPool`。
4. **释放旧快照**：同步挂起删除该 Actor 之前持有的外部快照；异步挂起保留旧快照（因为新快照尚未持久），待"新快照持久化之后的第一次挂起"或 `DeleteActor` 时再删除；从 Tag 借用的快照不动（归 Tag 所有）。
5. **状态**：回到 `ACTOR_STATE_SUSPENDED`，`status.snapshots` 记录下次恢复所用的快照。

节点本地副本在 `--snapshot-detach-delay`（默认 30 分钟）到期后删除（删除前必要时先补传对象存储），或在该节点无空位时由 `ResumeActor` 触发分离；本地副本存在期间，同节点恢复直接读本地文件。

### 5.5 阶段四：回滚 `RevertActor` 与删除 `DeleteActor`

- **`RevertActor`**：适用于 `RUNNING`、`CRASHED` 或持有节点本地最新快照的 `SUSPENDED` Actor；终止活跃沙箱、丢弃节点本地检查点或半成品快照、保留最后一份已完成的外部快照，Actor 回到 `SUSPENDED`，下次恢复从该持久快照开始。
- **`DeleteActor`**：任意状态均可删除；工作流先终止 Worker 上的容器、卸载卷、释放 Worker 分配，再删记录，最后回收该 Actor 的内存 + 磁盘快照。

---

## 6. 快照与 Golden Snapshot

### 6.1 三档快照保真度（`snapshotConfig.preferredFidelity`）

每一档包含比它低的档：

| 级别 | 保留内容 | 恢复行为 |
|---|---|---|
| `VOLUMES` | 仅 `DurableDir` 持久卷 | 新进程冷启动，卷内容还在 |
| `ROOTFS` | `VOLUMES` + 各容器 rootfs 可写层自启动以来的改动 | 新进程冷启动，文件系统改动还在，内存状态丢失 |
| `MEMORY`（默认） | `ROOTFS` + 运行中的进程树与内存 | 热恢复，进程原地续跑 |

约束：

- `preferredFidelity` 是上限而非保证：系统不会打包超过该级别，某层无法捕获或代价过高时可能少打包；原地恢复（未挂起）的进程始终保留内存。
- `MEMORY` 与 `ROOTFS` 状态绑定 `ActorTemplate`（`actorTemplateUid`）；`MEMORY` 还绑定生成它的沙箱运行时版本（CPU 架构、CPU 特性、沙箱构建）。
- 挂起期间更换 Actor 的模板：保留 `VOLUMES` 数据，下次恢复冷启动容器。
- 没有匹配运行时版本且有空位的 Worker 时，降级为 `ROOTFS` 并在默认运行时下冷启动——因此即使模板设为 `MEMORY`，工作负载也必须能承受"从文件重新启动"。

### 6.2 Golden Snapshot 构建流程

1. 创建 `ActorTemplate` → 控制面数据库写入记录，status 为空。
2. 模板 reconciler（`ateapi` 内循环，默认每 20s resync，PostgreSQL 租约互斥）发现未完成的模板，创建一个临时 golden actor（名称为模板 UID，在模板所属 Atespace 内，无源快照）。
3. `ResumeActor` 让 golden actor 在真实 Worker 上**冷启动**（从模板 OCI 镜像）；若所有容器声明了 `wakeupProbe`，探针全部返回 200 即视为就绪，warmup 为 0，否则等待 20s。
4. 同步 `SuspendActor`：捕获快照并经对象存储插件上传。
5. `CreateTag` 把快照复制到 tag 前缀下；删除 golden actor 及其自身快照前缀；模板 `status.goldenSnapshotStatus.goldenTag` 记录该 tag。
6. 此后该模板新建的 Actor 在 `CreateActor` 时冻结一份对 golden tag 快照的借用引用（第 1 代，归 tag 所有，不拷贝数据），首次 `ResumeActor` 直接恢复它，跳过冷启动与 warmup。

可通过 `snapshotConfig.goldenSnapshotConfig.mode: DISABLED` 关闭。

### 6.3 快照存储

- 持久快照保存在对象存储（GCS 或 S3），经 `objectstore-plugin` 读写，使 Actor 状态跨节点、跨集群持久且可移植；对象布局包含 `manifest.json` 与 zstd 压缩产物。
- 两级存放：节点本地副本（`atelet` 所有，供同节点快速恢复，临时）→ 对象存储（持久，`PENDING`/`COMPLETED` 状态）。

---

## 7. 与本仓库实现（cloud-agent-platform）的对照（附录）

> 仅从本仓库视角列出映射与差异，供内部参考，不代表 Agent Substrate 官方口径。

| Agent Substrate 概念 | 本仓库对应 | 差异提示 |
|---|---|---|
| Actor（记录在 PG，按 atespace/name 寻址） | `actors` 表（`act_...`，与 session 1:1，按 tenant/session 寻址） | 本仓库 1 Session = 1 Actor，多 Actor 会话支持尚在扩展 |
| ActorTemplate（不可变，创建触发 Golden Snapshot） | `agents` + `SandboxTemplate` | golden snapshot 表已建，构建流程在 M4 尚未实现 |
| Worker / WorkerPool | `workers` 表 + `SandboxClaim`/`SandboxWarmPool`（native / holder 两类池） | 无"一个 Worker 并发多个 Actor"的容量调度，按 Pod 独占 |
| Atespace / AccessPolicy / EgressPolicy | `tenant_id` + K8s namespace + 现有认证/出站策略 | 无独立 Atespace 资源与 OpenFGA 授权模型 |
| Snapshot Fidelity（VOLUMES/ROOTFS/MEMORY） | `actors.fidelity`（volumes/rootfs/memory） | 语义一致 |
| Golden Snapshot / Tag | `golden_snapshots` 表、`agents.golden_snapshot_id` | Tag 的跨 Atespace 发布/借用机制未实现 |
| ate-api-server | `gateway`（2 副本）+ PG CAS 状态机 + leader reaper | 无独立工作流引擎与调度器；恢复决策在 `actor.Manager.ResumeActorForTurn` |
| atelet + ateworker | `ccs-runtime-agent` DaemonSet + Holder Pod / native Pod | 同样把沙箱运行时与物理 Pod 解耦 |
| atenet-router / atunnel / atenet-egress | gateway 直接提交 Turn 到 sandbox FQDN:8888；出站由 NetworkPolicy 限制 | 无请求拦截式自动唤醒与流量隧道、无凭证注入网关 |
| 对象存储插件（GCS/S3） | RustFS/S3，gateway 与 runtime-agent 各自 minio 客户端直连 | 无独立 objectstore-plugin 与凭据隔离 sidecar |
| 节点本地快照副本（异步挂起后保留） | 无（Decision #3 推迟本地缓存，直接 S3 流式恢复） | 本仓库目前没有节点本地快照副本，恢复延迟高于官方口径 |
| 同步/异步挂起、`--snapshot-upload-delay` / `--snapshot-detach-delay` | suspend 时同步上传；IdleTTL（默认 2m）控制 warm worker 保留 | 本仓库的 IdleTTL 类似"warm 保活"，但无本地上传前缓存窗口 |
| RevertActor / DeleteActor | `POST /v1/sessions/{id}/fork`、session 删除、`ReapSnapshots` GC（keep=1、10Gi 水位） | 无显式回滚到上一快照的 API |
| 自动挂起由应用决定 | 网关 `AfterTurn` 按 IdleTTL 自动决定 idle/suspend | 本仓库是控制面自动挂起 |

---

## 8. 参考链接

- Agent Substrate Architecture：https://ate.dev/docs/concepts/architecture
- Agent Substrate Glossary：https://ate.dev/docs/reference/glossary
- Resource Model：https://ate.dev/docs/reference/resource-model
- 开源仓库：https://github.com/agent-substrate/substrate
- GKE 文档《Agent Substrate on GKE 简介》：https://docs.cloud.google.com/kubernetes-engine/ai-ml/about-agent-substrate
- Google Cloud 博客《Powering open infrastructure for autonomous agents》（Agent Substrate 1.0 / 捐赠 CNCF）：https://cloud.google.com/blog/products/containers-kubernetes/open-infrastructure-for-autonomous-agents-comes-to-cncf
- Google Cloud 博客《1M sandboxes in under 28 seconds: Scaling Agent Substrate on GKE for RL》：https://cloud.google.com/blog/topics/ai-infrastructure/scaling-agent-substrate-on-gke-1m-rl-sandboxes-in-28s
