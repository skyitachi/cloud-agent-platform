# fnOS 单机部署（k3s + Agent Sandbox）

> 状态：已在 fnOS 实机跑通 P0 全链路（mock 与真实 LLM）。
>
> 验证环境：fnOS / Debian 12、kernel `6.18.18.c1186-trim`、x86_64、16C/30G、
> `/dev/kvm` 可用、`/vol2` 为 btrfs（`trimacl`）。
>
> 本文配套脚本在 `deploy/fnos/`，全部可按顺序执行。

---

## 1. 架构

```text
浏览器 (http://<fnos-ip>:30080/)
      │  /            -> 内嵌聊天页
      │  /api/*       -> gateway 服务端注入 X-API-Key 后转发
      ▼
ccs-gateway  (Session API :8080 + SSE + 内置 LLM 代理 :18080)
      │ k8s API: SandboxClaim
      ▼
agent-sandbox-controller ──► SandboxWarmPool ──► sandbox Pod (:8888)
      │                                             │
      └── PostgreSQL（Session/Turn/Message/Event）   └── 每 Turn 双快照
```

Web 聊天页由 gateway 二进制内嵌（`gateway/web/`），和 API 同源；浏览器不需要
持有或填写 API Key。

- 隔离边界仍是 Pod（`runc`）；P0 计划里的 `kata-qemu` 可在 fnOS 的 KVM 上追加
  （见 `k8s/microvm/README.md`），本次未启用。
- 状态：PostgreSQL 为权威存储；实时流为单副本内存 Broker。
- 快照：P0 代码使用 gateway 本地目录（`/snapshots` emptyDir），gateway 重启会丢
  快照；生产应换 S3/PVC。

---

## 2. 前置条件

### fnOS

- 已开启 SSH，账号在 `docker` / `Administrators` 组，`sudo` 可用。
- x86_64；root 盘或数据盘预留至少 10GB（镜像约 1.5GB + 集群数据）。
- 端口 `6443`、`30080` 空闲；`80/443` 保留给 fnOS 自身（脚本禁用 traefik/ServiceLB）。
- 能访问 LLM 上游（例如 `https://api.deepseek.com`），用于真实 Turn。
- `/dev/kvm` 可选（本次未启用 kata）。

### 构建机（有外网、Docker、Go）

- Docker（构建/保存镜像）。
- Go 1.21+；`gateway/go.mod` 要求 Go 1.26，脚本用 `GOTOOLCHAIN=go1.26.0` 自动下载。
- 可访问 GitHub、`registry.k8s.io`、Docker Hub。

> fnOS 的 Docker Hub 拉取可能被限制，因此所有镜像在构建机打好后离线导入；
> k3s 自身的镜像由 airgap tar 提供。

---

## 3. 快速开始

### 3.1 构建离线产物（构建机）

```bash
./deploy/fnos/build-assets.sh
# 默认输出 /tmp/fnos-deploy-dist（可用 DIST_DIR=... 覆盖）
```

产物：

```text
k3s
k3s-airgap-images-amd64.tar.zst
install.sh
agent-sandbox.yaml
images/{sandbox,gateway,controller,postgres}.tar
manifests/{sandbox-template,warmpool,postgres,gateway,gateway-nodeport}.yaml
manifests/{0001_init,0002_orgs,0004_workspaces,0002_seed,0003_identity_codes,0005_session_members,0006_native_resume,0007_user_api_keys,0008_skills,0009_usage_audit}.sql
TAG  K3S_VERSION  AGENT_SANDBOX_VERSION
```

### 3.2 传到 fnOS

```bash
rsync -av /tmp/fnos-deploy-dist/ fnos:~/fnos-deploy/
```

脚本会随产物一起复制（`build-assets.sh` 会把 `deploy/fnos/*.sh` 放进 `DIST`）。

### 3.3 安装 k3s（fnOS）

```bash
ssh fnos
cd ~/fnos-deploy
sudo ./install-k3s.sh
```

脚本会：

1. 加载 `br_netfilter` 并写入 sysctl 持久化；
2. 生成 `/etc/resolv.conf.k3s`（默认网关 + `223.5.5.5`），供 Pod 使用；
3. 按 trimacl 规则创建数据目录（见第 4 节）；
4. 安装并启动 k3s，禁用 traefik/servicelb；
5. 等节点 Ready + CoreDNS Ready；
6. 把 kubeconfig 写到 `~/.kube/config`。

可覆盖的环境变量：`DATA_DIR`、`NODE_IP`、`FLANNEL_IFACE`、`DNS_SERVERS`、`NODE_NAME`。

### 3.4 部署平台（fnOS）

真实模型：

```bash
cd ~/fnos-deploy
HARNESS=claude-agent-sdk \
ANTHROPIC_AUTH_TOKEN='<upstream bearer token>' \
./deploy-platform.sh
```

无凭据冒烟（mock harness，不会调用 LLM）：

```bash
HARNESS=mock ./deploy-platform.sh
```

脚本会导入镜像、生成/复用 Secret、创建 DB 初始化 ConfigMap、安装
agent-sandbox 控制器、PostgreSQL、WarmPool、gateway 和 NodePort，最后把
API Key 写入 `~/fnos-deploy/credentials.env`（权限 600）。

### 3.5 使用 Web 聊天页

浏览器打开：

```text
http://<fnos-ip>:30080/
```

- 页面、JS、CSS 都由 gateway 内嵌提供，无需额外容器或静态服务器。
- 浏览器请求 `/api/v1/sessions/...`，gateway 在服务端注入 `X-API-Key` 后转发到
  真正的 Session API；因此浏览器里不出现 Key，EventSource 也能直接工作。
- 页面支持：新建会话、历史恢复（localStorage + PostgreSQL）、流式文本、
  折叠的思考过程、工具调用状态。
- 直接访问 `/v1/sessions/...` 仍然要求 API Key（浏览器走的是 `/api/*`）。

> 演示环境下，能访问 30080 的人都能聊天（Key 由服务端注入）。生产必须在
> Web 层加登录/SSO，并限制网络暴露。

### 3.6 验证

```bash
./verify.sh
# 输出示例：
# user      | 只回复两个字：收到
# assistant | 收到
```

`verify.sh` 会读取 `credentials.env`；也可显式传
`BASE_URL=http://<fnos-ip>:30080 CCS_API_KEY=... ./verify.sh`。

Web UI 的等价 curl 检查：

```bash
curl -s http://<fnos-ip>:30080/ | head          # 页面
curl -s -X POST http://<fnos-ip>:30080/api/v1/sessions \
  -H 'Content-Type: application/json' \
  -d '{"agent_id":"agent_dev","title":"web"}'    # 无需 Key
```

### 3.7 清理

```bash
sudo ./uninstall.sh --yes
```

会执行 `k3s-uninstall.sh`、删除 `DATA_DIR` 和 fnOS 专属配置；
`~/.kube/config`、`~/fnos-deploy` 保留。

---

## 4. fnOS 特有行为与处理

### 4.1 `trimacl` 的目录 ACL 继承（最关键）

`/vol2`、`/vol1` 等 btrfs 卷以 `trimacl` 挂载（fnOS 的 `trimafs2`/ACL 层）。实测：

| 目录创建方式 | 目录权限 | `system.trim_acl` xattr | 子项 `mkdir(0700)` / `open(0644)` |
|---|---|---|---|
| `mkdir /vol2/x` | `000` | 无 | `000` |
| `mkdir -m 755 /vol2/x` | `755` | 有 | `755` |
| `mkdir /vol2/x && chmod 755 x` | `755` | 有 | `755` |
| `mkdir -m 700 /vol2/x` | `700` | 有 | `700` |
| ext4（`/root`） | `755` | — | 按传入 mode |

规则：**权限从最近的、带 `system.trim_acl` 的父目录继承，`open/mkdir` 传入的
mode 会被目录 ACL 覆盖。** 普通 `mkdir` 不写 xattr，目录表现为 `000`，下面
所有内容都继承 `000`。

k3s 的 `pkg/untar/untar.go` 用 `os.OpenFile(..., mode)` 解压，之后不再 `chmod`；
因此如果数据目录是普通 `mkdir` 创建的，`k3s-server`、`runc`、`containerd`
都会是 `000`，无法执行（`exec: "k3s-server": executable file not found`）。

`install-k3s.sh` 的处理：

```bash
# 数据根目录：显式 mode → 写入 trim_acl，k3s 解压出的文件继承 700（root 可执行）
mkdir -m 700 -p /vol2/rancher/k3s

# containerd 为每个 Pod 生成的 resolv.conf 在这里。CoreDNS（UID 65532）、
# gateway（UID 65534）以非 root 运行，必须能读到；子目录继承这里的 ACL。
mkdir -p /vol2/rancher/k3s/agent/containerd/io.containerd.grpc.v1.cri/sandboxes
chmod 755 /vol2/rancher/k3s/agent/containerd/io.containerd.grpc.v1.cri/sandboxes
```

验证：

```bash
getfattr -d -m - /vol2/rancher/k3s        # 应有 system.trim_acl
find /vol2/rancher/k3s/agent/containerd -name resolv.conf -printf '%m %p\n'
# 期望 755（至少 644）
```

> 如果改用其他 trimacl 卷作为 `DATA_DIR`，脚本同样会处理；不要手工 `mkdir -p`
> 之后直接启动 k3s。

### 4.2 Tailscale 接管 `/etc/resolv.conf`

fnOS 上 Tailscale 会把 `/etc/resolv.conf` 写成 `nameserver 100.100.100.100`，
Pod 内不可达，CoreDNS 会报：

```text
plugin/forward: failed to resolve "/etc/resolv.conf": lookup /etc/resolv.conf.: no such host
```

脚本写入 `/etc/resolv.conf.k3s` 并通过 k3s 参数 `--resolv-conf` 指定：

```text
nameserver <默认网关>
nameserver 223.5.5.5
options ndots:5
```

可用 `DNS_SERVERS="192.168.0.1 223.5.5.5"` 覆盖。

> k3s 重装/升级会重新生成 systemd unit，需要重新确认 `--resolv-conf` 参数。

### 4.3 Docker Hub 拉取受限

fnOS 上 `docker pull` 可能超时。部署流程不依赖 fnOS 的 registry：

1. 构建机 `docker save` 成 tar；
2. 传到 fnOS；
3. `sudo k3s ctr images import`。

k3s 自身的镜像（pause、CoreDNS 等）来自 `k3s-airgap-images-amd64.tar.zst`，
放在 `$DATA_DIR/agent/images/`，首次启动自动导入。

### 4.4 `br_netfilter`

fnOS 内核模块存在但默认未加载。脚本加载并持久化：

```text
/etc/modules-load.d/k3s.conf
/etc/sysctl.d/90-k3s.conf
```

### 4.5 端口

fnOS 已占用 `80/443`，因此 k3s 禁用 traefik 和 ServiceLB；gateway 通过
NodePort `30080` 暴露。

---

## 5. 配置参考

### `build-assets.sh`

| 变量 | 默认 | 说明 |
|---|---|---|
| `DIST_DIR` | `/tmp/fnos-deploy-dist` | 产物目录 |
| `TAG` | `fnos-<UTC 时间戳>` | 沙箱/gateway 镜像 tag |
| `K3S_VERSION` | `v1.37.3+k3s1` | k3s 版本 |
| `AGENT_SANDBOX_VERSION` | `v1.0.13` | Agent Sandbox 版本 |
| `GOTOOLCHAIN` | `go1.26.0` | 构建 gateway 的 Go 工具链 |

### `install-k3s.sh`

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATA_DIR` | `/vol2/rancher/k3s` | k3s 数据目录（trimacl 卷时自动处理 ACL） |
| `NODE_IP` | 默认路由源地址 | `--node-ip` / `--advertise-address` |
| `FLANNEL_IFACE` | 默认路由网卡 | `--flannel-iface` |
| `DNS_SERVERS` | 默认网关 + `223.5.5.5` | Pod 的 resolv.conf 上游 |
| `NODE_NAME` | `hostname -s` | 节点名 |

### `deploy-platform.sh`

| 变量 | 默认 | 说明 |
|---|---|---|
| `TAG` | `$ASSET_DIR/TAG` | 镜像 tag |
| `HARNESS` | `claude-agent-sdk` | `claude-agent-sdk` 或 `mock` |
| `ANTHROPIC_AUTH_TOKEN` | 空 | 真实 harness 必填；会写入 Secret |
| `LLM_BASE_URL` | `https://api.deepseek.com/anthropic` | Anthropic 兼容上游 |
| `LLM_MODEL` | `deepseek-flash` | 传给 runtime 的模型名 |
| `CCS_API_KEY` | 自动生成/复用 | Session API 的静态 Key |
| `DB_PASSWORD` | 复用已有 Secret/自动生成 | Postgres 密码 |
| `CCS_LLM_TOKEN_SECRET` | 自动生成/复用 | 每 Turn LLM Token 签名密钥 |

---

## 6. 实测结果

### mock（无 LLM 凭据）

```text
turn 1: assistant | mock response; workspace_before=""; home_before=""
turn 2: assistant | mock response; workspace_before="turn turn_709d3643c1511a39\n";
                     home_before="turn turn_709d3643c1511a39\n"
```

第 2 轮在**另一个 Pod**（`claude-sandbox-pool-8wdl9`）上执行，从快照恢复出了第
1 轮的 `/workspace` 与 `/agent-home` marker，验证了双快照跨 Pod 持久化。

### 真实 LLM

```text
user      | 只回复两个字：收到
assistant | 收到
turn.completed usage={"input_tokens":11456,"output_tokens":2}
```

gateway 日志：

```text
[sandbox] turn ... claimed sandbox=claude-sandbox-pool-dhtd7 pod=...
[llmproxy] POST /v1/messages -> 200
```

证明沙箱只拿到 per-turn token，真实上游 Key 留在控制面。

### Web 聊天页

在 Orca 浏览器中实际打开 `http://192.168.0.112:30080/`，输入
`只回复两个字：收到`，页面显示用户气泡和 assistant 的 `收到`，状态回到
`就绪`。同一套页面通过 `/api/*` 调用 Session API，浏览器未持有 API Key。

---

## 7. 故障排查

| 现象 | 原因 / 处理 |
|---|---|
| k3s 起不来：`exec: "k3s-server": executable file not found` | trimacl 数据目录是 `000`。确认 `DATA_DIR` 是 `mkdir -m 700`（或 `chmod` 过）创建的；临时修复 `chmod -R 755 $DATA_DIR/data` 后重启 k3s |
| CoreDNS CrashLoopBackOff，日志 `failed to resolve "/etc/resolv.conf"` | sandbox `resolv.conf` 是 `700`。`%m` 确认；`chmod 755 .../sandboxes` 并删除 coredns Pod 重建 |
| gateway CrashLoopBackOff：`lookup ccs-postgres... on [::1]:53: connection refused` | 同上：非 root 读不到 `/etc/resolv.conf`。修 sandboxes ACL |
| `InvalidDiskCapacity invalid capacity 0 on image filesystem` | 自定义 data-dir 下的 kubelet 警告，节点仍 Ready，可忽略 |
| agent-sandbox 控制器日志 `NetworkPolicy ... already exists` | 控制器启动时的上游 reconcile 噪声；确认 Sandbox/Pod Ready 即可 |
| 镜像 `ErrImagePull` | 用 `sudo k3s ctr images import` 导入 tar；确认 `imagePullPolicy: IfNotPresent` |
| turn 失败（LLM 401/404） | 检查 `ANTHROPIC_AUTH_TOKEN`、`LLM_BASE_URL`、`LLM_MODEL`；`kubectl logs deploy/ccs-gateway | grep llmproxy`；从 fnOS `curl -I https://api.deepseek.com/anthropic` 确认连通 |
| PVC 一直 Pending | local-path 是 `WaitForFirstConsumer`，等 Pod 调度后自动绑定；`kubectl get pvc` 查看 Provisioning 事件 |
| NodePort 访问不通 | fnOS 防火墙/监听检查 `ss -ltn | grep 30080`；临时可用 `kubectl port-forward svc/ccs-gateway 8080:8080` |

---

## 8. 安全与生产化

- 当前为单节点、gateway 单副本；P0 的内存 Broker 不支持跨副本 SSE 续传。
- 快照落在 gateway 的 PVC `ccs-gateway-snapshots`（2Gi RWO，`Recreate`）；生产可替换为 S3/对象存储。
- `kata-qemu` 未启用；fnOS 有 `/dev/kvm`，可按 `k8s/microvm/README.md` 追加。
- NodePort 无 TLS；静态 API Key 和演示 Secret 不适合生产。
- 生产前至少：换真实 Secret/证书、限制 NetworkPolicy、移除
  `CCS_ENABLE_MOCK_HARNESS`、加 LLM 预算/审计、快照对象存储化。
- `DATA_DIR` 内含 k3s token/证书，保持 `700` ACL，不要放宽到 world-readable。
- Web 页面的 `/api/*` 由服务端注入 Key，等于把 Session API 暴露给能访问
  NodePort 的所有人；生产必须在 Web 层加认证，并限制 30080 的来源。
- Web UI 代理依赖 `CCS_API_KEY` 环境变量；如果改用 `CCS_API_KEYS` JSON，
  需要相应调整 `gateway/webui.go` 的注入逻辑。

---

## 9. 已知限制

- k3s systemd unit 的 `--resolv-conf` 在重装/升级后需要重新确认。
- trimacl 卷上任何顶层目录都必须显式 `mkdir -m` / `chmod`，否则子项继承 `000`。
- 单节点无高可用；NodePort 直接暴露在局域网。
