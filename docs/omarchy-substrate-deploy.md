# 在 Omarchy 上部署 Google Agent Substrate

> 记录时间：2026-12-28 · 目标主机：`omarchy`（Tailscale `100.101.71.111`，Omarchy / Arch Linux，x86_64，12C / 31GiB，`/dev/kvm` 可用）

## 1. 结果概览

| 项 | 值 |
|---|---|
| Substrate 版本 | `v1.1.0`，源码在 `~/lab/substrate` |
| 集群 | kind 集群 `substrate`，kubeconfig context `kind-substrate`（原有 `agent-sandbox` 集群未动） |
| 本地镜像仓库 | `kind-registry`，`127.0.0.1:5001` |
| 控制面 | `ate-system`：ate-api-server ×2、ate-controller、ate-idp-server ×2、atelet、atenet-router、atenet-egress、k8s-credential-provider、postgres-0、rustfs（全部 Running） |
| 沙箱类 | `gvisor` + `microvm`（Kata + Cloud Hypervisor；Docker 可见 `/dev/kvm`，已挂进 kind 节点） |
| 快照存储 | 集群内 RustFS，bucket `ate-snapshots` |
| 遥测 | `otel-system`（Prometheus / OTel Collector / Jaeger） |
| 示例 | `ate-demo-counter` 命名空间：`counter` Deployment 3/3，WorkerPool `counter` 3/3；actor `my-counter-1` |

验证：连续 3 次 `POST /` 计数器递增到 3；`kubectl ate suspend actor` 后状态 `ACTOR_STATE_SUSPENDED`，再次请求自动恢复（约 0.13s）且三个计数器保留为 4。

## 2. 安装的工具（全部用户态，无需 sudo）

| 工具 | 位置 | 说明 |
|---|---|---|
| Go 1.27.5 | `~/.local/go`，软链 `~/.local/bin/go`、`gofmt` | 从阿里云镜像下载（go.dev 直连约 200KB/s，阿里云约 7MB/s） |
| kubectl v1.37.2 | `~/.local/bin/kubectl` | `dl.k8s.io` 官方二进制 |
| kubectl-ate | `~/.local/bin/kubectl-ate` | `go install ./cmd/kubectl-ate` |
| kind | `~/.local/bin/kind`（v0.33.0，主机原有） | 仓库 `hack/kind.sh` 也会用 go 运行固定版本 |

`~/.local/bin` 已在交互式 shell 的 `PATH` 中，直接 `kubectl ate ...` 即可。

## 3. 复现步骤

```bash
# 1. 克隆（必须真 clone，安装器依赖 git rev-parse；直连 GitHub 偶发 TLS EOF，重试或加 -c http.version=HTTP/1.1）
git clone --branch v1.1.0 --depth 1 https://github.com/agent-substrate/substrate.git ~/lab/substrate
cd ~/lab/substrate

# 2. 创建 kind 集群 + 本地 registry（KIND_CLUSTER_NAME 必须设，否则会去删默认的 kind 集群）
export KIND_CLUSTER_NAME=substrate
./hack/create-kind-cluster.sh

# 3. 安装控制面（每个新 shell 都要带上这些环境变量）
export ATE_INSTALL_KIND=true KIND_CLUSTER_NAME=substrate
export GOPROXY=https://goproxy.cn,direct GOTOOLCHAIN=local
go run ./cmd/ate-setup deploy ate-system \
  --credential-provider='{"name":"k8s.io"}' \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/ate-system/sa/atenet-client \
  --rollout-timeout=10m

# 4. 安装 CLI 与 counter 示例
go install ./cmd/kubectl-ate && ln -sf ~/go/bin/kubectl-ate ~/.local/bin/kubectl-ate
go run ./cmd/ate-setup deploy demo counter

# 5. 创建 actor 并通过 proxy 访问
kubectl ate create actor my-counter-1 -a ate-demo-counter --template counter
kubectl ate proxy actor my-counter-1 -a ate-demo-counter --address 0.0.0.0   # 监听所有网卡 :8000（默认仅 127.0.0.1）
curl -X POST http://100.101.71.111:8000/   # 其他机器经 Tailscale 访问
```

注意：`kubectl` 插件参数要写在插件名之后，`kubectl ate --context kind-substrate ...`；当前 context 已被 kind 切到 `kind-substrate`。

## 4. 常用操作

```bash
kubectl --context kind-substrate get pods -n ate-system
kubectl ate get actors -a ate-demo-counter
kubectl ate suspend actor my-counter-1 -a ate-demo-counter
kubectl ate resume  actor my-counter-1 -a ate-demo-counter
kubectl ate logs ...            # 见 kubectl ate --help
```

## 5. claude-code-multiplex（web agent 演示）

3 个 Claude Code agent（luna/mars/orion）共享 2 个 gVisor Worker Pod，带一个网页仪表盘驱动任务并自动 suspend/resume。

**适配 DeepSeek**：Omarchy 的 `~/.claude/settings.json` 配的是 DeepSeek 的 Anthropic 兼容端点，所以对 `~/lab/substrate` 做了两处本地修改（`git diff` 可见）：

- `demos/claude-code-multiplex/workload/Dockerfile`：基础镜像改用已缓存的 `node:22-bookworm-slim`、npm 走 npmmirror，并写入 `ANTHROPIC_BASE_URL=https://api.deepseek.com/anthropic`、`ANTHROPIC_MODEL=deepseek-flash` 等模型变量。
- `cmd/ate-setup/internal/demos/claudemultiplex/claudemultiplex.go`：egress 放行域名从 `api.anthropic.com` 改为 `api.deepseek.com`。

**部署**：

```bash
cd ~/lab/substrate
export PATH=$HOME/.local/bin:$HOME/.local/go/bin:$HOME/go/bin:$PATH
export GOPROXY=https://goproxy.cn,direct GOTOOLCHAIN=local
export KIND_CLUSTER_NAME=substrate ATE_INSTALL_KIND=true
TOKEN=$(python3 -c 'import json,os;print(json.load(open(os.path.expanduser("~/.claude/settings.json")))["env"]["ANTHROPIC_AUTH_TOKEN"])')
ANTHROPIC_API_KEY="$TOKEN" go run ./cmd/ate-setup deploy demo claude-code-multiplex
```

部署内容：`claude-multiplex-demo` namespace + 2 副本 WorkerPool、3 个 ActorTemplate（各带 golden snapshot）、3 个初始 SUSPENDED 的 actor，以及只允许 `api.deepseek.com:443` 的 egress 策略。

**启动网页仪表盘**（必须在 `ui/` 目录下启动，否则 `index.html` 404）：

```bash
cd ~/lab/substrate/demos/claude-code-multiplex/ui
PORT=8091 DEMO_NAMESPACE=claude-multiplex-demo ~/.local/bin/claude-multiplex-ui
# 浏览器打开 http://100.101.71.111:8091/ ，点 "Give a task"
```

注意 8090 端口已被本机 loopforge/agentflow 容器占用，所以用 8091。

**卸载**：`go run ./cmd/ate-setup delete demo claude-code-multiplex`。

## 6. Web Agent（类 cloud-agent-platform Web 端的聊天页）

源码在 `deploy/omarchy-web-agent/`（同步到 Omarchy 的 `~/lab/web-agent-chat/`）。整个 Web 应用（聊天页 + Node 服务 + Claude Code CLI）打包成镜像，作为 **Actor** 运行在 gVisor Worker 里，`kubectl ate proxy` 暴露到 `0.0.0.0:8095`。

- `server.mjs`：监听 `:80`，提供静态页 + `/healthz` + `/api/sessions*`；每次发消息 spawn `claude --print`（带历史上下文），请求串行排队；会话内存保存并镜像到 `/data/sessions.json`（durable volume）。
- `public/`：仿 cloud-agent-platform Web 端的聊天界面（品牌侧栏、新对话、会话列表、消息气泡、Markdown 渲染、深色/浅色主题、移动端抽屉）。
- `k8s/template.yaml`：ActorTemplate `web-agent-chat`，`wakeupProbe=/healthz:80`，`preferredFidelity=MEMORY`（挂起保存进程内存，会话不丢）。
- `k8s/pool.yaml`：namespace `web-agent-demo` + 1 副本 gVisor WorkerPool `web-agent-pool`。
- `k8s/egress.yaml`：仅放行 `api.deepseek.com:443`（TLS passthrough）。
- `deploy.sh`：构建推送镜像（digest pin）→ apply namespace/WorkerPool → 创建 atespace → 创建 ActorTemplate 并等 golden snapshot → 创建 actor `chat-1` + egress 策略。

**部署与访问**：

```bash
ssh skyitachi@100.101.71.111
cd ~/lab/web-agent-chat && ./deploy.sh
# 另开一个终端（或 ./deploy.sh --serve 一步到位）
kubectl ate --context kind-substrate proxy actor chat-1 -a web-agent-demo 8095:80 --address 0.0.0.0
# 浏览器打开 http://100.101.71.111:8095/
```

**验证**：`POST /api/sessions/{id}/messages` 返回 DeepSeek 回复（约 1.5s）；`kubectl ate suspend actor chat-1 -a web-agent-demo` 后再次请求约 0.2s 自动恢复，会话与历史仍在；多轮对话能正确引用上一轮问题。

**注意**：`deploy.sh` 会重建同名 ActorTemplate（模板不可变），重建前需先删除旧 actor `chat-1`；模型 key 来自 `~/.claude/settings.json` 的 `ANTHROPIC_AUTH_TOKEN`，也可用 `ANTHROPIC_API_KEY` 覆盖。

## 7. 卸载

```bash
cd ~/lab/substrate
KIND_CLUSTER_NAME=substrate ./hack/delete-kind-cluster.sh
```

## 8. 在 Omarchy 上踩到的坑

1. **Docker Hub 直连慢**：首次 `registry:3` 拉取超时一次（重试成功）；`deploy ate-system` 里 postgres rollout 542s，atenet 的 `rust:bookworm` builder 镜像约 11 分钟（约 150KB/s），整次安装耗时 **1 小时 7 分**。`/etc/docker/daemon.json` 为空且需 sudo，未配置 registry mirror / 代理；后续重装建议先给 Docker daemon 配镜像源或代理。
2. **sudo 需要密码**：本机未配置免密 sudo，所以 Go/kubectl 都装到 `~/.local`，没有用 pacman。
3. **网络代理**：机器有本地代理（Chrome 走 `127.0.0.1:7890`），但 Docker daemon 未走代理；GitHub 克隆偶发 `SSL routines::unexpected eof`，重试即可。Go 模块用 `GOPROXY=https://goproxy.cn,direct`。
4. **kind 集群名**：`create-kind-cluster.sh` 默认名 `kind`，且会先删同名集群；务必 `KIND_CLUSTER_NAME=substrate`，避免碰到已有的 `agent-sandbox` 集群。
5. **邻居表告警**：`net.ipv4.neigh.default.gc_thresh3=1024`，超过约 1000 个沙箱需要 root 调大（`gc_thresh1/2/3 = 4096/16384/32768`）。
6. **资源**：31GiB 内存安装后仍约 13GiB available，磁盘充足；kind 单节点同时承载控制面、PG、RustFS、Envoy、OTel/Jaeger。
