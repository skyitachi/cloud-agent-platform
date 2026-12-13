# gateway — 业务服务器参考实现

Go 服务，把 Claude Code sandbox 当作"AI 执行单元"调用。业务状态、队列、超时、失败处理都在这层；
prompt、工具、模型凭证全在 sandbox 镜像里。所以**AI 侧改动不需要重新部署这个服务**。

## 契约

| 方向 | 接口 | 说明 |
|---|---|---|
| 业务 → gateway | `POST /v1/jobs` `{prompt, timeout_seconds}` | 202，返回 `job_id` |
| | `GET /v1/jobs/{id}` | 状态 + 完整输出 + 本次使用的 `build` |
| | `GET /v1/jobs/{id}/events` | SSE：`status` / `stdout` / `stderr` / `done` / `failed` / `canceled` |
| | `DELETE /v1/jobs/{id}` | 取消，立即释放 sandbox |
| gateway → sandbox | `POST /execute_stream` | NDJSON，逐块回吐 |
| gateway → 集群 | SandboxClaim 创建/删除 | claim = 从预热池借一个 pod |

## 生命周期

```
queued → claiming → running → done | failed | canceled
```

1. `CreateSandbox` 从 `claude-sandbox-pool` claim（实测 47–650ms）
2. `cat /opt/claude/build.txt` 记录本次用的是哪个 AI 构建
3. prompt 写入 `/workspace/.ccs-prompt.txt`，再 `claude-run "$(cat ...)"`
   —— 不做 shell 拼接，多行 prompt 和特殊字符都不可能注入
4. 读 NDJSON 流，边收边通过 SSE 推给业务侧
5. `Close` + `DeleteSandbox` 归还 pod；取消/超时/进程退出都有兜底

## 关键约束（实测）

- **NetworkPolicy 默认只放行 sandbox-router**。gateway 直连 `Status.ServiceFQDN` 会被丢 SYN，
  表现为 60s 超时而不是 connection refused。需要在模板里显式放行 gateway pod（见
  `../k8s/claude-sandbox-template.yaml`）。
- **自定义 NetworkPolicy 会整体替换默认规则**，而默认规则里包含 DNS 覆盖
  （`DNSPolicy=None` + `8.8.8.8/1.1.1.1`）。用了自定义规则就必须自己补 kube-dns 的 53 端口放行，
  否则域名解析静默失败。
- 模板必须 `service: true`，否则 `ServiceFQDN` 为空，SDK 的 `ConnectivityInClusterService` 无法工作。
- 预热池 `replicas` 决定的是**突发时不用等 Pod 启动**，不是并发上限。并发超过池子大小时，
  claim 会变慢（等新 Pod），`-max-concurrent` 应该小于等于池子规模。

## 运行

```bash
./build.sh              # 静态编译 + 导入 kind + 滚动 Deployment
kubectl -n default port-forward svc/ccs-gateway 18080:8080

curl -s -X POST localhost:18080/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"总结 /workspace 这个项目"}'

curl -N localhost:18080/v1/jobs/<id>/events
```

`job_id` 状态保存在内存里，重启即丢。生产替换点：`store` 换成数据库，
`sem` 换成真正的队列，SSE 用 pub/sub 从任意副本接续。
