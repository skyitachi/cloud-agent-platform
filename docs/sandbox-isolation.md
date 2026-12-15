# 沙箱隔离边界（runc vs Kata）

## 现状

本机 kind 开发集群使用 runc（共享宿主机内核），并关闭了容器内 bubblewrap
（`CCS_INNER_SANDBOX=off`），只适合开发/内部验证，**不是面向不可信多租户代码
的安全边界**。

模板已做的基础加固：

- 非 root（uid 1000）、`seccompProfile: RuntimeDefault`；
- `allowPrivilegeEscalation: false`、capabilities drop ALL；
- `automountServiceAccountToken: false`；
- NetworkPolicy 仅允许 DNS、gateway LLM/同步端口与受控公网出口；
- 每 Turn 用一个一次性 Pod，`/workspace` 与 `/agent-home` 为 emptyDir。

## 启用 Kata Containers（QEMU）

`k8s/deploy.sh` 已支持 `RUNTIME_CLASS`：

```bash
kubectl apply -f k8s/runtimeclass-kata-qemu.yaml
RUNTIME_CLASS=kata-qemu ./k8s/deploy.sh
```

前置条件（生产节点）：

1. 节点有 `/dev/kvm`（裸金属或开启嵌套虚拟化）；
2. 安装 Kata Containers（`containerd-shim-kata-v2`、guest kernel/initrd/rootfs）；
3. containerd 配置 runtime handler `kata-qemu`（默认 hypervisor `qemu`）；
4. 建议使用独立的沙箱节点池 + taint/toleration，不要和 gateway/数据库混部。

验证方法：

```bash
POD=$(kubectl -n default get pods -l agents.x-k8s.io/warm-pool-sandbox -o jsonpath='{.items[0].metadata.name}')
kubectl -n default exec "$POD" -- uname -a        # 应为 guest kernel，而不是宿主机内核
kubectl -n default exec "$POD" -- cat /proc/1/cgroup
kubectl -n default get pod "$POD" -o jsonpath='{.spec.runtimeClassName}'
```

## 端口/网络注意

- 如启用 Kata，`/workspace` 仍为 Pod 内 emptyDir，工作区通过 gateway 内部 HTTP
  hydrate/dehydrate，不依赖 virtio-fs 挂载宿主卷；这降低了 Kata 的存储兼容性风险。
- 确认 NetworkPolicy 下沙箱仍能访问 `ccs-gateway:8080/18080` 和 DNS。
- 生产环境应将公网 egress 收紧为受控代理白名单（当前模板保留了公网出口用于
  包安装/工具下载，需按租户策略审慎收紧）。
