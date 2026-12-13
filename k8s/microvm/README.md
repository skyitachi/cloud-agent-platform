# microVM 节点池：Kata Containers + QEMU

P0b 的隔离边界是 **Kata Containers + QEMU**（`runtimeClassName: kata-qemu`）。
kind 默认不支持 microVM，以下步骤需要在真实 KVM 集群（裸金属或支持嵌套虚拟化的节点）执行。

## 1. 节点要求

- CPU 支持硬件虚拟化（`vmx` / `svm`），且节点上存在 `/dev/kvm`；
- 内核加载 `kvm`、`kvm_intel` 或 `kvm_amd`；
- 节点安装 Kata Containers + QEMU；
- containerd 配置中有 `kata-qemu` runtime，例如：

```toml
[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.kata-qemu]
  runtime_type = "io.containerd.kata-qemu.v2"
```

具体 `runtime_type` 以 Kata 安装版本为准（v2 或 v1），并用 `crictl info` 确认。

## 2. 标记节点池

```bash
kubectl label node <kvm-node> sandbox.microvm=true
# 可选：独占节点池
kubectl taint node <kvm-node> sandbox.microvm=true:NoSchedule
```

## 3. 创建 RuntimeClass

```bash
kubectl apply -f k8s/microvm/runtimeclass-kata-qemu.yaml
kubectl get runtimeclass kata-qemu
```

`runtimeclass-kata-qemu.yaml` 里的 `handler` 必须与 containerd 的 runtime 名称一致；
`scheduling.nodeSelector` 会把使用该 RuntimeClass 的 Pod 固定到 `sandbox.microvm=true` 节点。

## 4. 冒烟验证

```bash
./k8s/microvm/validate-kata-qemu.sh
```

脚本会：

1. 检查 `kata-qemu` RuntimeClass 是否存在；
2. 列出带 `sandbox.microvm=true` 的节点；
3. 创建一个 `runtimeClassName: kata-qemu` 的 busybox Pod；
4. 输出 Pod 内的 `uname -a` / `/proc/version`（应与宿主机内核不同，证明运行在 microVM 中）；
5. 清理 Pod。

## 5. 与 SandboxTemplate 的衔接

P0b 会把 `k8s/claude-sandbox-template.yaml` 的 `podTemplate.spec` 加上：

```yaml
runtimeClassName: kata-qemu
```

并在本地 kind 联调时通过 `RUNTIME_CLASS` 开关降级为 runc（B4）。

## 6. 验收指标

- `kata-qemu` WarmPool Claim 在秒级完成；
- 每个 Pod 的 guest 内存开销在 120–200MiB 预算内；
- `emptyDir` 与 `virtio-fs` 挂载正常；
- 沙箱内 `uname -a` 显示 guest 内核，而非宿主机内核。
