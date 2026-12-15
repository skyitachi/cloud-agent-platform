# RustFS 对象存储

平台使用 **RustFS**（S3 兼容，Apache-2.0）作为持久化对象存储后端，替代 MinIO：

- Workspace CAS blobs 与 manifest：S3 前缀 `<prefix>/workspaces/...`
- Session checkpoint 快照：S3 前缀 `<prefix>/snapshots/...`

Gateway 通过通用 S3 协议访问，不依赖 MinIO 服务端；本地 PVC 后端仍保留用于开发/降级。

## 1. 部署 RustFS（Kubernetes）

```bash
kubectl -n default create secret generic ccs-rustfs \
  --from-literal=access-key='<rustfs-access-key>' \
  --from-literal=secret-key='<rustfs-secret-key>'

kubectl apply -f k8s/rustfs.yaml
kubectl -n default rollout status deploy/rustfs
```

本地 kind 节点没有官方镜像外网访问时，可用官方 release 二进制构建镜像并导入：

```bash
# 构建镜像 rustfs/rustfs:1.0.7 后
docker save rustfs/rustfs:1.0.7 -o /tmp/rustfs.tar
docker exec -i agent-sandbox-control-plane ctr -n k8s.io images import --snapshotter=overlayfs - < /tmp/rustfs.tar
```

服务地址：`http://rustfs.default.svc:9000`（S3 API）；默认关闭 Console（`RUSTFS_CONSOLE_ENABLE=false`）。

## 2. Gateway 切换到 RustFS

启动参数（或 `CCS_S3_*` 环境变量）：

```text
-workspace-backend=s3
-snapshot-backend=s3
-s3-endpoint=rustfs.default.svc:9000
-s3-bucket=cloud-agent
-s3-prefix=ccs
-s3-auto-create-bucket
```

`gateway/k8s/gateway.yaml` 已使用 Secret `ccs-rustfs` 注入 `ccs-s3-access-key` / `ccs-s3-secret-key`，
并将 workspace/snapshot 后端设为 S3，因此 Gateway 不再挂载本地 PVC，可水平扩展多副本。

## 3. 从本地 PVC 迁移已有数据

如果已有本地 `/snapshots` 与 `/snapshots/workspaces` 数据，可在升级前运行一次性迁移模式：

```bash
/app/gateway \
  -migrate-storage-to-s3 \
  -snapshot-dir=/snapshots \
  -workspace-dir=/snapshots/workspaces \
  -s3-endpoint=rustfs.default.svc:9000 \
  -s3-bucket=cloud-agent \
  -s3-prefix=ccs \
  -s3-auto-create-bucket
```

迁移会复制全部 snapshot 对象、CAS blob 与 manifest 到 RustFS，并把 PostgreSQL 中
`snapshots.s3_uri`、`workspace_snapshots.manifest_uri` 更新为 `s3://...` URI。
迁移完成后再以 S3 后端启动 Gateway；旧 PVC 可保留作回滚备份。
