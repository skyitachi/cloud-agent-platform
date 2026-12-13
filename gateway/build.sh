#!/usr/bin/env bash
# Build the gateway, load it into the kind node, and roll the Deployment.
#
# CGO_ENABLED=0 matters: the runtime image is `scratch`, so a dynamically
# linked binary dies with "exec /gateway: no such file or directory" because
# there is no ld-linux in the image.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLUSTER="${CLUSTER:-agent-sandbox}"
NS="${NS:-default}"
TAG="${TAG:-v1}"
IMAGE="${IMAGE:-ccs-gateway:$TAG}"

echo "==> building static linux/amd64 binary"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
  go build -trimpath -ldflags='-s -w' -o "$HERE/gateway" "$HERE"

echo "==> building $IMAGE"
docker build -q -t "$IMAGE" "$HERE"

echo "==> importing into kind node ($CLUSTER)"
NODE=$(docker ps --format '{{.ID}} {{.Names}}' | awk -v c="$CLUSTER-control-plane" '$2 ~ c {print $1; exit}')
[ -n "$NODE" ] || { echo "kind node for cluster $CLUSTER not found" >&2; exit 1; }
tmp_tar=$(mktemp /tmp/ccs-gateway-XXXXXX.tar)
docker save "$IMAGE" -o "$tmp_tar"
docker exec -i "$NODE" ctr -n k8s.io images import --snapshotter=overlayfs - < "$tmp_tar" >/dev/null
rm -f "$tmp_tar"

echo "==> applying manifests"
sed "s|image: ccs-gateway:[^[:space:]]*|image: ${IMAGE}|" \
  "$HERE/k8s/gateway.yaml" | kubectl apply -f - >/dev/null
kubectl -n "$NS" rollout restart deploy/ccs-gateway >/dev/null
kubectl -n "$NS" rollout status deploy/ccs-gateway --timeout=120s
kubectl -n "$NS" get pods -l app=ccs-gateway
