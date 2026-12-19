#!/usr/bin/env bash
# Build every artifact needed to deploy the platform on fnOS.
#
# Runs on a machine with:
#   - internet access
#   - Docker
#   - Go (1.21+; GOTOOLCHAIN downloads the 1.26 toolchain required by go.mod)
#
# Output ($DIST, default /tmp/fnos-deploy-dist):
#   k3s, k3s-airgap-images-amd64.tar.zst, install.sh, agent-sandbox.yaml
#   images/{sandbox,gateway,controller,postgres,rustfs}.tar
#   manifests/  (copies of the repo manifests, plus the DB seed and NodePort)
#   TAG, K3S_VERSION, AGENT_SANDBOX_VERSION
#
# Copy $DIST to fnOS and run install-k3s.sh / deploy-platform.sh there.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"

DIST="${DIST_DIR:-/tmp/fnos-deploy-dist}"
TAG="${TAG:-fnos-$(date -u +%Y%m%d%H%M%S)}"
K3S_VERSION="${K3S_VERSION:-v1.37.3+k3s1}"
AGENT_SANDBOX_VERSION="${AGENT_SANDBOX_VERSION:-v1.0.13}"

K3S_BASE="https://github.com/k3s-io/k3s/releases/download/${K3S_VERSION//+/%2B}"
AS_BASE="https://github.com/kubernetes-sigs/agent-sandbox/releases/download/${AGENT_SANDBOX_VERSION}"

mkdir -p "$DIST/images" "$DIST/manifests"

download() {
  local url="$1" out="$2"
  if [ -s "$out" ]; then
    echo "==> reusing $(basename "$out")"
    return
  fi
  echo "==> downloading $(basename "$out")"
  curl -fL --retry 3 --connect-timeout 15 -o "$out" "$url"
}

if [ "${SKIP_K3S_DOWNLOAD:-0}" != "1" ]; then
  download "$K3S_BASE/k3s" "$DIST/k3s"
  download "$K3S_BASE/k3s-airgap-images-amd64.tar.zst" "$DIST/k3s-airgap-images-amd64.tar.zst"
  download "https://get.k3s.io" "$DIST/install.sh"
  download "$AS_BASE/sandbox-with-extensions.yaml" "$DIST/agent-sandbox.yaml"
  chmod +x "$DIST/k3s" "$DIST/install.sh"
else
  echo "==> SKIP_K3S_DOWNLOAD=1: reusing existing $DIST/k3s + agent-sandbox.yaml"
fi

echo "==> copying manifests and scripts"
cp "$HERE"/*.sh "$DIST/"
cp "$ROOT/k8s/claude-sandbox-template.yaml" "$DIST/manifests/sandbox-template.yaml"
cp "$ROOT/k8s/claude-sandbox-warmpool.yaml" "$DIST/manifests/warmpool.yaml"
cp "$ROOT/k8s/ccs-postgres.yaml" "$DIST/manifests/postgres.yaml"
cp "$ROOT/k8s/rustfs.yaml" "$DIST/manifests/rustfs.yaml"
cp "$ROOT/gateway/k8s/gateway.yaml" "$DIST/manifests/gateway.yaml"
cp "$ROOT/gateway/store/migrations/0001_init.sql" "$DIST/manifests/0001_init.sql"
cp "$ROOT/gateway/store/migrations/0002_orgs.sql" "$DIST/manifests/0002_orgs.sql"
cp "$ROOT/gateway/store/migrations/0003_identity_codes.sql" "$DIST/manifests/0003_identity_codes.sql"
cp "$ROOT/gateway/store/migrations/0004_workspaces.sql" "$DIST/manifests/0004_workspaces.sql"
cp "$ROOT/gateway/store/migrations/0005_session_members.sql" "$DIST/manifests/0005_session_members.sql"
cp "$ROOT/gateway/store/migrations/0006_native_resume.sql" "$DIST/manifests/0006_native_resume.sql"
cp "$ROOT/gateway/store/migrations/0007_user_api_keys.sql" "$DIST/manifests/0007_user_api_keys.sql"
cp "$ROOT/gateway/store/migrations/0008_skills.sql" "$DIST/manifests/0008_skills.sql"
cp "$ROOT/gateway/store/migrations/0009_usage_audit.sql" "$DIST/manifests/0009_usage_audit.sql"
cp "$ROOT/gateway/store/migrations/0010_queue_indexes.sql" "$DIST/manifests/0010_queue_indexes.sql"
cp "$HERE/manifests/0002_seed.sql" "$DIST/manifests/0002_seed.sql"
cp "$HERE/manifests/gateway-nodeport.yaml" "$DIST/manifests/gateway-nodeport.yaml"

echo "==> building sandbox image"
docker build -t "claude-code-sandbox:$TAG" --build-arg "BUILD_TAG=$TAG" "$ROOT"

echo "==> building gateway image"
(
  cd "$ROOT/gateway"
  GOTOOLCHAIN="${GOTOOLCHAIN:-go1.26.0}" CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags='-s -w' -o gateway .
)
docker build -t "ccs-gateway:$TAG" "$ROOT/gateway"

echo "==> ensuring controller + postgres images"
for img in "registry.k8s.io/agent-sandbox/agent-sandbox-controller:$AGENT_SANDBOX_VERSION" "postgres:16-alpine"; do
  if docker image inspect "$img" >/dev/null 2>&1; then
    echo "    reusing local image $img"
  else
    docker pull -q "$img"
  fi
done
RUSTFS_IMAGE="${RUSTFS_IMAGE:-rustfs/rustfs:1.0.7}"
if ! docker image inspect "$RUSTFS_IMAGE" >/dev/null 2>&1; then
  echo "missing local RustFS image $RUSTFS_IMAGE; build it first (see docs/rustfs.md)" >&2
  exit 1
fi

echo "==> saving images to $DIST/images"
docker save "claude-code-sandbox:$TAG" -o "$DIST/images/sandbox.tar"
docker save "ccs-gateway:$TAG" -o "$DIST/images/gateway.tar"
docker save "registry.k8s.io/agent-sandbox/agent-sandbox-controller:$AGENT_SANDBOX_VERSION" \
  -o "$DIST/images/controller.tar"
docker save postgres:16-alpine -o "$DIST/images/postgres.tar"
docker save "$RUSTFS_IMAGE" -o "$DIST/images/rustfs.tar"

printf '%s\n' "$TAG" > "$DIST/TAG"
printf '%s\n' "$K3S_VERSION" > "$DIST/K3S_VERSION"
printf '%s\n' "$AGENT_SANDBOX_VERSION" > "$DIST/AGENT_SANDBOX_VERSION"

du -sh "$DIST"
echo "assets ready: $DIST (TAG=$TAG)"
