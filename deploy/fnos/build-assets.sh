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
#   gvisor-x86_64.tar.bz2 + SHA512SUMS (GitHub release, includes gvisor-bin/)
#   kata-static-<version>-amd64.tar.xz
#   images/{sandbox,gateway,runtime-agent,controller,postgres,rustfs}.tar
#   kata-initrd.img (+ .sha256): minimal deterministic Kata guest initramfs
#   manifests/  (copies of repo manifests, runtime classes, native dual WarmPools,
#                Holder template/WarmPool, runtime-agent DaemonSet,
#                worker-pools ConfigMap, DB migrations incl. 0012/0013, seed, NodePort)
#   TAG, K3S_VERSION, AGENT_SANDBOX_VERSION, GVISOR_VERSION, KATA_VERSION
#
# Copy $DIST to fnOS and run install-k3s.sh / deploy-platform.sh there.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"

DIST="${DIST_DIR:-/tmp/fnos-deploy-dist}"
TAG="${TAG:-fnos-$(date -u +%Y%m%d%H%M%S)}"
K3S_VERSION="${K3S_VERSION:-v1.37.3+k3s1}"
AGENT_SANDBOX_VERSION="${AGENT_SANDBOX_VERSION:-v1.0.13}"
GVISOR_VERSION="${GVISOR_VERSION:-release-20261214.0}"
KATA_VERSION="${KATA_VERSION:-3.14.0}"

K3S_BASE="https://github.com/k3s-io/k3s/releases/download/${K3S_VERSION//+/%2B}"
AS_BASE="https://github.com/kubernetes-sigs/agent-sandbox/releases/download/${AGENT_SANDBOX_VERSION}"
GVISOR_BASE="https://github.com/gvisor/gvisor/releases/download/${GVISOR_VERSION}"
KATA_BASE="https://github.com/kata-containers/kata-containers/releases/download/${KATA_VERSION}"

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

echo "==> runtime packages (gVisor ${GVISOR_VERSION}, Kata ${KATA_VERSION})"
download "$GVISOR_BASE/gvisor-x86_64.tar.bz2" "$DIST/gvisor-x86_64.tar.bz2"
download "$GVISOR_BASE/SHA512SUMS" "$DIST/SHA512SUMS"
gvisor_expected="$(awk '$2 == "gvisor-x86_64.tar.bz2" {print $1; exit}' "$DIST/SHA512SUMS")"
[ -n "$gvisor_expected" ] || { echo "gvisor-x86_64.tar.bz2 missing from SHA512SUMS" >&2; exit 1; }
printf '%s  %s\n' "$gvisor_expected" "$DIST/gvisor-x86_64.tar.bz2" | sha512sum -c - >/dev/null

download "$KATA_BASE/kata-static-${KATA_VERSION}-amd64.tar.xz" "$DIST/kata-static-${KATA_VERSION}-amd64.tar.xz"
if [ "${KATA_VERSION}" = "3.14.0" ]; then
  kata_expected="${KATA_SHA256:-3ec3a62f29042ac0d72f9f28625e053e6dc9f1fe59e31ff6d9437c579821fd19}"
  printf '%s  %s\n' "$kata_expected" "$DIST/kata-static-${KATA_VERSION}-amd64.tar.xz" | sha256sum -c - >/dev/null
fi

echo "==> copying manifests and scripts"
cp "$HERE"/*.sh "$DIST/"
cp "$ROOT/k8s/claude-sandbox-template.yaml" "$DIST/manifests/sandbox-template.yaml"
cp "$ROOT/k8s/claude-sandbox-warmpool.yaml" "$DIST/manifests/warmpool.yaml"
cp "$ROOT/k8s/claude-sandbox-template-gvisor.yaml" "$DIST/manifests/sandbox-template-gvisor.yaml"
cp "$ROOT/k8s/claude-sandbox-warmpool-gvisor.yaml" "$DIST/manifests/sandbox-warmpool-gvisor.yaml"
cp "$ROOT/k8s/claude-sandbox-template-kata.yaml" "$DIST/manifests/sandbox-template-kata.yaml"
cp "$ROOT/k8s/claude-sandbox-warmpool-kata.yaml" "$DIST/manifests/sandbox-warmpool-kata.yaml"
cp "$ROOT/k8s/claude-sandbox-holder-template.yaml" "$DIST/manifests/holder-template.yaml"
cp "$ROOT/k8s/claude-sandbox-holder-warmpool.yaml" "$DIST/manifests/holder-warmpool.yaml"
cp "$ROOT/k8s/runtime-agent-daemonset.yaml" "$DIST/manifests/runtime-agent-daemonset.yaml"
cp "$ROOT/k8s/worker-pools-configmap.yaml" "$DIST/manifests/worker-pools-configmap.yaml"
cp "$ROOT/k8s/runtimeclass-gvisor.yaml" "$DIST/manifests/runtimeclass-gvisor.yaml"
cp "$ROOT/k8s/microvm/runtimeclass-kata-qemu.yaml" "$DIST/manifests/runtimeclass-kata-qemu.yaml"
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
cp "$ROOT/gateway/store/migrations/0011_actors.sql" "$DIST/manifests/0011_actors.sql"
cp "$ROOT/gateway/store/migrations/0012_substrate_runtime.sql" "$DIST/manifests/0012_substrate_runtime.sql"
cp "$ROOT/gateway/store/migrations/0013_multi_actor.sql" "$DIST/manifests/0013_multi_actor.sql"
cp "$ROOT/gateway/store/migrations/0014_outbox.sql" "$DIST/manifests/0014_outbox.sql"
cp "$ROOT/gateway/store/migrations/0015_approvals.sql" "$DIST/manifests/0015_approvals.sql"
cp "$HERE/manifests/0002_seed.sql" "$DIST/manifests/0002_seed.sql"
cp "$HERE/manifests/gateway-nodeport.yaml" "$DIST/manifests/gateway-nodeport.yaml"

echo "==> building sandbox image"
docker build -t "claude-code-sandbox:$TAG" --build-arg "BUILD_TAG=$TAG" "$ROOT"

echo "==> building minimal Kata guest initramfs"
"$ROOT/scripts/build-kata-initrd.sh" "$DIST/kata-initrd.img"

echo "==> building gateway image"
(
  cd "$ROOT/gateway"
  GOTOOLCHAIN="${GOTOOLCHAIN:-go1.26.0}" CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags='-s -w' -o gateway .
)
docker build -t "ccs-gateway:$TAG" "$ROOT/gateway"

echo "==> building runtime-agent image"
(
  cd "$ROOT/cmd/runtime-agent"
  GOTOOLCHAIN="${GOTOOLCHAIN:-go1.26.0}" CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags='-s -w' -o runtime-agent .
)
docker build -t "ccs-runtime-agent:$TAG" "$ROOT/cmd/runtime-agent"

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
docker save "ccs-runtime-agent:$TAG" -o "$DIST/images/runtime-agent.tar"
docker save "registry.k8s.io/agent-sandbox/agent-sandbox-controller:$AGENT_SANDBOX_VERSION" \
  -o "$DIST/images/controller.tar"
docker save postgres:16-alpine -o "$DIST/images/postgres.tar"
docker save "$RUSTFS_IMAGE" -o "$DIST/images/rustfs.tar"

printf '%s\n' "$TAG" > "$DIST/TAG"
printf '%s\n' "$K3S_VERSION" > "$DIST/K3S_VERSION"
printf '%s\n' "$AGENT_SANDBOX_VERSION" > "$DIST/AGENT_SANDBOX_VERSION"
printf '%s\n' "$GVISOR_VERSION" > "$DIST/GVISOR_VERSION"
printf '%s\n' "$KATA_VERSION" > "$DIST/KATA_VERSION"

du -sh "$DIST"
echo "assets ready: $DIST (TAG=$TAG)"
