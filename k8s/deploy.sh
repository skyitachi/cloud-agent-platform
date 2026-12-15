#!/usr/bin/env bash
# Build the sandbox image, side-load it into the kind node, and roll the warm
# pool onto the new build.
#
# Why the tag matters: kind nodes have no registry access, so the only way in is
# `docker save` + `ctr import`. Re-importing the *same* tag does re-point it for
# newly created pods (verified), but then nothing distinguishes v1 from v2:
# you cannot tell what a sandbox is running, and cannot roll back. Every deploy
# therefore gets a fresh tag, and `GET /` reports the stamp baked into it.
#
# Usage:
#   ./deploy.sh                  # auto tag: server-<UTC timestamp>
#   TAG=v2 ./deploy.sh           # explicit tag
#   NO_CACHE=1 ./deploy.sh       # ignore docker layer cache (dependency changes)
#   RUNTIME_CLASS=kata-qemu ./deploy.sh   # run sandboxes in Kata microVMs
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
CLUSTER="${CLUSTER:-agent-sandbox}"
NS="${NS:-default}"
REPO="${REPO:-claude-code-sandbox}"
TAG="${TAG:-server-$(date -u +%Y%m%d%H%M%S)}"
IMAGE="${REPO}:${TAG}"
POOL="${POOL:-claude-sandbox-pool}"
TEMPLATE="${TEMPLATE:-claude-sandbox-template}"
RUNTIME_CLASS="${RUNTIME_CLASS:-}"

build_args=(-t "$IMAGE" --build-arg "BUILD_TAG=$TAG")
[ "${NO_CACHE:-0}" = "1" ] && build_args+=(--no-cache)

# SKIP_BUILD=1 rolls back (or forward) to a tag that is already in the node.
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  echo "==> building $IMAGE"
  docker build -q "${build_args[@]}" "$ROOT"

  echo "==> importing $IMAGE into kind node ($CLUSTER)"
  NODE=$(docker ps --format '{{.ID}} {{.Names}}' | awk -v c="$CLUSTER-control-plane" '$2 ~ c {print $1; exit}')
  [ -n "$NODE" ] || { echo "kind node for cluster $CLUSTER not found" >&2; exit 1; }
  tmp_tar=$(mktemp /tmp/ccs-image-XXXXXX.tar)
  docker save "$IMAGE" -o "$tmp_tar"
  docker exec -i "$NODE" ctr -n k8s.io images import --snapshotter=overlayfs - < "$tmp_tar" >/dev/null
  rm -f "$tmp_tar"
else
  echo "==> SKIP_BUILD=1, reusing $IMAGE already present in the node"
fi

echo "==> pinning template to $IMAGE"
# The manifest keeps a readable default tag; the deployed copy is rendered here
# so a plain `kubectl apply -f` on the raw file never silently downgrades it.
rendered=$(mktemp /tmp/ccs-template-XXXXXX.yaml)
trap 'rm -f "$rendered"' EXIT
sed "s|image: ${REPO}:[^[:space:]]*|image: ${IMAGE}|" \
  "$HERE/claude-sandbox-template.yaml" > "$rendered"
if [ -n "$RUNTIME_CLASS" ]; then
  echo "==> runtimeClass: $RUNTIME_CLASS"
  python3 - "$rendered" "$RUNTIME_CLASS" <<'PY'
import re, sys
path, runtime_class = sys.argv[1], sys.argv[2]
if not re.match(r"^[a-z0-9][a-z0-9.-]*$", runtime_class):
    sys.exit("invalid RUNTIME_CLASS: " + runtime_class)
s = open(path).read()
marker = "  podTemplate:\n    spec:\n"
if marker not in s:
    sys.exit("podTemplate.spec marker not found")
if "runtimeClassName:" not in s:
    s = s.replace(marker, marker + f"      runtimeClassName: {runtime_class}\n", 1)
open(path, "w").write(s)
PY
fi

kubectl apply -f "$rendered" >/dev/null
kubectl apply -f "$HERE/claude-sandbox-warmpool.yaml" >/dev/null
kubectl -n "$NS" get "sandboxtemplate/$TEMPLATE" \
  -o jsonpath='{.spec.podTemplate.spec.containers[0].image}{"\n"}'

# Sandbox CRs freeze a podTemplate snapshot, so existing pool members keep the
# old image until they are recreated.
echo "==> recycling warm pool sandboxes"
kubectl -n "$NS" delete sandbox -l agents.x-k8s.io/warm-pool-sandbox --wait=false >/dev/null 2>&1 || true
# Wait for old warm-pool sandboxes to be fully removed so a claim cannot be
# resolved to a terminating pod while the controller recreates the pool.
for _ in $(seq 1 60); do
  remaining=$(kubectl -n "$NS" get sandbox -l agents.x-k8s.io/warm-pool-sandbox \
    --no-headers 2>/dev/null | wc -l | tr -d ' ' || true)
  [ "${remaining:-0}" = "0" ] && break
  sleep 2
done

echo "==> waiting for a sandbox running $TAG"
for _ in $(seq 1 90); do
  pod=$(kubectl -n "$NS" get pods --no-headers 2>/dev/null \
    | grep "^${POOL}" | awk '$3 == "Running" {print $1; exit}' || true)
  if [ -n "$pod" ]; then
    got=$(kubectl -n "$NS" exec "$pod" -- curl -s4 --max-time 3 localhost:8888/ 2>/dev/null \
      | grep -o '"build":"[^"]*"' | cut -d'"' -f4 || true)
    if [ "$got" = "$TAG" ]; then
      echo "sandbox $pod is serving build $TAG"
      kubectl -n "$NS" get sandboxwarmpools
      exit 0
    fi
  fi
  sleep 2
done

echo "pool did not converge on build $TAG in time" >&2
kubectl -n "$NS" get pods -o wide | tail -5 >&2
exit 1
