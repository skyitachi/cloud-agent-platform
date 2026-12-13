#!/usr/bin/env bash
# Validate that the cluster can run Kata Containers + QEMU sandboxes.
# Safe to run repeatedly: creates and deletes one smoke Pod.
set -euo pipefail

RUNTIME_CLASS="${RUNTIME_CLASS:-kata-qemu}"
NODE_LABEL="${NODE_LABEL:-sandbox.microvm=true}"
POD="kata-qemu-smoke-$(date +%s)"
NS="${NS:-default}"

fail() { echo "ERROR: $*" >&2; exit 1; }

command -v kubectl >/dev/null 2>&1 || fail "kubectl not found"

echo "==> cluster: $(kubectl config current-context 2>/dev/null || echo unknown)"

if ! kubectl get runtimeclass "$RUNTIME_CLASS" >/dev/null 2>&1; then
  cat >&2 <<EOF
ERROR: RuntimeClass "$RUNTIME_CLASS" not found.

This cluster cannot run microVM sandboxes yet. To set it up:
  1. Use bare-metal or nested-virtualization nodes with /dev/kvm.
  2. Install Kata Containers + QEMU and configure containerd.
  3. Label the node pool: kubectl label node <node> sandbox.microvm=true
  4. Create the RuntimeClass:
       kubectl apply -f k8s/microvm/runtimeclass-kata-qemu.yaml
  5. Re-run this script.

Note: kind does not support Kata + QEMU; use a real KVM cluster.
EOF
  exit 1
fi

echo "==> RuntimeClass $RUNTIME_CLASS"
kubectl get runtimeclass "$RUNTIME_CLASS"

echo "==> nodes matching $NODE_LABEL"
NODES=$(kubectl get nodes -l "$NODE_LABEL" -o name 2>/dev/null || true)
if [ -z "$NODES" ]; then
  echo "WARN: no nodes carry label $NODE_LABEL; the RuntimeClass scheduling block may leave the Pod Pending." >&2
else
  echo "$NODES"
fi

cleanup() {
  kubectl -n "$NS" delete pod "$POD" --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "==> creating smoke Pod $POD (runtimeClassName=$RUNTIME_CLASS)"
kubectl -n "$NS" run "$POD" \
  --image=busybox:1.36 \
  --restart=Never \
  --overrides="{\"apiVersion\":\"v1\",\"spec\":{\"runtimeClassName\":\"$RUNTIME_CLASS\"}}" \
  -- sh -c 'echo "--- uname ---"; uname -a; echo "--- proc/version ---"; cat /proc/version; echo "--- /dev/kvm ---"; ls -l /dev/kvm 2>&1 || true; true'

for _ in $(seq 1 60); do
  PHASE=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)
  case "$PHASE" in
    Succeeded|Failed) break ;;
    *) sleep 2 ;;
  esac
done

echo "==> phase: ${PHASE:-unknown}"
kubectl -n "$NS" logs "$POD" 2>/dev/null || true

if [ "${PHASE:-}" != "Succeeded" ]; then
  echo "ERROR: smoke Pod did not succeed; check node KVM/Kata/containerd configuration." >&2
  kubectl -n "$NS" describe pod "$POD" 2>/dev/null | tail -30 >&2 || true
  exit 1
fi

echo "OK: $RUNTIME_CLASS is usable."
