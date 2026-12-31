#!/usr/bin/env bash
# Deploy the P0 platform onto a k3s node prepared by install-k3s.sh.
#
# Run on fnOS as the user that owns ~/.kube/config (not root):
#   HARNESS=claude-agent-sdk \
#   ANTHROPIC_AUTH_TOKEN=... \
#   ./deploy-platform.sh
#
# Credential-free smoke test (no LLM call):
#   HARNESS=mock ./deploy-platform.sh
#
# Environment:
#   TAG                  image tag from build-assets.sh (default: $ASSET_DIR/TAG)
#   HARNESS              claude-agent-sdk | mock (default: claude-agent-sdk)
#   LLM_BASE_URL         Anthropic-compatible base URL (default: DeepSeek)
#   LLM_MODEL            model name sent to the runtime (default: deepseek-flash)
#   ANTHROPIC_AUTH_TOKEN real upstream bearer token (required for real harness)
#   CCS_API_KEY          static API key for the Session API (generated if absent)
#   DB_PASSWORD          Postgres password (reused from the existing Secret)
#   CCS_LLM_TOKEN_SECRET per-turn token signing secret (generated if absent)
set -euo pipefail
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ASSET_DIR="${ASSET_DIR:-$HERE}"
MAN="$ASSET_DIR/manifests"
TAG="${TAG:-$(cat "$ASSET_DIR/TAG")}"
HARNESS="${HARNESS:-claude-agent-sdk}"
LLM_BASE_URL="${LLM_BASE_URL:-https://api.deepseek.com/anthropic}"
LLM_MODEL="${LLM_MODEL:-deepseek-flash}"
DATA_DIR="${DATA_DIR:-/vol2/rancher/k3s}"
KATA_MODFILE="/etc/modules-load.d/kata.conf"

if command -v kubectl >/dev/null 2>&1; then
  KC=(kubectl)
else
  KC=(sudo k3s kubectl)
fi
rand() { python3 -c "import secrets; print(secrets.token_hex($1))"; }
existing_secret() {
  "${KC[@]}" -n default get secret "$1" -o "jsonpath={.data.$2}" 2>/dev/null | base64 -d 2>/dev/null || true
}

if [ "$HARNESS" != "mock" ] && [ -z "${ANTHROPIC_AUTH_TOKEN:-}" ]; then
  ANTHROPIC_AUTH_TOKEN="$(existing_secret ccs-gateway-llm auth-token)"
fi
if [ "$HARNESS" != "mock" ] && [ -z "${ANTHROPIC_AUTH_TOKEN:-}" ]; then
  echo "ANTHROPIC_AUTH_TOKEN is required for HARNESS=$HARNESS (or use HARNESS=mock)" >&2
  exit 1
fi

echo "==> host module prerequisites"
[ -f "$KATA_MODFILE" ] || { echo "ERROR: missing $KATA_MODFILE (run deploy/fnos/install-kata.sh)" >&2; exit 1; }
MODFILE_CONTENT="$(sudo cat "$KATA_MODFILE" 2>/dev/null || cat "$KATA_MODFILE")"
for mod in kvm vhost_vsock vhost_net tun xfrm_user; do
  if grep -qx "$mod" <<<"$MODFILE_CONTENT"; then
    echo "    persisted: $mod"
  else
    echo "ERROR: module $mod not persisted in $KATA_MODFILE" >&2
    exit 1
  fi
done
if ! grep -qE '^kvm_(intel|amd)$' <<<"$MODFILE_CONTENT"; then
  echo "ERROR: kvm_intel/kvm_amd not persisted in $KATA_MODFILE" >&2
  exit 1
fi
MODS_LOADED="$(lsmod 2>/dev/null || true)"
for mod in kvm vhost_vsock vhost_net tun xfrm_user; do
  if grep -qE "^${mod}( |$)" <<<"$MODS_LOADED"; then
    echo "    loaded: $mod"
  else
    echo "ERROR: module $mod not loaded (run sudo modprobe $mod or deploy/fnos/install-kata.sh)" >&2
    exit 1
  fi
done
if ! grep -qE '^kvm_(intel|amd) ' <<<"$MODS_LOADED" && [ ! -d /sys/module/kvm_intel ] && [ ! -d /sys/module/kvm_amd ]; then
  echo "ERROR: kvm_intel/kvm_amd not loaded" >&2
  exit 1
fi
if [ -c /dev/net/tun ]; then
  echo "    /dev/net/tun present"
else
  echo "ERROR: /dev/net/tun missing (Kata Holder-netns TAP devices require tun)" >&2
  exit 1
fi

# fnOS trimacl: containerd creates its overlayfs snapshotter dirs with modes
# inherited from /vol2/rancher/k3s (0700), which makes every container rootfs
# mounted as "/" mode 0700. runc tolerates that, but non-root containers under
# gVisor (root search permission) and Kata (guest entrypoint lookup) fail.
# Normalize the snapshotter root and existing snapshot fs roots to 0755 so new
# snapshots inherit the accessible mode.
SNAP_ROOT="$DATA_DIR/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots"
if [ -d "$SNAP_ROOT" ]; then
  sudo chmod 755 "$SNAP_ROOT"
  sudo find "$SNAP_ROOT" -maxdepth 2 -type d -name fs -exec chmod 755 {} +
  echo "    normalized containerd snapshot rootfs permissions under $SNAP_ROOT"
else
  echo "WARN: containerd snapshot dir not found at $SNAP_ROOT" >&2
fi

crictl_info() {
  if [ -x /usr/local/bin/crictl ]; then
    sudo env K3S_DATA_DIR="$DATA_DIR" /usr/local/bin/crictl info 2>/dev/null || true
  else
    sudo env K3S_DATA_DIR="$DATA_DIR" k3s crictl info 2>/dev/null || true
  fi
}

echo "==> containerd runtime handlers"
CRI_INFO="$(crictl_info)"
if [ -n "$CRI_INFO" ]; then
  for runtime_name in runsc kata-qemu; do
    if python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if sys.argv[1] in d["config"]["containerd"]["runtimes"] else 1)' "$runtime_name" <<<"$CRI_INFO"; then
      echo "    registered: $runtime_name"
    else
      echo "ERROR: containerd runtime handler '$runtime_name' not registered (run deploy/fnos/install-gvisor.sh / install-kata.sh)" >&2
      exit 1
    fi
  done
else
  echo "WARN: crictl info unavailable (K3S_DATA_DIR=$DATA_DIR); skipping runtime handler assertion" >&2
fi

echo "==> node labels and RuntimeClasses"
for rc_manifest in "$MAN/runtimeclass-gvisor.yaml" "$MAN/runtimeclass-kata-qemu.yaml"; do
  [ -f "$rc_manifest" ] || { echo "ERROR: missing $rc_manifest" >&2; exit 1; }
done
"${KC[@]}" apply -f "$MAN/runtimeclass-gvisor.yaml" -f "$MAN/runtimeclass-kata-qemu.yaml" >/dev/null
NODE_NAME="${NODE_NAME:-$("${KC[@]}" get nodes -o jsonpath='{.items[0].metadata.name}')}"
[ -n "$NODE_NAME" ] || { echo "ERROR: no Kubernetes node found" >&2; exit 1; }
"${KC[@]}" label node "$NODE_NAME" sandbox.gvisor=true sandbox.microvm=true --overwrite >/dev/null
echo "    labeled $NODE_NAME sandbox.gvisor=true,sandbox.microvm=true (no taint)"

echo "==> importing images ($TAG)"
for f in controller gateway runtime-agent postgres sandbox rustfs; do
  echo "    $f"
  sudo k3s ctr images import "$ASSET_DIR/images/$f.tar" >/dev/null
done

echo "==> preparing runtime-agent host directories on root ext4 (not /vol2)"
sudo mkdir -p /var/lib/ccs-runtime /var/lib/ccs-runtime/work /var/lib/ccs-runtime/image-rootfs
sudo chmod 755 /var/lib/ccs-runtime /var/lib/ccs-runtime/work /var/lib/ccs-runtime/image-rootfs

echo "==> preparing sandbox image rootfs for gVisor Holder sandbox"
CTR_SOCK="/run/k3s/containerd/containerd.sock"
IMG_MARKER="/var/lib/ccs-runtime/image-rootfs/.ccs-image-tag"
if [ -f "$IMG_MARKER" ] && [ "$(cat "$IMG_MARKER" 2>/dev/null | tr -d '[:space:]')" = "$TAG" ]; then
  echo "    reusing unpacked rootfs for $TAG"
else
  IMG_REF="docker.io/library/claude-code-sandbox:$TAG"
  # Capture listings into variables to avoid SIGPIPE under pipefail (large image sets).
  CTR_IMAGES_Q="$(sudo ctr -a "$CTR_SOCK" -n k8s.io images ls -q 2>/dev/null || true)"
  if ! grep -qxF "$IMG_REF" <<<"$CTR_IMAGES_Q"; then
    FOUND_REF="$(awk -v tag="$TAG" '$0 == tag || $0 ~ ("(^|/)claude-code-sandbox:" tag "$") {print; exit}' <<<"$CTR_IMAGES_Q")"
    [ -n "$FOUND_REF" ] && IMG_REF="$FOUND_REF"
  fi
  CTR_IMAGES_LS="$(sudo ctr -a "$CTR_SOCK" -n k8s.io images ls 2>/dev/null || true)"
  IMG_DIGEST="$(awk -v ref="$IMG_REF" '$1==ref && !found {print $3; found=1}' <<<"$CTR_IMAGES_LS")"
  [ -n "$IMG_DIGEST" ] || IMG_DIGEST="unknown"
  MNT="/var/lib/ccs-runtime/imgmnt.$$"
  NEW="/var/lib/ccs-runtime/image-rootfs.new.$$"
  sudo rm -rf "$MNT" "$NEW"
  sudo mkdir -p "$MNT" "$NEW"
  sudo ctr -a "$CTR_SOCK" -n k8s.io images mount "$IMG_REF" "$MNT" >/dev/null
  sudo cp -a "$MNT/." "$NEW/"
  sudo ctr -a "$CTR_SOCK" -n k8s.io images unmount "$MNT" >/dev/null 2>&1 || sudo umount -l "$MNT" >/dev/null 2>&1 || true
  sudo rm -rf "$MNT"
  BUILD_TAG_NOW="$(cat "$NEW/opt/claude/build.txt" 2>/dev/null | tr -d '[:space:]' || true)"
  [ -n "$BUILD_TAG_NOW" ] || BUILD_TAG_NOW="$TAG"
  printf '%s\n' "$TAG" | sudo tee "$NEW/.ccs-image-tag" >/dev/null
  sudo chmod 755 "$NEW"
  PREV=""
  if [ -d /var/lib/ccs-runtime/image-rootfs ]; then
    sudo mv /var/lib/ccs-runtime/image-rootfs "$NEW.old"
    PREV="$NEW.old"
  fi
  sudo mv "$NEW" /var/lib/ccs-runtime/image-rootfs
  [ -n "$PREV" ] && sudo rm -rf "$PREV"
  sudo chmod 755 /var/lib/ccs-runtime/image-rootfs
  printf '%s\n' "$IMG_DIGEST" | sudo tee /var/lib/ccs-runtime/image-digest >/dev/null
  printf '%s\n' "$BUILD_TAG_NOW" | sudo tee /var/lib/ccs-runtime/image-build-tag >/dev/null
  echo "    unpacked $IMG_REF digest=$IMG_DIGEST build_tag=$BUILD_TAG_NOW"
fi

echo "==> installing Kata guest initramfs and base rootfs ext4"
[ -f "$ASSET_DIR/kata-initrd.img" ] || { echo "ERROR: missing $ASSET_DIR/kata-initrd.img (rebuild assets with build-assets.sh)" >&2; exit 1; }
NEW_INITRD="/var/lib/ccs-runtime/kata-initrd.img.new.$$"
sudo install -m 0644 "$ASSET_DIR/kata-initrd.img" "$NEW_INITRD"
sudo mv "$NEW_INITRD" /var/lib/ccs-runtime/kata-initrd.img
INITRD_SHA="$(sha256sum /var/lib/ccs-runtime/kata-initrd.img | awk '{print $1}')"
echo "    /var/lib/ccs-runtime/kata-initrd.img sha256=$INITRD_SHA"

EXT4_IMG="/var/lib/ccs-runtime/image-rootfs.ext4"
EXT4_MARKER="/var/lib/ccs-runtime/image-rootfs.ext4.tag"
ROOTFS_SRC="/var/lib/ccs-runtime/image-rootfs"
ROOTFS_TAG="$(cat /var/lib/ccs-runtime/image-build-tag 2>/dev/null | tr -d '[:space:]' || true)"
ROOTFS_DIGEST="$(cat /var/lib/ccs-runtime/image-digest 2>/dev/null | tr -d '[:space:]' || true)"
EXT4_KEY="$TAG:$ROOTFS_TAG:$ROOTFS_DIGEST"
if [ -f "$EXT4_IMG" ] && [ -f "$EXT4_MARKER" ] && [ "$(cat "$EXT4_MARKER" 2>/dev/null | tr -d '[:space:]')" = "$EXT4_KEY" ]; then
  echo "    reusing $EXT4_IMG for $EXT4_KEY"
else
  [ -d "$ROOTFS_SRC" ] || { echo "ERROR: missing unpacked rootfs $ROOTFS_SRC" >&2; exit 1; }
  EXT4_NEW="/var/lib/ccs-runtime/image-rootfs.ext4.new.$$"
  EXT4_MB="$(sudo du -sm "$ROOTFS_SRC" | awk '{print $1}')"
  EXT4_MB=$((EXT4_MB + 128))
  sudo rm -f "$EXT4_NEW"
  sudo truncate -s "${EXT4_MB}M" "$EXT4_NEW"
  sudo mke2fs -q -t ext4 -O ^has_journal -m 0 -d "$ROOTFS_SRC" -F "$EXT4_NEW"
  sudo chmod 0444 "$EXT4_NEW"
  sudo mv "$EXT4_NEW" "$EXT4_IMG"
  printf '%s\n' "$EXT4_KEY" | sudo tee "$EXT4_MARKER" >/dev/null
  EXT4_SHA="$(sudo sha256sum "$EXT4_IMG" | awk '{print $1}')"
  echo "    built $EXT4_IMG (${EXT4_MB}MiB, sha256=$EXT4_SHA) for $EXT4_KEY"
fi

echo "==> generating secrets"
RUSTFS_ACCESS_KEY="${RUSTFS_ACCESS_KEY:-$(existing_secret ccs-rustfs access-key)}"
[ -n "$RUSTFS_ACCESS_KEY" ] || RUSTFS_ACCESS_KEY="rustfs$(rand 8)"
RUSTFS_SECRET_KEY="${RUSTFS_SECRET_KEY:-$(existing_secret ccs-rustfs secret-key)}"
[ -n "$RUSTFS_SECRET_KEY" ] || RUSTFS_SECRET_KEY="$(rand 24)"
DB_PASSWORD="${DB_PASSWORD:-$(existing_secret ccs-postgres-db password)}"
[ -n "$DB_PASSWORD" ] || DB_PASSWORD="$(rand 16)"
CCS_API_KEY="${CCS_API_KEY:-$(existing_secret ccs-gateway-auth api-key)}"
[ -n "$CCS_API_KEY" ] || CCS_API_KEY="ak_$(rand 16)"
CCS_LLM_TOKEN_SECRET="${CCS_LLM_TOKEN_SECRET:-$(existing_secret ccs-gateway-llm token-secret)}"
[ -n "$CCS_LLM_TOKEN_SECRET" ] || CCS_LLM_TOKEN_SECRET="$(rand 32)"
RUNTIME_AGENT_TOKEN="${RUNTIME_AGENT_TOKEN:-$(existing_secret ccs-runtime-agent token)}"
[ -n "$RUNTIME_AGENT_TOKEN" ] || RUNTIME_AGENT_TOKEN="$(rand 32)"
ANTHROPIC_AUTH_TOKEN="${ANTHROPIC_AUTH_TOKEN:-mock}"

DB_PASSWORD="$DB_PASSWORD" \
CCS_API_KEY="$CCS_API_KEY" \
RUSTFS_ACCESS_KEY="$RUSTFS_ACCESS_KEY" \
RUSTFS_SECRET_KEY="$RUSTFS_SECRET_KEY" \
CCS_LLM_TOKEN_SECRET="$CCS_LLM_TOKEN_SECRET" \
RUNTIME_AGENT_TOKEN="$RUNTIME_AGENT_TOKEN" \
ANTHROPIC_AUTH_TOKEN="$ANTHROPIC_AUTH_TOKEN" \
python3 - <<'PY' | "${KC[@]}" apply -f -
import json, os
db = os.environ["DB_PASSWORD"]
docs = [
    {"apiVersion": "v1", "kind": "Secret",
     "metadata": {"name": "ccs-postgres-db", "namespace": "default"},
     "type": "Opaque", "stringData": {"password": db}},
    {"apiVersion": "v1", "kind": "Secret",
     "metadata": {"name": "ccs-gateway-db", "namespace": "default"},
     "type": "Opaque",
     "stringData": {"url": f"postgres://cloud:{db}@ccs-postgres.default.svc:5432/cloud_agent?sslmode=disable"}},
    {"apiVersion": "v1", "kind": "Secret",
     "metadata": {"name": "ccs-gateway-auth", "namespace": "default"},
     "type": "Opaque", "stringData": {"api-key": os.environ["CCS_API_KEY"]}},
    {"apiVersion": "v1", "kind": "Secret",
     "metadata": {"name": "ccs-gateway-llm", "namespace": "default"},
     "type": "Opaque",
     "stringData": {"auth-token": os.environ["ANTHROPIC_AUTH_TOKEN"],
                    "token-secret": os.environ["CCS_LLM_TOKEN_SECRET"]}},
    {"apiVersion": "v1", "kind": "Secret",
     "metadata": {"name": "ccs-rustfs", "namespace": "default"},
     "type": "Opaque",
     "stringData": {"access-key": os.environ["RUSTFS_ACCESS_KEY"],
                    "secret-key": os.environ["RUSTFS_SECRET_KEY"]}},
    {"apiVersion": "v1", "kind": "Secret",
     "metadata": {"name": "ccs-runtime-agent", "namespace": "default"},
     "type": "Opaque",
     "stringData": {"token": os.environ["RUNTIME_AGENT_TOKEN"]}},
]
print("\n---\n".join(json.dumps(d, indent=2) for d in docs))
PY

echo "==> database init configmap"
"${KC[@]}" -n default create configmap ccs-postgres-init \
  --from-file=0001_init.sql="$MAN/0001_init.sql" \
  --from-file=0002_orgs.sql="$MAN/0002_orgs.sql" \
  --from-file=0002_seed.sql="$MAN/0002_seed.sql" \
  --from-file=0003_identity_codes.sql="$MAN/0003_identity_codes.sql" \
  --from-file=0004_workspaces.sql="$MAN/0004_workspaces.sql" \
  --from-file=0005_session_members.sql="$MAN/0005_session_members.sql" \
  --from-file=0006_native_resume.sql="$MAN/0006_native_resume.sql" \
  --from-file=0007_user_api_keys.sql="$MAN/0007_user_api_keys.sql" \
  --from-file=0008_skills.sql="$MAN/0008_skills.sql" \
  --from-file=0009_usage_audit.sql="$MAN/0009_usage_audit.sql" \
  --from-file=0010_queue_indexes.sql="$MAN/0010_queue_indexes.sql" \
  --from-file=0011_actors.sql="$MAN/0011_actors.sql" \
  --from-file=0012_substrate_runtime.sql="$MAN/0012_substrate_runtime.sql" \
  --from-file=0013_multi_actor.sql="$MAN/0013_multi_actor.sql" \
  --from-file=0014_outbox.sql="$MAN/0014_outbox.sql" \
  --from-file=0015_approvals.sql="$MAN/0015_approvals.sql" \
  --dry-run=client -o yaml | "${KC[@]}" apply -f -

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

echo "==> rendering manifests"
for tmpl in sandbox-template sandbox-template-gvisor sandbox-template-kata; do
  sed "s|image: claude-code-sandbox:[^[:space:]]*|image: claude-code-sandbox:$TAG|" \
    "$MAN/${tmpl}.yaml" > "$WORK/${tmpl}.yaml"
done
sed "s|image: ccs-gateway:[^[:space:]]*|image: ccs-gateway:$TAG|" \
  "$MAN/gateway.yaml" > "$WORK/gateway.yaml"
sed "s|image: ccs-runtime-agent:[^[:space:]]*|image: ccs-runtime-agent:$TAG|" \
  "$MAN/runtime-agent-daemonset.yaml" > "$WORK/runtime-agent-daemonset.yaml"

HARNESS="$HARNESS" LLM_BASE_URL="$LLM_BASE_URL" LLM_MODEL="$LLM_MODEL" \
python3 - "$WORK/sandbox-template-gvisor.yaml" "$WORK/sandbox-template-kata.yaml" "$WORK/gateway.yaml" <<'PY'
import os, sys
tmpls, gw = sys.argv[1:-1], sys.argv[-1]
harness = os.environ["HARNESS"]
base = os.environ["LLM_BASE_URL"]
model = os.environ["LLM_MODEL"]

for tmpl in tmpls:
    s = open(tmpl).read()
    if harness == "mock":
        marker = '            - name: CCS_INNER_SANDBOX\n              value: "off"\n'
        if marker in s and "CCS_ENABLE_MOCK_HARNESS" not in s:
            s = s.replace(marker, marker +
                          '            - name: CCS_ENABLE_MOCK_HARNESS\n'
                          '              value: "1"\n')
    open(tmpl, "w").write(s)

g = open(gw).read()
g = g.replace('value: "https://api.deepseek.com/anthropic"', f'value: "{base}"')
g = g.replace('value: "deepseek-flash"', f'value: "{model}"')
arg = '            - "-connectivity=in-cluster-service"'
if arg in g:
    g = g.replace(arg, arg + f'\n            - "-harness={harness}"', 1)
else:
    print("warning: -connectivity arg not found; -harness not added", file=sys.stderr)
open(gw, "w").write(g)
PY

echo "==> agent-sandbox controller"
"${KC[@]}" apply -f "$ASSET_DIR/agent-sandbox.yaml" >/dev/null
"${KC[@]}" wait --for=condition=Established --timeout=120s \
  crd/sandboxes.agents.x-k8s.io \
  crd/sandboxclaims.extensions.agents.x-k8s.io \
  crd/sandboxtemplates.extensions.agents.x-k8s.io \
  crd/sandboxwarmpools.extensions.agents.x-k8s.io
"${KC[@]}" -n agent-sandbox-system rollout status deploy/agent-sandbox-controller --timeout=180s

echo "==> postgres"
"${KC[@]}" apply -f "$MAN/postgres.yaml" >/dev/null
"${KC[@]}" -n default rollout status deploy/ccs-postgres --timeout=180s
for _ in $(seq 1 30); do
  if "${KC[@]}" -n default exec deploy/ccs-postgres -- \
      psql -h 127.0.0.1 -U cloud -d cloud_agent -Atc "SELECT 1 FROM tenants LIMIT 0" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

echo "==> migrations (idempotent; also covers existing databases)"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0002_orgs.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0003_identity_codes.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0004_workspaces.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0005_session_members.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0006_native_resume.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0007_user_api_keys.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0008_skills.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0009_usage_audit.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0010_queue_indexes.sql"
"${KC[@]}" -n default exec -i deploy/ccs-postgres -- \
  psql -U cloud -d cloud_agent -v ON_ERROR_STOP=1 < "$MAN/0002_seed.sql"

echo "==> sandbox templates + warm pools (gvisor default + kata-qemu opt-in + holder)"
"${KC[@]}" apply \
  -f "$WORK/sandbox-template.yaml" \
  -f "$MAN/warmpool.yaml" \
  -f "$WORK/sandbox-template-gvisor.yaml" \
  -f "$MAN/sandbox-warmpool-gvisor.yaml" \
  -f "$WORK/sandbox-template-kata.yaml" \
  -f "$MAN/sandbox-warmpool-kata.yaml" \
  -f "$MAN/holder-template.yaml" \
  -f "$MAN/holder-warmpool.yaml" >/dev/null

# Sandbox CRs freeze podTemplate; recycle existing warm-pool sandboxes so upgrades
# pick up the new image/securityContext/volumes.
echo "==> recycling warm pool sandboxes"
"${KC[@]}" -n default delete sandbox -l agents.x-k8s.io/warm-pool-sandbox --wait=false >/dev/null 2>&1 || true
for _ in $(seq 1 60); do
  remaining=$("${KC[@]}" -n default get sandbox -l agents.x-k8s.io/warm-pool-sandbox \
    --no-headers 2>/dev/null | wc -l | tr -d ' ' || true)
  [ "${remaining:-0}" = "0" ] && break
  sleep 2
done

wait_pool() {
  local pool="$1" want="$2"
  for _ in $(seq 1 90); do
    local count
    count=$("${KC[@]}" -n default get pods --no-headers 2>/dev/null | awk -v p="$pool" '$1 ~ ("^" p "-") && $2 == "1/1" && $3 == "Running" {c++} END {print c+0}')
    [ "${count:-0}" -ge "$want" ] && return 0
    sleep 2
  done
  return 1
}
if wait_pool claude-sandbox-pool-gvisor 2; then
  echo "    claude-sandbox-pool-gvisor: 2 ready"
else
  echo "WARN: claude-sandbox-pool-gvisor did not become 2x ready in time" >&2
fi
if wait_pool claude-sandbox-pool-kata 1; then
  echo "    claude-sandbox-pool-kata: 1 ready"
else
  echo "WARN: claude-sandbox-pool-kata did not become ready in time" >&2
fi
if wait_pool claude-sandbox-pool-holder 2; then
  echo "    claude-sandbox-pool-holder: 2 ready"
else
  echo "WARN: claude-sandbox-pool-holder did not become 2x ready in time" >&2
fi

echo "==> waiting for warm pool sandbox running $TAG"
pool_ready=false
for _ in $(seq 1 90); do
  pod=$("${KC[@]}" -n default get pods --no-headers 2>/dev/null \
    | grep '^claude-sandbox-pool' | awk '$3 == "Running" {print $1; exit}' || true)
  if [ -n "$pod" ]; then
    got=$("${KC[@]}" -n default exec "$pod" -- curl -s4 --max-time 3 localhost:8888/ 2>/dev/null \
      | grep -o '"build":"[^"]*"' | cut -d'"' -f4 || true)
    if [ "$got" = "$TAG" ]; then
      echo "    sandbox $pod is serving build $TAG"
      pool_ready=true
      break
    fi
  fi
  sleep 2
done
if [ "$pool_ready" != "true" ]; then
  echo "warm pool did not converge on build $TAG in time" >&2
  "${KC[@]}" -n default get pods -o wide >&2
  exit 1
fi
"${KC[@]}" -n default get sandboxwarmpools

echo "==> rustfs"
"${KC[@]}" apply -f "$MAN/rustfs.yaml" >/dev/null
"${KC[@]}" -n default rollout status deploy/rustfs --timeout=180s

echo "==> worker pool registry configmap"
BACKUP_DIR="${BACKUP_DIR:-/var/backups/ccs-m3}"
BACKUP_TS="$(date -u +%Y%m%d%H%M%S)"
if sudo mkdir -p "$BACKUP_DIR" 2>/dev/null; then
  for obj in "configmap ccs-worker-pools" "daemonset ccs-runtime-agent" "deploy ccs-gateway"; do
    set -- $obj
    if "${KC[@]}" -n default get "$1" "$2" >/dev/null 2>&1; then
      "${KC[@]}" -n default get "$1" "$2" -o yaml | sudo tee "$BACKUP_DIR/${1}-${2}-${BACKUP_TS}.yaml" >/dev/null || true
    fi
  done
  echo "    backed up manifests under $BACKUP_DIR"
fi
"${KC[@]}" apply -f "$MAN/worker-pools-configmap.yaml" >/dev/null

echo "==> runtime agent DaemonSet"
"${KC[@]}" apply -f "$WORK/runtime-agent-daemonset.yaml" >/dev/null
"${KC[@]}" -n default rollout status ds/ccs-runtime-agent --timeout=180s
AGENT_NODE_IP="$("${KC[@]}" get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')"
for _ in $(seq 1 30); do
  if curl -fsS --max-time 2 "http://${AGENT_NODE_IP}:9443/healthz" >/dev/null 2>&1; then
    echo "    ccs-runtime-agent healthy on ${AGENT_NODE_IP}:9443"
    break
  fi
  sleep 2
done

echo "==> gateway"
"${KC[@]}" apply -f "$WORK/gateway.yaml" -f "$MAN/gateway-nodeport.yaml" >/dev/null
"${KC[@]}" -n default rollout status deploy/ccs-gateway --timeout=180s

if [ -f "$MAN/0012_substrate_runtime.sql" ]; then
  mig_ok=false
  for _ in $(seq 1 30); do
    mig="$("${KC[@]}" -n default exec deploy/ccs-postgres -- psql -U cloud -d cloud_agent -tAc "SELECT 1 FROM schema_migrations WHERE version='0012_substrate_runtime.sql'" 2>/dev/null | tr -d '[:space:]' || true)"
    if [ "$mig" = "1" ]; then mig_ok=true; break; fi
    sleep 2
  done
  if [ "$mig_ok" = "true" ]; then
    echo "    migration 0012_substrate_runtime.sql applied"
  else
    echo "WARN: migration 0012_substrate_runtime.sql not observed in schema_migrations yet" >&2
  fi
fi
if [ -f "$MAN/0013_multi_actor.sql" ]; then
  mig_ok=false
  for _ in $(seq 1 30); do
    mig="$("${KC[@]}" -n default exec deploy/ccs-postgres -- psql -U cloud -d cloud_agent -tAc "SELECT 1 FROM schema_migrations WHERE version='0013_multi_actor.sql'" 2>/dev/null | tr -d '[:space:]' || true)"
    if [ "$mig" = "1" ]; then mig_ok=true; break; fi
    sleep 2
  done
  if [ "$mig_ok" = "true" ]; then
    echo "    migration 0013_multi_actor.sql applied"
  else
    echo "WARN: migration 0013_multi_actor.sql not observed in schema_migrations yet" >&2
  fi
fi
if [ -f "$MAN/0014_outbox.sql" ]; then
  mig_ok=false
  for _ in $(seq 1 30); do
    mig="$("${KC[@]}" -n default exec deploy/ccs-postgres -- psql -U cloud -d cloud_agent -tAc "SELECT 1 FROM schema_migrations WHERE version='0014_outbox.sql'" 2>/dev/null | tr -d '[:space:]' || true)"
    if [ "$mig" = "1" ]; then mig_ok=true; break; fi
    sleep 2
  done
  if [ "$mig_ok" = "true" ]; then
    echo "    migration 0014_outbox.sql applied"
  else
    echo "WARN: migration 0014_outbox.sql not observed in schema_migrations yet" >&2
  fi
fi
if [ -f "$MAN/0015_approvals.sql" ]; then
  mig_ok=false
  for _ in $(seq 1 30); do
    mig="$("${KC[@]}" -n default exec deploy/ccs-postgres -- psql -U cloud -d cloud_agent -tAc "SELECT 1 FROM schema_migrations WHERE version='0015_approvals.sql'" 2>/dev/null | tr -d '[:space:]' || true)"
    if [ "$mig" = "1" ]; then mig_ok=true; break; fi
    sleep 2
  done
  if [ "$mig_ok" = "true" ]; then
    echo "    migration 0015_approvals.sql applied"
  else
    echo "WARN: migration 0015_approvals.sql not observed in schema_migrations yet" >&2
  fi
fi

NODE_IP="$("${KC[@]}" get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')"
NODEPORT="$("${KC[@]}" -n default get svc ccs-gateway-nodeport -o jsonpath='{.spec.ports[0].nodePort}')"
umask 077
cat > "$ASSET_DIR/credentials.env" <<EOF
CCS_API_KEY=$CCS_API_KEY
NODE_IP=$NODE_IP
NODEPORT=$NODEPORT
HARNESS=$HARNESS
EOF

echo
echo "platform is up:"
echo "  gateway : http://$NODE_IP:$NODEPORT"
echo "  harness : $HARNESS"
echo "  api key : saved to $ASSET_DIR/credentials.env"
echo
echo "smoke test: ./verify.sh"
