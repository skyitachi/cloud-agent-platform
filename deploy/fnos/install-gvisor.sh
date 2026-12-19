#!/usr/bin/env bash
# Install gVisor (runsc) and register the containerd "runsc" runtime handler on
# a k3s node (target: fnOS / k3s v1.37.3 / containerd 2.3.7).
#
# Run as root on the node:
#   sudo ./install-gvisor.sh
#
# Safe/idempotent behaviour:
#   - Installs runsc, containerd-shim-runsc-v1 and the gvisor-bin sidecar
#     helpers on the root ext4 filesystem (/usr/local/bin), never on /vol2.
#   - Backs up the k3s-generated containerd config/templates to
#     /var/backups/ccs-containerd/<timestamp>-gvisor before editing.
#   - Writes only a marker-delimited block into the k3s containerd v3 template
#     ($DATA_DIR/agent/etc/containerd/config-v3.toml.tmpl) using
#     `{{ template "base" . }}` so k3s keeps generating config.toml normally.
#   - Restarts k3s only if the template changed, waits for the node to become
#     Ready, verifies the runsc handler is registered, and rolls the template
#     back automatically if k3s fails to come up.
#   - Labels the node sandbox.gvisor=true (no taint on single-node fnOS) and
#     applies k8s/runtimeclass-gvisor.yaml when present.
#
# Environment:
#   GVISOR_VERSION   default release-20261214.0
#                    (use YYYYMMDD.N to fetch the legacy GCS release layout)
#   GVISOR_ASSET_DIR directory containing gvisor-x86_64.tar.bz2 + SHA512SUMS
#                    (default: script directory; downloaded to a temp dir if absent)
#   DATA_DIR         k3s data dir (default /vol2/rancher/k3s)
#   NODE_NAME        node to label (default: single node / local InternalIP match)
#   RUNTIMECLASS_FILE default: <script dir>/runtimeclass-gvisor.yaml, then
#                    <script dir>/../../k8s/runtimeclass-gvisor.yaml
#   SKIP_K3S_RESTART=1  write config but do not restart k3s (maintenance only)
set -euo pipefail
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GVISOR_VERSION="${GVISOR_VERSION:-release-20261214.0}"
ASSET_DIR="${GVISOR_ASSET_DIR:-$HERE}"
DATA_DIR="${DATA_DIR:-/vol2/rancher/k3s}"
CONTAINERD_DIR="$DATA_DIR/agent/etc/containerd"
TEMPLATE_FILE="$CONTAINERD_DIR/config-v3.toml.tmpl"
RUNSC_CONFIG="/etc/containerd/runsc.toml"
MARKER_BEGIN="# BEGIN ccs-gvisor runtime handler (managed by deploy/fnos/install-gvisor.sh)"
MARKER_END="# END ccs-gvisor runtime handler"

if [ "$(id -u)" -ne 0 ]; then
  echo "run as root: sudo $0" >&2
  exit 1
fi

if [ ! -x /usr/local/bin/k3s ] && ! command -v k3s >/dev/null 2>&1; then
  echo "k3s not found; is this a k3s node?" >&2
  exit 1
fi

WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

echo "==> gVisor $GVISOR_VERSION -> /usr/local/bin"

# Resolve download source: current GitHub release tarball, or legacy GCS
# per-binary layout for date-only versions (e.g. 20241118.0).
case "$GVISOR_VERSION" in
  release-*)
    GH_BASE="https://github.com/gvisor/gvisor/releases/download/${GVISOR_VERSION}"
    TARBALL="$WORK/gvisor-x86_64.tar.bz2"
    SHAFILE="$WORK/SHA512SUMS"
    if [ -s "$ASSET_DIR/gvisor-x86_64.tar.bz2" ]; then
      echo "    using local $ASSET_DIR/gvisor-x86_64.tar.bz2"
      cp "$ASSET_DIR/gvisor-x86_64.tar.bz2" "$TARBALL"
      if [ -s "$ASSET_DIR/SHA512SUMS" ]; then
        cp "$ASSET_DIR/SHA512SUMS" "$SHAFILE"
      else
        curl -fsSL --retry 3 --connect-timeout 15 -o "$SHAFILE" "$GH_BASE/SHA512SUMS"
      fi
    else
      curl -fsSL --retry 3 --connect-timeout 15 -o "$TARBALL" "$GH_BASE/gvisor-x86_64.tar.bz2"
      curl -fsSL --retry 3 --connect-timeout 15 -o "$SHAFILE" "$GH_BASE/SHA512SUMS"
    fi
    expected="$(awk '$2 == "gvisor-x86_64.tar.bz2" {print $1; exit}' "$SHAFILE")"
    [ -n "$expected" ] || { echo "could not find gvisor-x86_64.tar.bz2 checksum in SHA512SUMS" >&2; exit 1; }
    echo "${expected}  ${TARBALL}" | sha512sum -c - >/dev/null
    mkdir -m 700 -p "$WORK/extract"
    tar -xjf "$TARBALL" -C "$WORK/extract"
    RUNSC_SRC="$WORK/extract/runsc"
    SHIM_SRC="$WORK/extract/containerd-shim-runsc-v1"
    BIN_SRC="$WORK/extract/gvisor-bin"
    ;;
  [0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9].[0-9]*)
    GCS_BASE="https://storage.googleapis.com/gvisor/releases/release/${GVISOR_VERSION}/x86_64"
    RUNSC_SRC="$WORK/runsc"
    SHIM_SRC="$WORK/containerd-shim-runsc-v1"
    if [ -s "$ASSET_DIR/runsc" ] && [ -s "$ASSET_DIR/containerd-shim-runsc-v1" ]; then
      cp "$ASSET_DIR/runsc" "$RUNSC_SRC"
      cp "$ASSET_DIR/containerd-shim-runsc-v1" "$SHIM_SRC"
    else
      curl -fsSL --retry 3 --connect-timeout 15 -o "$RUNSC_SRC" "$GCS_BASE/runsc"
      curl -fsSL --retry 3 --connect-timeout 15 -o "$SHIM_SRC" "$GCS_BASE/containerd-shim-runsc-v1"
    fi
    for f in runsc containerd-shim-runsc-v1; do
      hash="$(curl -fsSL --retry 3 --connect-timeout 15 "${GCS_BASE}/${f}.sha512" | awk '{print $1; exit}')"
      chmod 0755 "$WORK/$f"
      printf '%s  %s\n' "$hash" "$WORK/$f" | sha512sum -c - >/dev/null
    done
    BIN_SRC="$WORK/legacy-bin" # legacy release has no sidecar gvisor-bin dir
    mkdir -m 700 -p "$BIN_SRC"
    ;;
  *)
    echo "unsupported GVISOR_VERSION '$GVISOR_VERSION' (expected release-YYYYMMDD.N or YYYYMMDD.N)" >&2
    exit 1
    ;;
esac

[ -f "$RUNSC_SRC" ] || { echo "runsc binary not found after extraction" >&2; exit 1; }
[ -f "$SHIM_SRC" ] || { echo "containerd-shim-runsc-v1 not found after extraction" >&2; exit 1; }
chmod 0755 "$RUNSC_SRC" "$SHIM_SRC"

backup_dir() {
  local dir="$1"
  install -d -m 700 "$dir"
  for f in "$CONTAINERD_DIR/config.toml" "$CONTAINERD_DIR/config-v3.toml.tmpl" \
           "$CONTAINERD_DIR/config.toml.tmpl" "$RUNSC_CONFIG"; do
    if [ -f "$f" ]; then
      cp -a "$f" "$dir/$(basename "$f")"
    fi
  done
}

STAMP="$(date -u +%Y%m%d%H%M%S)"
BACKUP_DIR="/var/backups/ccs-containerd/${STAMP}-gvisor"
install -d -m 700 "$BACKUP_DIR"
backup_dir "$BACKUP_DIR"
echo "==> backup saved to $BACKUP_DIR"

# Install binaries on root ext4 (never /vol2: trimacl mode-000 hazard).
install -m 0755 "$RUNSC_SRC" /usr/local/bin/runsc
install -m 0755 "$SHIM_SRC" /usr/local/bin/containerd-shim-runsc-v1
if [ -d "$BIN_SRC" ] && [ "$(ls -A "$BIN_SRC" 2>/dev/null)" ]; then
  # Recent gVisor releases require sidecar binaries in gvisor-bin next to runsc.
  rm -rf /usr/local/bin/gvisor-bin.new
  install -d -m 0755 /usr/local/bin/gvisor-bin.new
  for b in "$BIN_SRC"/*; do
    [ -e "$b" ] || continue
    install -m 0755 "$b" "/usr/local/bin/gvisor-bin.new/$(basename "$b")"
  done
  rm -rf /usr/local/bin/gvisor-bin.old
  [ -d /usr/local/bin/gvisor-bin ] && mv /usr/local/bin/gvisor-bin /usr/local/bin/gvisor-bin.old
  mv /usr/local/bin/gvisor-bin.new /usr/local/bin/gvisor-bin
  rm -rf /usr/local/bin/gvisor-bin.old
elif [ -d "$BIN_SRC" ] && [ "$GVISOR_VERSION" = "release-20261214.0" ]; then
  echo "warning: release tarball had no gvisor-bin sidecar directory" >&2
fi

echo "    installed: $(/usr/local/bin/runsc --version)"
echo "    shim:      $(/usr/local/bin/containerd-shim-runsc-v1 --version 2>/dev/null || echo unknown)"

# Deterministic containerd runsc config. Keys under [runsc_config] are runsc
# flag names. M1 fnOS finding: runsc release-20261214.0 with any overlay2
# medium (all/root, self/memory/dir) returns EOPNOTSUPP on mkdir, which breaks
# the Claude harness creating /tmp/claude-1000. The containerd overlayfs rootfs
# is already writable, so native Pods use overlay2=none. (M2 memory restore via
# ccs-runtime-agent must re-validate overlay2 behavior on its chosen release.)
install -d -m 0755 /etc/containerd /var/log/runsc
RUNSC_TOML_CONTENT="$(cat <<'EOF'
# Managed by deploy/fnos/install-gvisor.sh
log_path = "/var/log/runsc/%ID%/shim.log"
log_level = "warning"

[runsc_config]
  platform = "systrap"
  network = "sandbox"
  directfs = "true"
  overlay2 = "none"
EOF
)"
if [ -f "$RUNSC_CONFIG" ] && [ "$(cat "$RUNSC_CONFIG")" != "$RUNSC_TOML_CONTENT" ]; then
  echo "==> updating $RUNSC_CONFIG (backup in $BACKUP_DIR)"
fi
printf '%s\n' "$RUNSC_TOML_CONTENT" > "$RUNSC_CONFIG"
chmod 0644 "$RUNSC_CONFIG"

# k3s trimacl: create/repair the containerd etc dir with an explicit mode.
if [ ! -d "$CONTAINERD_DIR" ]; then
  install -d -m 700 "$CONTAINERD_DIR"
fi

BLOCK="$(cat <<EOF
${MARKER_BEGIN}
[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runsc]
  runtime_type = "io.containerd.runsc.v1"
[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runsc.options]
  TypeUrl = "io.containerd.runsc.v1.options"
  ConfigPath = "/etc/containerd/runsc.toml"
${MARKER_END}
EOF
)"

set +e
python3 - "$TEMPLATE_FILE" "$BLOCK" "$MARKER_BEGIN" "$MARKER_END" <<'PY'
import os, sys
path, block, begin, end = sys.argv[1:5]
base = '{{ template "base" . }}\n'
existed = os.path.exists(path)
old = ""
if existed:
    with open(path, "r") as f:
        old = f.read()
    if begin in old and end in old:
        pre = old[:old.index(begin)]
        post = old[old.index(end) + len(end):]
        new = pre + block.rstrip("\n") + post
    elif '{{ template "base" . }}' in old:
        new = old.rstrip("\n") + "\n\n" + block
    else:
        sys.stderr.write(
            "ERROR: %s exists without the k3s base template directive or ccs markers; "
            "refusing to modify a custom template automatically. Add this block manually:\n%s\n" % (path, block)
        )
        sys.exit(2)
else:
    new = base + "\n" + block
if existed and new == old:
    sys.exit(0)
with open(path, "w") as f:
    f.write(new if new.endswith("\n") else new + "\n")
try:
    os.chmod(path, 0o600)
except PermissionError:
    pass
sys.exit(10)  # changed
PY
rc=$?
set -e
case "$rc" in
  0) CONFIG_CHANGED=0 ;;
  10) CONFIG_CHANGED=1 ;;
  *) exit 1 ;;
esac
CONFIG_EXISTED_BEFORE=0
[ -f "$BACKUP_DIR/config-v3.toml.tmpl" ] && CONFIG_EXISTED_BEFORE=1
if [ "$CONFIG_CHANGED" = "1" ]; then
  echo "==> updated $TEMPLATE_FILE"
else
  echo "==> $TEMPLATE_FILE already up to date"
fi

KC=(/usr/local/bin/k3s kubectl)
CRICTL=(/usr/local/bin/crictl)
crictl_ok() {
  K3S_DATA_DIR="$DATA_DIR" "${CRICTL[@]}" info >/dev/null 2>&1
}
runtime_registered() {
  local name="$1"
  K3S_DATA_DIR="$DATA_DIR" "${CRICTL[@]}" info 2>/dev/null | python3 -c '
import json, sys
name = sys.argv[1]
try:
    d = json.load(sys.stdin)
    runtimes = d["config"]["containerd"]["runtimes"]
except Exception:
    sys.exit(1)
sys.exit(0 if name in runtimes else 1)
' "$name"
}

k3s_ready() {
  local out
  out="$("${KC[@]}" get nodes --no-headers 2>/dev/null || true)"
  [ -n "$out" ] && grep -q ' Ready ' <<<"$out"
}

rollback() {
  echo "!! rolling back containerd template from $BACKUP_DIR" >&2
  if [ -f "$BACKUP_DIR/config.toml" ]; then
    cp -a "$BACKUP_DIR/config.toml" "$CONTAINERD_DIR/config.toml"
  fi
  if [ "$CONFIG_EXISTED_BEFORE" = "1" ]; then
    cp -a "$BACKUP_DIR/config-v3.toml.tmpl" "$CONTAINERD_DIR/config-v3.toml.tmpl"
  else
    rm -f "$TEMPLATE_FILE"
  fi
  systemctl restart k3s || true
  for _ in $(seq 1 60); do
    k3s_ready && break
    sleep 2
  done
}

restart_k3s() {
  echo "==> restarting k3s"
  systemctl restart k3s
  for _ in $(seq 1 60); do
    if systemctl is-active --quiet k3s && k3s_ready; then
      echo "==> k3s active and node Ready"
      return 0
    fi
    sleep 2
  done
  return 1
}

if [ "${SKIP_K3S_RESTART:-0}" = "1" ]; then
  echo "==> SKIP_K3S_RESTART=1; not restarting k3s"
elif [ "$CONFIG_CHANGED" = "1" ] || ! runtime_registered runsc; then
  if ! restart_k3s; then
    echo "ERROR: k3s did not become Ready after containerd config change." >&2
    rollback
    exit 1
  fi
else
  echo "==> config unchanged and runsc already registered; skipping k3s restart"
fi

if ! runtime_registered runsc; then
  echo "ERROR: runtime handler 'runsc' is not visible in crictl info after restart." >&2
  echo "Check: sudo K3S_DATA_DIR=$DATA_DIR crictl info | jq '.config.containerd.runtimes'" >&2
  echo "Backup: $BACKUP_DIR" >&2
  exit 1
fi
echo "==> containerd runtime handler 'runsc' registered"

# Resolve node name (k3s node name may differ from hostname, e.g. fnos vs morefine).
if [ -z "${NODE_NAME:-}" ]; then
  mapfile -t NODES < <("${KC[@]}" get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  if [ "${#NODES[@]}" -eq 1 ]; then
    NODE_NAME="${NODES[0]}"
  else
    local_ip="$(hostname -I 2>/dev/null | awk '{print $1}')"
    NODE_NAME="$("${KC[@]}" get nodes -o jsonpath="{range .items[*]}{.metadata.name}{\" \"}{.status.addresses[?(@.type==\"InternalIP\")].address}{\"\n\"}{end}" | awk -v ip="$local_ip" '$2==ip{print $1; exit}')"
    [ -n "$NODE_NAME" ] || { echo "cannot determine node name; set NODE_NAME=" >&2; exit 1; }
  fi
fi
echo "==> labeling node $NODE_NAME sandbox.gvisor=true (no taint on single-node fnOS)"
"${KC[@]}" label node "$NODE_NAME" sandbox.gvisor=true --overwrite

RC_FILE="${RUNTIMECLASS_FILE:-}"
if [ -z "$RC_FILE" ]; then
  for candidate in "$HERE/runtimeclass-gvisor.yaml" "$HERE/../../k8s/runtimeclass-gvisor.yaml"; do
    if [ -f "$candidate" ]; then RC_FILE="$candidate"; break; fi
  done
fi
if [ -n "$RC_FILE" ] && [ -f "$RC_FILE" ]; then
  echo "==> applying RuntimeClass from $RC_FILE"
  "${KC[@]}" apply -f "$RC_FILE"
else
  echo "WARN: k8s/runtimeclass-gvisor.yaml not found next to script or in repo; apply it manually." >&2
fi

echo "==> node/label check"
"${KC[@]}" get node "$NODE_NAME" -L sandbox.gvisor
echo "gVisor install complete (backup: $BACKUP_DIR)."
