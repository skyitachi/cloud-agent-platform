#!/usr/bin/env bash
# Install Kata Containers + QEMU (static bundle) and register the containerd
# "kata-qemu" runtime handler on a k3s node (target: fnOS / k3s v1.37.3 /
# containerd 2.3.7).
#
# Run as root on the node:
#   sudo ./install-kata.sh
#
# Safe/idempotent behaviour:
#   - Checks /dev/kvm and KVM modules, persists them in /etc/modules-load.d/kata.conf.
#     Also loads/persists xfrm_user: Kata's vendored vishvananda/netlink creates
#     NETLINK_XFRM sockets for its netlink handles; fnOS's kernel has
#     CONFIG_XFRM_USER=m but does not autoload it, so without xfrm_user every
#     Kata sandbox creation fails inside the pod netns with
#     "failed to create shim task: protocol not supported" (EPROTONOSUPPORT).
#   - Extracts the official kata-static tarball to /opt/kata on root ext4
#     (never /vol2: trimacl mode-000 hazard) and symlinks shims into
#     /usr/local/bin (containerd-shim-kata-v2, containerd-shim-kata-qemu-v2,
#     kata-runtime).
#   - Generates /etc/kata-containers/configuration-qemu.toml from the bundle
#     defaults with the design §3.3.2 overrides (q35, 2 vCPU / 4 max / 1024MiB,
#     virtio-fs + virtiofsd, initrd boot, sandbox_cgroup_only). Note: Kata 3.14
#     has no cpu_model option and the bundled QEMU 9.1.2 does not implement
#     x86-64-v3, so the effective CPU model is QEMU's default host (decision #5
#     fallback). This is checked and printed at the end.
#   - Runs `kata-runtime check` BEFORE touching k3s; aborts if the check fails.
#   - Backs up k3s containerd config/templates to
#     /var/backups/ccs-containerd/<timestamp>-kata before editing and writes
#     only a marker-delimited block into config-v3.toml.tmpl.
#   - Restarts k3s only if the template changed, waits for node Ready, verifies
#     the kata-qemu handler, and rolls back the template if k3s fails to start.
#   - Labels the node sandbox.microvm=true WITHOUT a taint (single-node fnOS
#     must keep scheduling system/control-plane pods) and applies
#     k8s/microvm/runtimeclass-kata-qemu.yaml when present.
#
# Environment:
#   KATA_VERSION     default 3.14.0
#   KATA_ASSET_DIR   directory containing kata-static-<ver>-amd64.tar.xz
#                    (default: script directory; downloaded to a temp dir if absent)
#   KATA_SHA256      optional expected sha256 of the tarball
#   DATA_DIR         k3s data dir (default /vol2/rancher/k3s)
#   NODE_NAME        node to label (default: single node / local InternalIP match)
#   RUNTIMECLASS_FILE default: <script dir>/runtimeclass-kata-qemu.yaml, then
#                    <script dir>/../../k8s/microvm/runtimeclass-kata-qemu.yaml
#   SKIP_K3S_RESTART=1  write config but do not restart k3s (maintenance only)
set -euo pipefail
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KATA_VERSION="${KATA_VERSION:-3.14.0}"
ASSET_DIR="${KATA_ASSET_DIR:-$HERE}"
DATA_DIR="${DATA_DIR:-/vol2/rancher/k3s}"
CONTAINERD_DIR="$DATA_DIR/agent/etc/containerd"
TEMPLATE_FILE="$CONTAINERD_DIR/config-v3.toml.tmpl"
KATA_CONFIG_DIR="/etc/kata-containers"
KATA_CONFIG="$KATA_CONFIG_DIR/configuration-qemu.toml"
KATA_DEFAULTS="/opt/kata/share/defaults/kata-containers/configuration-qemu.toml"
MARKER_BEGIN="# BEGIN ccs-kata-qemu runtime handler (managed by deploy/fnos/install-kata.sh)"
MARKER_END="# END ccs-kata-qemu runtime handler"

if [ "$(id -u)" -ne 0 ]; then
  echo "run as root: sudo $0" >&2
  exit 1
fi
if [ ! -x /usr/local/bin/k3s ] && ! command -v k3s >/dev/null 2>&1; then
  echo "k3s not found; is this a k3s node?" >&2
  exit 1
fi

echo "==> KVM prerequisites"
[ -e /dev/kvm ] || { echo "ERROR: /dev/kvm not present (enable Intel VT-x/AMD-V)" >&2; exit 1; }
ls -l /dev/kvm
KVM_MODULE=""
if grep -qw vmx /proc/cpuinfo; then
  KVM_MODULE="kvm_intel"
elif grep -qw svm /proc/cpuinfo; then
  KVM_MODULE="kvm_amd"
fi
install -d -m 0755 /etc/modules-load.d
touch /etc/modules-load.d/kata.conf
# xfrm_user is required by Kata's netlink handle (see header); vhost_vsock /
# vhost_net / tun are needed by QEMU/Kata tap + vsock setup after reboot.
for mod in kvm ${KVM_MODULE} vhost_vsock vhost_net tun xfrm_user; do
  [ -n "$mod" ] || continue
  grep -qx "$mod" /etc/modules-load.d/kata.conf || echo "$mod" >> /etc/modules-load.d/kata.conf
  modprobe "$mod" 2>/dev/null || true
done
MODULES_OUT="$(lsmod 2>/dev/null || true)"
if grep -qE '^kvm_(intel|amd)' <<<"$MODULES_OUT"; then
  echo "    KVM module loaded: $(awk '/^kvm_(intel|amd)/ {print $1; exit}' <<<"$MODULES_OUT")"
elif [ -d /sys/module/kvm_intel ] || [ -d /sys/module/kvm_amd ]; then
  echo "    KVM built-in/loaded"
else
  echo "WARN: neither kvm_intel nor kvm_amd module visible; /dev/kvm exists but check KVM support." >&2
fi
if grep -q '^xfrm_user' <<<"$MODULES_OUT"; then
  echo "    xfrm_user module loaded (required by Kata netlink setup)"
else
  echo "WARN: xfrm_user not loaded; Kata may fail with 'protocol not supported' inside pod netns" >&2
fi
echo "    cpu virtualization flags: $(grep -cE '(vmx|svm)' /proc/cpuinfo)"

WORK="$(mktemp -d)"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

TARBALL_NAME="kata-static-${KATA_VERSION}-amd64.tar.xz"
GH_URL="https://github.com/kata-containers/kata-containers/releases/download/${KATA_VERSION}/${TARBALL_NAME}"
TARBALL="$WORK/$TARBALL_NAME"
if [ -s "$ASSET_DIR/$TARBALL_NAME" ]; then
  echo "==> using local $ASSET_DIR/$TARBALL_NAME"
  TARBALL="$ASSET_DIR/$TARBALL_NAME"
else
  echo "==> downloading $TARBALL_NAME"
  curl -fsSL --retry 3 --connect-timeout 15 -o "$TARBALL" "$GH_URL"
fi
if [ -n "${KATA_SHA256:-}" ]; then
  echo "${KATA_SHA256}  ${TARBALL}" | sha256sum -c - >/dev/null
  echo "    sha256 verified"
else
  echo "    sha256: $(sha256sum "$TARBALL" | awk '{print $1}')"
fi

echo "==> extracting Kata $KATA_VERSION to /opt/kata (root ext4)"
tar -xJf "$TARBALL" -C /
[ -x /opt/kata/bin/kata-runtime ] || { echo "ERROR: extraction did not produce /opt/kata/bin/kata-runtime" >&2; exit 1; }
[ -x /opt/kata/bin/qemu-system-x86_64 ] || { echo "ERROR: missing /opt/kata/bin/qemu-system-x86_64" >&2; exit 1; }
[ -x /opt/kata/libexec/virtiofsd ] || { echo "ERROR: missing /opt/kata/libexec/virtiofsd" >&2; exit 1; }

ln -sfn /opt/kata/bin/containerd-shim-kata-v2 /usr/local/bin/containerd-shim-kata-v2
ln -sfn /opt/kata/bin/containerd-shim-kata-v2 /usr/local/bin/containerd-shim-kata-qemu-v2
ln -sfn /opt/kata/bin/kata-runtime /usr/local/bin/kata-runtime
echo "    kata-runtime: $(/opt/kata/bin/kata-runtime --version | head -n 1)"
echo "    qemu:         $(/opt/kata/bin/qemu-system-x86_64 --version | head -n 1)"
echo "    virtiofsd:    $(/opt/kata/libexec/virtiofsd --version 2>&1 | head -n 1)"

STAMP="$(date -u +%Y%m%d%H%M%S)"
BACKUP_DIR="/var/backups/ccs-containerd/${STAMP}-kata"
install -d -m 700 "$BACKUP_DIR"
for f in "$CONTAINERD_DIR/config.toml" "$CONTAINERD_DIR/config-v3.toml.tmpl" \
         "$CONTAINERD_DIR/config.toml.tmpl" "$KATA_CONFIG"; do
  if [ -f "$f" ]; then
    cp -a "$f" "$BACKUP_DIR/$(basename "$f")"
  fi
done
echo "==> backup saved to $BACKUP_DIR"

# Generate deterministic Kata QEMU configuration from bundle defaults.
install -d -m 0755 "$KATA_CONFIG_DIR"
python3 - "$KATA_DEFAULTS" "$KATA_CONFIG" <<'PY'
import sys
src, dst = sys.argv[1:3]
with open(src) as f:
    lines = f.read().splitlines()

overrides = {
    "hypervisor.qemu": {
        "path": '"/opt/kata/bin/qemu-system-x86_64"',
        "kernel": '"/opt/kata/share/kata-containers/vmlinuz.container"',
        "machine_type": '"q35"',
        "default_vcpus": "2",
        "default_maxvcpus": "4",
        "default_memory": "1024",
        "shared_fs": '"virtio-fs"',
        "virtio_fs_daemon": '"/opt/kata/libexec/virtiofsd"',
        "virtio_fs_cache": '"auto"',
        "enable_annotations": '["enable_iommu", "virtio_fs_extra_args", "default_memory", "default_vcpus"]',
    },
    "runtime": {
        "sandbox_cgroup_only": "true",
    },
}

# Replace active `key = ...` lines, track which keys were seen.
seen = {sec: set() for sec in overrides}
section = None
out = []
initrd_done = False
for line in lines:
    stripped = line.strip()
    if stripped.startswith("[") and stripped.endswith("]"):
        section = stripped[1:-1].strip()
        out.append(line)
        continue
    if section in overrides:
        # handle initrd / image pair before generic keys
        if section == "hypervisor.qemu" and (stripped.startswith("image =") or stripped.startswith("image=")):
            out.append('# image disabled by install-kata.sh (initrd boot mode)')
            continue
        if section == "hypervisor.qemu" and (stripped.startswith("# initrd =") or stripped.startswith("initrd =")):
            out.append('initrd = "/opt/kata/share/kata-containers/kata-containers-initrd.img"')
            initrd_done = True
            seen[section].add("initrd")
            continue
        matched = False
        for key, val in overrides[section].items():
            if stripped.startswith(key) and "=" in stripped and stripped.split("=", 1)[0].strip() == key:
                out.append(f"{key} = {val}")
                seen[section].add(key)
                matched = True
                break
        if matched:
            continue
    out.append(line)

# Insert any keys missing from default template at end of their section.
missing = []
for sec, keys in overrides.items():
    for key, val in keys.items():
        if key not in seen[sec]:
            missing.append((sec, key, val))
if missing:
    header = []
    header.append("# Managed by deploy/fnos/install-kata.sh")
    header.append("# Note: Kata 3.14 has no cpu_model key; bundled QEMU 9.1.2 lacks")
    header.append("# x86-64-v3, so CPU model falls back to QEMU default (host).")
    # Append missing keys into the appropriate section by re-walking output.
    for sec, key, val in missing:
        if key == "initrd":
            # ensure an initrd line exists after kernel in hypervisor.qemu
            for i, l in enumerate(out):
                if l.strip().startswith("kernel") and i + 1 <= len(out):
                    out.insert(i + 1, f'initrd = "{val}"')
                    break
        else:
            # find section and insert at its end
            start = None
            for i, l in enumerate(out):
                if l.strip() == f"[{sec}]":
                    start = i
            if start is not None:
                end = len(out)
                for j in range(start + 1, len(out)):
                    if out[j].strip().startswith("["):
                        end = j
                        break
                out.insert(end, f"{key} = {val}")
    header.append("")
    out = header + out

text = "\n".join(out) + "\n"
with open(dst, "w") as f:
    f.write(text)
PY
chmod 0644 "$KATA_CONFIG"
echo "==> wrote $KATA_CONFIG"
grep -nE '^(path|kernel|initrd|image|machine_type|default_vcpus|default_maxvcpus|default_memory|shared_fs|virtio_fs_daemon|virtio_fs_cache|block_device_driver|enable_annotations)' "$KATA_CONFIG" | head -25
grep -n '^sandbox_cgroup_only' "$KATA_CONFIG"

echo "==> kata-runtime check"
set +e
CHECK_OUT="$(/opt/kata/bin/kata-runtime --config "$KATA_CONFIG" check 2>&1)"
CHECK_RC=$?
set -e
echo "$CHECK_OUT"
if [ "$CHECK_RC" -ne 0 ]; then
  echo "ERROR: kata-runtime check failed (exit $CHECK_RC); not touching k3s config." >&2
  exit 1
fi

# k3s trimacl: create/repair the containerd etc dir with an explicit mode.
if [ ! -d "$CONTAINERD_DIR" ]; then
  install -d -m 700 "$CONTAINERD_DIR"
fi

BLOCK="$(cat <<EOF
${MARKER_BEGIN}
[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.kata-qemu]
  runtime_type = "io.containerd.kata-qemu.v2"
  privileged_without_host_devices = true
  pod_annotations = ["io.katacontainers.*"]
[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.kata-qemu.options]
  ConfigPath = "/etc/kata-containers/configuration-qemu.toml"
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
elif [ "$CONFIG_CHANGED" = "1" ] || ! runtime_registered kata-qemu; then
  if ! restart_k3s; then
    echo "ERROR: k3s did not become Ready after containerd config change." >&2
    rollback
    exit 1
  fi
else
  echo "==> config unchanged and kata-qemu already registered; skipping k3s restart"
fi

if ! runtime_registered kata-qemu; then
  echo "ERROR: runtime handler 'kata-qemu' is not visible in crictl info after restart." >&2
  echo "Check: sudo K3S_DATA_DIR=$DATA_DIR crictl info | jq '.config.containerd.runtimes'" >&2
  echo "Backup: $BACKUP_DIR" >&2
  exit 1
fi
echo "==> containerd runtime handler 'kata-qemu' registered"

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
echo "==> labeling node $NODE_NAME sandbox.microvm=true (NO taint on single-node fnOS)"
"${KC[@]}" label node "$NODE_NAME" sandbox.microvm=true --overwrite

RC_FILE="${RUNTIMECLASS_FILE:-}"
if [ -z "$RC_FILE" ]; then
  for candidate in "$HERE/runtimeclass-kata-qemu.yaml" "$HERE/../../k8s/microvm/runtimeclass-kata-qemu.yaml"; do
    if [ -f "$candidate" ]; then RC_FILE="$candidate"; break; fi
  done
fi
if [ -n "$RC_FILE" ] && [ -f "$RC_FILE" ]; then
  echo "==> applying RuntimeClass from $RC_FILE"
  "${KC[@]}" apply -f "$RC_FILE"
else
  echo "WARN: k8s/microvm/runtimeclass-kata-qemu.yaml not found; apply it manually." >&2
fi

# Report CPU model support (decision #5: x86-64-v3 with fallback to host).
CPU_HELP="$(/opt/kata/bin/qemu-system-x86_64 -cpu help 2>/dev/null || true)"
if grep -qw 'x86-64-v3' <<<"$CPU_HELP"; then
  echo "==> qemu cpu model: x86-64-v3 is supported by bundled QEMU"
else
  echo "==> qemu cpu model: x86-64-v3 NOT supported by bundled QEMU $(/opt/kata/bin/qemu-system-x86_64 --version | head -n1 | awk '{print $4}'); using host fallback"
fi

echo "==> node/label check"
"${KC[@]}" get node "$NODE_NAME" -L sandbox.microvm
echo "Kata install complete (backup: $BACKUP_DIR)."
