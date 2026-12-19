#!/usr/bin/env bash
# Build the minimal, reproducible guest initramfs for Kata/QEMU memory sandboxes.
#
# The initramfs contains a static busybox binary plus /init implementing the
# 9-step boot sequence (design §4.3.2):
#   vda (RO base ext4) + vdb (sparse overlay/home ext4) + vdc (workspace ext4)
#   -> guest kernel overlayfs on /newroot -> /tmp tmpfs -> fixed-IP eth0
#   -> resolv.conf + env from kernel cmdline -> switch_root to UID 1000
#   /usr/local/bin/entrypoint.sh (server.mjs).
#
# Usage: scripts/build-kata-initrd.sh [output.img]
# Env:
#   BUSYBOX_BIN   path to a static busybox binary (auto-detected if unset)
#   OUTPUT        output path (default: <repo>/dist/kata-initrd.img or arg 1)
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${1:-${OUTPUT:-$ROOT_DIR/dist/kata-initrd.img}}"
INIT_VERSION="v1"
FIXED_MTIME=1704067200

die() { echo "build-kata-initrd: $*" >&2; exit 1; }

is_static_elf() {
  local f="$1"
  [ -x "$f" ] || return 1
  if command -v file >/dev/null 2>&1; then
    file -L "$f" 2>/dev/null | grep -q 'statically linked' && return 0
    file -L "$f" 2>/dev/null | grep -q 'static-pie linked' && return 0
    return 1
  fi
  if command -v ldd >/dev/null 2>&1; then
    ldd "$f" 2>&1 | grep -q 'not a dynamic executable' && return 0
  fi
  return 1
}

BUSYBOX_BIN="${BUSYBOX_BIN:-}"
if [ -z "$BUSYBOX_BIN" ]; then
  for cand in /usr/bin/busybox /bin/busybox /usr/lib/initramfs-tools/bin/busybox; do
    if is_static_elf "$cand"; then BUSYBOX_BIN="$cand"; break; fi
  done
fi
if [ -z "$BUSYBOX_BIN" ] && command -v docker >/dev/null 2>&1; then
  tmp_bb="$(mktemp -d)"
  cid="$(docker create busybox:1.36 2>/dev/null || docker create busybox:latest)" || die "cannot create busybox docker container"
  docker cp "$cid:/bin/busybox" "$tmp_bb/busybox" >/dev/null
  docker rm -f "$cid" >/dev/null 2>&1 || true
  BUSYBOX_BIN="$tmp_bb/busybox"
  trap 'rm -rf "$tmp_bb"' EXIT
fi
[ -n "$BUSYBOX_BIN" ] || die "no static busybox found; set BUSYBOX_BIN"
is_static_elf "$BUSYBOX_BIN" || die "BUSYBOX_BIN=$BUSYBOX_BIN is not static"
for tool in cpio gzip; do command -v "$tool" >/dev/null 2>&1 || die "$tool is required"; done

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
mkdir -p "$WORK/root"/{bin,sbin,proc,sys,dev,run,tmp,mnt/base,mnt/state,newroot}

cp "$BUSYBOX_BIN" "$WORK/root/bin/busybox"
chmod 0755 "$WORK/root/bin/busybox"
ln -s busybox "$WORK/root/bin/sh"
for app in mount umount mkdir mknod chmod chown cat echo sleep tr cut sed grep awk ip ifconfig switch_root chroot base64 ln ls stat uname; do
  ln -sf busybox "$WORK/root/bin/$app"
done
ln -sf ../bin/busybox "$WORK/root/sbin/mount" 2>/dev/null || true

cat > "$WORK/root/init" <<'INIT_EOF'
#!/bin/sh
# CCS Kata guest minimal init. Version is stamped into /etc/ccs-kata-init-version
# by the build script and echoed on the console for M3-0 verification.
BB=/bin/busybox
export PATH=/bin:/sbin:/usr/bin:/usr/sbin
INIT_VERSION="__CCS_KATA_INIT_VERSION__"

log() { $BB echo "CCS_KATA_INIT[${INIT_VERSION}]: $*"; }
fatal() { log "FATAL: $*"; $BB cat /proc/cmdline 2>/dev/null; exec $BB sleep 3600; }

$BB mkdir -p /proc /sys /dev /run /tmp /mnt/base /mnt/state /newroot
$BB mount -t proc proc /proc || fatal "mount proc"
$BB mount -t sysfs sysfs /sys || fatal "mount sysfs"
$BB mount -t devtmpfs devtmpfs /dev 2>/dev/null || $BB mount -t tmpfs tmpfs /dev || fatal "mount devtmpfs"
$BB mkdir -p /dev/pts /dev/shm
log "version=${INIT_VERSION} kernel=$($BB uname -r)"

CMDLINE="$($BB cat /proc/cmdline 2>/dev/null || true)"
cmdline_val() {
  $BB echo "$CMDLINE" | $BB tr ' ' '\n' | $BB awk -F= -v k="$1" '$1==k {sub(/^[^=]*=/,""); print; exit}'
}

# Wait for virtio-blk devices.
for dev in vda vdb vdc; do
  i=0
  while [ ! -b "/dev/$dev" ] && [ "$i" -lt 100 ]; do $BB sleep 0.05; i=$((i+1)); done
  [ -b "/dev/$dev" ] || fatal "missing /dev/$dev"
done

$BB mount -t ext4 -o ro /dev/vda /mnt/base || fatal "mount vda base rootfs"
$BB mount -t ext4 -o rw,noatime /dev/vdb /mnt/state || fatal "mount vdb overlay-home"
$BB mkdir -p /mnt/state/upper /mnt/state/work /mnt/state/agent-home
$BB chown 1000:1000 /mnt/state/agent-home || true
$BB chmod 0755 /mnt/state/agent-home || true

$BB mkdir -p /newroot
$BB mount -t overlay overlay -o lowerdir=/mnt/base,upperdir=/mnt/state/upper,workdir=/mnt/state/work /newroot || fatal "mount guest overlay"

$BB mkdir -p /newroot/workspace
$BB mount -t ext4 -o rw,noatime /dev/vdc /newroot/workspace || fatal "mount vdc workspace"
$BB rm -rf /newroot/workspace/lost+found || true
$BB chown 1000:1000 /newroot/workspace || true
$BB chmod 0755 /newroot/workspace || true

$BB mkdir -p /newroot/agent-home
$BB mount --bind /mnt/state/agent-home /newroot/agent-home || fatal "bind agent-home"
$BB mkdir -p /newroot/tmp
$BB mount -t tmpfs -o mode=1777,size=256m tmpfs /newroot/tmp || fatal "mount tmpfs /tmp"

# Fixed guest network identity (matches Holder Pod 1:1 NAT).
$BB ip link set lo up || fatal "lo up"
$BB ip addr add 127.0.0.1/8 dev lo 2>/dev/null || true
IFACE=eth0
if [ ! -e "/sys/class/net/$IFACE" ]; then
  for p in /sys/class/net/*; do
    n="${p##*/}"
    if [ "$n" != "lo" ]; then IFACE="$n"; break; fi
  done
fi
[ -e "/sys/class/net/$IFACE" ] || fatal "no network interface"
$BB ip link set "$IFACE" up || fatal "link up $IFACE"
$BB ip addr add 169.254.200.2/30 dev "$IFACE" || fatal "assign guest ip"
$BB ip route add default via 169.254.200.1 || fatal "guest default route"
log "net iface=$IFACE ip=169.254.200.2/30 gw=169.254.200.1"

# Resolv.conf + non-secret env from kernel cmdline.
DNS="$(cmdline_val ccs.dns)"
SEARCH="$(cmdline_val ccs.search)"
NDOTS="$(cmdline_val ccs.ndots)"
ENVB64="$(cmdline_val ccs.env_b64)"
[ -n "$NDOTS" ] || NDOTS=4
RESOLV=/newroot/etc/resolv.conf
$BB mkdir -p /newroot/etc
: > "$RESOLV"
if [ -n "$DNS" ]; then
  for s in $($BB echo "$DNS" | $BB tr ',' ' '); do [ -n "$s" ] && $BB echo "nameserver $s" >> "$RESOLV"; done
else
  $BB echo "nameserver 10.43.0.10" >> "$RESOLV"
fi
if [ -n "$SEARCH" ]; then
  $BB echo "search $($BB echo "$SEARCH" | $BB tr ',' ' ')" >> "$RESOLV"
fi
$BB echo "options ndots:$NDOTS" >> "$RESOLV"
$BB chmod 0644 "$RESOLV"

$BB mkdir -p /newroot/run
: > /newroot/run/ccs-env
if [ -n "$ENVB64" ]; then
  $BB echo "$ENVB64" | $BB base64 -d > /newroot/run/ccs-env 2>/dev/null || true
fi
$BB chmod 0600 /newroot/run/ccs-env || true

cat > /newroot/run/ccs-guest-entry <<'ENTRY_EOF'
#!/bin/sh
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
export HOSTNAME=sandbox
export HOME=/agent-home
export NODE_VERSION=22.24.0
export YARN_VERSION=1.22.22
export NODE_ENV=production
export DEBIAN_FRONTEND=noninteractive
export SANDBOX_BASE_DIR=/workspace
export SANDBOX_EXEC_TIMEOUT_SECONDS=600
export CCS_INNER_SANDBOX=off
export SANDBOX_IDLE_TIMEOUT_SECONDS=0
if [ -f /run/ccs-env ]; then
  while IFS= read -r line; do
    [ -n "$line" ] && export "$line"
  done < /run/ccs-env
fi
cd /workspace || exit 1
if [ -x /usr/bin/setpriv ]; then
  exec /usr/bin/setpriv --reuid=1000 --regid=1000 --clear-groups /usr/local/bin/entrypoint.sh
fi
exec /usr/local/bin/entrypoint.sh
ENTRY_EOF
$BB chmod 0755 /newroot/run/ccs-guest-entry
$BB echo "$INIT_VERSION" > /newroot/etc/ccs-kata-init-version

# Move pseudo filesystems into the new root last (keep /proc,/sys,/dev at
# their normal paths while configuring network and writing resolv.conf).
for d in proc sys dev; do
  $BB mkdir -p "/newroot/$d"
  $BB mount --move "/$d" "/newroot/$d" || fatal "move /$d"
done
$BB mkdir -p /newroot/dev/pts /newroot/dev/shm
$BB mount -t devpts -o newinstance,ptmxmode=0666,mode=0620,gid=5 devpts /newroot/dev/pts 2>/dev/null || $BB mount -t devpts devpts /newroot/dev/pts || true
[ -e /newroot/dev/ptmx ] || $BB ln -s pts/ptmx /newroot/dev/ptmx || true

# Optional preflight/debug hook: when the kernel cmdline carries
# ccs.root_exec_b64=<base64 shell script>, run it as root inside the new root
# before switch_root. Production driver never sets this parameter.
ROOT_EXEC_B64="$(cmdline_val ccs.root_exec_b64)"
if [ -n "$ROOT_EXEC_B64" ]; then
  $BB echo "$ROOT_EXEC_B64" | $BB base64 -d > /newroot/run/ccs-root-exec.sh 2>/dev/null || true
  $BB chmod 0700 /newroot/run/ccs-root-exec.sh
  log "running ccs.root_exec hook"
  $BB chroot /newroot /bin/sh /run/ccs-root-exec.sh || log "ccs.root_exec hook failed"
fi

log "switch_root -> /run/ccs-guest-entry (uid=1000)"
exec $BB switch_root /newroot /run/ccs-guest-entry
INIT_EOF
sed -i "s/__CCS_KATA_INIT_VERSION__/${INIT_VERSION}/g" "$WORK/root/init"
chmod 0755 "$WORK/root/init"

# Deterministic timestamps/ownership in cpio.
find "$WORK/root" -xdev -exec touch -h -d "@${FIXED_MTIME}" {} + 2>/dev/null || true

mkdir -p "$(dirname "$OUT")"
OUT_TMP="${OUT}.tmp.$$"
(
  cd "$WORK/root"
  if find . -print0 | sort -z | cpio --null -o -H newc --owner=0:0 --reproducible > "$WORK/initrd.cpio" 2>/dev/null; then
    :
  else
    find . -print0 | sort -z | cpio --null -o -H newc --owner=0:0 > "$WORK/initrd.cpio" 2>"$WORK/cpio.err" || { cat "$WORK/cpio.err" >&2; exit 1; }
  fi
)
gzip -n -9 -c "$WORK/initrd.cpio" > "$OUT_TMP"
mv "$OUT_TMP" "$OUT"
SHA="$(sha256sum "$OUT" | awk '{print $1}')"
SIZE="$(wc -c < "$OUT")"
echo "built $OUT (version=${INIT_VERSION}, size=${SIZE}, sha256=${SHA})"
echo "$SHA" > "${OUT}.sha256"
