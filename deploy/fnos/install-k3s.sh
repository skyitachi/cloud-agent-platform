#!/usr/bin/env bash
# Install a single-node k3s on fnOS.
#
# Run as root on fnOS:
#   sudo ./install-k3s.sh
#
# Expects the artifacts produced by build-assets.sh in this directory
# (k3s, k3s-airgap-images-amd64.tar.zst, install.sh, K3S_VERSION).
#
# fnOS specifics handled here:
#   - /etc/resolv.conf is managed by Tailscale (100.100.100.100), which Pods
#     cannot reach. Pods get a separate resolv.conf with the LAN gateway DNS.
#   - /volN is btrfs mounted with "trimacl". A directory created without an
#     explicit mode is 000 and has no system.trim_acl xattr; every child then
#     inherits 000. k3s's untar relies on the create mode, so the data dir must
#     be created with -m (and the containerd sandbox dir must be 0755 so
#     non-root Pods can read their resolv.conf).
#   - Traefik and ServiceLB are disabled because fnOS already uses :80/:443.
set -euo pipefail
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

ASSET_DIR="${ASSET_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}"
DATA_DIR="${DATA_DIR:-/vol2/rancher/k3s}"
NODE_NAME="${NODE_NAME:-$(hostname -s)}"
NODE_IP="${NODE_IP:-$(ip -4 route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="src"){print $(i+1); exit}}')}"
FLANNEL_IFACE="${FLANNEL_IFACE:-$(ip -4 route show default | awk '{print $5; exit}')}"
DNS_SERVERS="${DNS_SERVERS:-$(ip -4 route show default | awk '{print $3; exit}') 223.5.5.5}"

if [ "$(id -u)" -ne 0 ]; then
  echo "run as root: sudo $0" >&2
  exit 1
fi
[ -n "$NODE_IP" ] || { echo "cannot detect NODE_IP; set NODE_IP=" >&2; exit 1; }
[ -n "$FLANNEL_IFACE" ] || { echo "cannot detect FLANNEL_IFACE; set FLANNEL_IFACE=" >&2; exit 1; }

echo "==> node=$NODE_NAME ip=$NODE_IP iface=$FLANNEL_IFACE data=$DATA_DIR dns=[$DNS_SERVERS]"

echo "==> kernel prerequisites"
install -m 0755 "$ASSET_DIR/k3s" /usr/local/bin/k3s
printf 'br_netfilter\n' > /etc/modules-load.d/k3s.conf
modprobe br_netfilter
cat > /etc/sysctl.d/90-k3s.conf <<'EOF'
net.bridge.bridge-nf-call-iptables=1
net.bridge.bridge-nf-call-ip6tables=1
net.ipv4.ip_forward=1
EOF
sysctl --system >/dev/null

echo "==> pod resolv.conf (host one may be Tailscale-managed)"
{
  for ns in $DNS_SERVERS; do echo "nameserver $ns"; done
  echo "options ndots:5"
} > /etc/resolv.conf.k3s

echo "==> trimacl-safe data directories"
mkdir -m 700 -p "$DATA_DIR"
SANDBOXES="$DATA_DIR/agent/containerd/io.containerd.grpc.v1.cri/sandboxes"
mkdir -p "$SANDBOXES"
chmod 755 "$SANDBOXES"
mkdir -p "$DATA_DIR/agent/images"
cp -f "$ASSET_DIR/k3s-airgap-images-amd64.tar.zst" "$DATA_DIR/agent/images/"

echo "==> installing k3s"
cd "$ASSET_DIR"
INSTALL_K3S_SKIP_DOWNLOAD=true \
INSTALL_K3S_EXEC="server \
  --disable=traefik \
  --disable=servicelb \
  --node-name=$NODE_NAME \
  --node-ip=$NODE_IP \
  --advertise-address=$NODE_IP \
  --flannel-iface=$FLANNEL_IFACE \
  --data-dir=$DATA_DIR \
  --write-kubeconfig-mode=644 \
  --resolv-conf=/etc/resolv.conf.k3s" \
  ./install.sh

echo "==> waiting for node Ready"
for _ in $(seq 1 100); do
  if k3s kubectl get nodes 2>/dev/null | grep -q " $NODE_NAME .* Ready"; then break; fi
  sleep 3
done
k3s kubectl get nodes -o wide

echo "==> waiting for CoreDNS (validates the trimacl sandbox-dir ACL)"
coredns_ready=false
for _ in $(seq 1 60); do
  ready=$(k3s kubectl -n kube-system get pods -l k8s-app=kube-dns \
    -o jsonpath='{.items[0].status.containerStatuses[0].ready}' 2>/dev/null || true)
  if [ "$ready" = "true" ]; then coredns_ready=true; break; fi
  sleep 3
done
k3s kubectl -n kube-system get pods -l k8s-app=kube-dns
if [ "$coredns_ready" != "true" ]; then
  cat >&2 <<EOF
CoreDNS is not Ready.
Check the sandbox resolv.conf mode (must be readable by UID 65532):
  find $DATA_DIR/agent/containerd -name resolv.conf -printf '%m %u:%g %p\n'
Expected: 755 (or at least 644). If it is 700, the trimacl ACL for
$SANDBOXES is wrong; run: chmod 755 $SANDBOXES
EOF
  exit 1
fi

if [ -n "${SUDO_USER:-}" ] && [ "$SUDO_USER" != "root" ]; then
  UHOME="$(getent passwd "$SUDO_USER" | cut -d: -f6)"
  UGROUP="$(id -gn "$SUDO_USER")"
  install -d -m 700 -o "$SUDO_USER" -g "$UGROUP" "$UHOME/.kube"
  install -m 600 -o "$SUDO_USER" -g "$UGROUP" /etc/rancher/k3s/k3s.yaml "$UHOME/.kube/config"
  echo "kubeconfig written to $UHOME/.kube/config"
fi

echo "k3s is ready."
