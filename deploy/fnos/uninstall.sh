#!/usr/bin/env bash
# Remove the k3s install and the fnOS-specific configuration added by
# install-k3s.sh. This is destructive: it deletes all cluster state.
#
#   sudo ./uninstall.sh --yes
#
# The repository, ~/fnos-deploy and ~/.kube/config are left in place.
set -euo pipefail
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

DATA_DIR="${DATA_DIR:-/vol2/rancher/k3s}"
if [ "${1:-}" != "--yes" ]; then
  echo "usage: sudo $0 --yes" >&2
  exit 1
fi
case "$DATA_DIR" in
  */rancher/k3s) ;;
  *) echo "refusing to delete unexpected DATA_DIR: $DATA_DIR" >&2; exit 1 ;;
esac

if [ -x /usr/local/bin/k3s-uninstall.sh ]; then
  echo "==> running k3s-uninstall.sh"
  /usr/local/bin/k3s-uninstall.sh
fi

echo "==> removing $DATA_DIR"
rm -rf "$DATA_DIR"

echo "==> removing fnOS-specific config"
rm -f /etc/resolv.conf.k3s
rm -f /etc/modules-load.d/k3s.conf
rm -f /etc/sysctl.d/90-k3s.conf
sysctl --system >/dev/null 2>&1 || true

echo "done. ~/.kube/config and ~/fnos-deploy were left in place."
