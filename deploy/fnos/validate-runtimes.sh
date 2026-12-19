#!/usr/bin/env bash
# Validate gVisor (gvisor) and Kata Containers + QEMU (kata-qemu) RuntimeClasses
# on a k3s node using short-lived smoke Pods. Safe to run repeatedly: each smoke
# Pod is unique and cleaned up on exit.
#
# Run on the fnOS node (as the user with kubeconfig, or root):
#   ./validate-runtimes.sh
#
# Environment:
#   VALIDATE_GVISOR=1|0  validate the gvisor RuntimeClass (default 1)
#   VALIDATE_KATA=1|0    validate the kata-qemu RuntimeClass (default 1)
#   SMOKE_IMAGE          image with sh/nslookup/dmesg; default is the busybox
#                        image already imported on fnOS. Override if your cluster
#                        caches busybox under another tag (e.g. busybox:1.36).
#   NS                   namespace for smoke Pods (default default)
#   DNS_TEST_HOST        service name resolved from inside sandboxes
#                        (default ccs-gateway.default.svc.cluster.local)
#   RUN_TIMEOUT          seconds to wait per smoke Pod (default 120)
#   DATA_DIR             k3s data dir (default /vol2/rancher/k3s)
#   GVISOR_TEMPLATE_NAME / KATA_TEMPLATE_NAME  SandboxTemplate names used to
#                        look up the generated NetworkPolicy selector labels
#   NET_*                optional host overrides for NetworkPolicy probes
set -uo pipefail
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

VALIDATE_GVISOR="${VALIDATE_GVISOR:-1}"
VALIDATE_KATA="${VALIDATE_KATA:-1}"
SMOKE_IMAGE="${SMOKE_IMAGE:-docker.io/rancher/mirrored-library-busybox:1.38.0}"
NS="${NS:-default}"
DNS_TEST_HOST="${DNS_TEST_HOST:-ccs-gateway.default.svc.cluster.local}"
RUN_TIMEOUT="${RUN_TIMEOUT:-120}"
DATA_DIR="${DATA_DIR:-/vol2/rancher/k3s}"
GVISOR_TEMPLATE_NAME="${GVISOR_TEMPLATE_NAME:-claude-sandbox-template-gvisor}"
KATA_TEMPLATE_NAME="${KATA_TEMPLATE_NAME:-claude-sandbox-template-kata}"
NET_GATEWAY_HOST="${NET_GATEWAY_HOST:-ccs-gateway.default.svc}"
NET_POSTGRES_HOST="${NET_POSTGRES_HOST:-ccs-postgres.default.svc}"
NET_RUSTFS_HOST="${NET_RUSTFS_HOST:-rustfs.default.svc}"
NET_RUNTIME_AGENT_HOST="${NET_RUNTIME_AGENT_HOST:-ccs-runtime-agent.default.svc}"
NET_PRIVATE_HOST="${NET_PRIVATE_HOST:-192.168.0.112}"
NET_EXTERNAL_HOST="${NET_EXTERNAL_HOST:-api.deepseek.com}"

FAILURES=0
TMPDIR_VAL="$(mktemp -d)"
PODS=()
cleanup() {
  for pod in "${PODS[@]:-}"; do
    [ -n "$pod" ] || continue
    "${KC[@]}" -n "$NS" delete pod "$pod" --ignore-not-found --grace-period=0 --force >/dev/null 2>&1 || true
  done
  rm -rf "$TMPDIR_VAL"
}
trap cleanup EXIT

pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; FAILURES=$((FAILURES + 1)); }
warn() { echo "  WARN: $*"; }
die()  { echo "ERROR: $*" >&2; exit 1; }

# Kubectl invocation: current user kubeconfig first, then sudo k3s.
if command -v kubectl >/dev/null 2>&1 && kubectl get nodes >/dev/null 2>&1; then
  KC=(kubectl)
elif command -v k3s >/dev/null 2>&1 && k3s kubectl get nodes >/dev/null 2>&1; then
  KC=(k3s kubectl)
elif [ -x /usr/local/bin/k3s ] && sudo -n /usr/local/bin/k3s kubectl get nodes >/dev/null 2>&1; then
  KC=(sudo -n /usr/local/bin/k3s kubectl)
else
  die "cannot reach a Kubernetes cluster via kubectl or k3s"
fi

if [ "$(id -u)" -eq 0 ]; then
  AS_ROOT=()
elif sudo -n true >/dev/null 2>&1; then
  AS_ROOT=(sudo -n)
else
  AS_ROOT=()
fi

echo "==> cluster: $("${KC[@]}" config current-context 2>/dev/null || echo k3s)"
echo "==> host kernel: $(uname -r)"

echo "==> host prerequisites"
if [ -e /dev/kvm ]; then
  pass "/dev/kvm present ($(ls -l /dev/kvm | awk '{print $1,$3,$4}'))"
else
  if [ "$VALIDATE_KATA" = "1" ]; then fail "/dev/kvm missing on host"; else warn "/dev/kvm missing"; fi
fi
if [ -c /dev/net/tun ]; then
  pass "/dev/net/tun present ($(ls -l /dev/net/tun | awk '{print $1,$3,$4}'))"
else
  if [ "$VALIDATE_KATA" = "1" ]; then fail "/dev/net/tun missing on host"; else warn "/dev/net/tun missing"; fi
fi
for artifact in /var/lib/ccs-runtime/kata-initrd.img /var/lib/ccs-runtime/image-rootfs.ext4; do
  if "${AS_ROOT[@]}" test -f "$artifact" 2>/dev/null || [ -f "$artifact" ]; then
    sha="$("${AS_ROOT[@]}" sha256sum "$artifact" 2>/dev/null | awk '{print $1}' || sha256sum "$artifact" 2>/dev/null | awk '{print $1}' || true)"
    pass "artifact present: $artifact (sha256=${sha:-unknown})"
  else
    if [ "$VALIDATE_KATA" = "1" ]; then fail "missing runtime-agent artifact: $artifact"; else warn "missing artifact: $artifact"; fi
  fi
done
MODULES_OUT="$(lsmod 2>/dev/null || true)"
if grep -qE '^kvm_(intel|amd)' <<<"$MODULES_OUT"; then
  pass "KVM module loaded: $(awk '/^kvm_(intel|amd)/ {print $1; exit}' <<<"$MODULES_OUT")"
elif [ -d /sys/module/kvm_intel ] || [ -d /sys/module/kvm_amd ]; then
  pass "KVM module present (built-in/loaded)"
else
  warn "no kvm_intel/kvm_amd module visible"
fi
for bin in /usr/local/bin/runsc /usr/local/bin/containerd-shim-runsc-v1 /usr/local/bin/containerd-shim-kata-qemu-v2 /opt/kata/bin/kata-runtime /opt/kata/bin/qemu-system-x86_64; do
  if [ -e "$bin" ]; then pass "binary: $bin"; else
    if { [[ "$bin" == *runsc* ]] && [ "$VALIDATE_GVISOR" = "1" ]; } || { [[ "$bin" == *kata* || "$bin" == *qemu* ]] && [ "$VALIDATE_KATA" = "1" ]; }; then
      fail "missing runtime binary: $bin"
    else
      warn "missing binary: $bin"
    fi
  fi
done
[ -x /usr/local/bin/runsc ] && echo "    $(/usr/local/bin/runsc --version 2>&1 | head -n1)"
[ -x /opt/kata/bin/kata-runtime ] && echo "    $(/opt/kata/bin/kata-runtime --version 2>&1 | head -n1)"
[ -x /opt/kata/bin/qemu-system-x86_64 ] && echo "    $(/opt/kata/bin/qemu-system-x86_64 --version 2>&1 | head -n1)"

echo "==> kernel module persistence"
KATA_MODFILE="${KATA_MODFILE:-/etc/modules-load.d/kata.conf}"
if "${AS_ROOT[@]}" test -f "$KATA_MODFILE" 2>/dev/null || [ -f "$KATA_MODFILE" ]; then
  MODFILE_CONTENT="$("${AS_ROOT[@]}" cat "$KATA_MODFILE" 2>/dev/null || cat "$KATA_MODFILE")"
  for mod in kvm vhost_vsock vhost_net tun xfrm_user; do
    if grep -qx "$mod" <<<"$MODFILE_CONTENT"; then
      pass "module persisted: $mod ($KATA_MODFILE)"
    else
      fail "module not persisted in $KATA_MODFILE: $mod"
    fi
    if grep -qE "^${mod}( |$)" <<<"$MODULES_OUT"; then
      pass "module loaded: $mod"
    else
      fail "module not loaded: $mod"
    fi
  done
  if grep -qE '^kvm_(intel|amd)$' <<<"$MODFILE_CONTENT" || [ -d /sys/module/kvm_intel ] || [ -d /sys/module/kvm_amd ]; then
    pass "kvm_intel/kvm_amd persisted or loaded"
  else
    fail "kvm_intel/kvm_amd neither persisted nor loaded"
  fi
else
  fail "missing module persistence file $KATA_MODFILE"
fi

echo "==> runtime-agent artifacts and supports_memory"
AGENT_TOKEN="$("${KC[@]}" -n default get secret ccs-runtime-agent -o jsonpath='{.data.token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
NODE_IP_ADDR="$("${KC[@]}" get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}' 2>/dev/null || true)"
INFO_JSON=""
if [ -n "$NODE_IP_ADDR" ] && [ -n "$AGENT_TOKEN" ]; then
  INFO_JSON="$(python3 - "$NODE_IP_ADDR" "$AGENT_TOKEN" <<'PY'
import sys, urllib.request
url = f"http://{sys.argv[1]}:9443/v1/runtime/info"
req = urllib.request.Request(url, headers={"Authorization": "Bearer " + sys.argv[2]})
try:
    print(urllib.request.urlopen(req, timeout=5).read().decode())
except Exception:
    print("")
PY
)"
fi
if [ -n "$INFO_JSON" ]; then
  if python3 - "$INFO_JSON" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
sys.exit(0 if (d.get("supports_memory") or {}).get("gvisor") is True else 1)
PY
  then
    pass "runtime-agent advertises supports_memory.gvisor=true"
  else
    fail "runtime-agent does not advertise supports_memory.gvisor=true"
  fi
  if [ "$VALIDATE_KATA" = "1" ]; then
    if python3 - "$INFO_JSON" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
sys.exit(0 if (d.get("supports_memory") or {}).get("kata-qemu") is True else 1)
PY
    then
      pass "runtime-agent advertises supports_memory[kata-qemu]=true"
    else
      fail "runtime-agent does not advertise supports_memory[kata-qemu]=true"
    fi
  fi
  python3 - "$INFO_JSON" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
print("    runtime_versions:", json.dumps(d.get("runtime_versions", {})))
print("    supports_memory:", json.dumps(d.get("supports_memory", {})))
PY
else
  fail "could not query runtime-agent /v1/runtime/info (node=${NODE_IP_ADDR:-unknown})"
fi

echo "==> containerd snapshot rootfs permissions (fnOS trimacl)"
SNAP_ROOT="${DATA_DIR}/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots"
if "${AS_ROOT[@]}" test -d "$SNAP_ROOT" 2>/dev/null; then
  snap_mode="$("${AS_ROOT[@]}" stat -c %a "$SNAP_ROOT" 2>/dev/null || true)"
  if [ "$snap_mode" = "755" ]; then
    pass "containerd snapshots dir is 0755 ($SNAP_ROOT)"
  else
    fail "containerd snapshots dir mode is '${snap_mode:-unknown}', expected 0755 (fnOS trimacl rootfs issue)"
  fi
  bad_fs="$("${AS_ROOT[@]}" find "$SNAP_ROOT" -maxdepth 2 -type d -name fs -printf '%m\n' 2>/dev/null | awk '$1 != "755" {c++} END {print c+0}')"
  if [ "${bad_fs:-0}" = "0" ]; then
    pass "all containerd snapshot fs roots are 0755"
  else
    fail "${bad_fs} containerd snapshot fs root(s) are not 0755 (non-root gVisor/Kata pods will fail)"
  fi
else
  warn "containerd snapshots dir not found at $SNAP_ROOT"
fi

echo "==> nodes and existing workloads health"
NODE_TOTAL=$("${KC[@]}" get nodes --no-headers 2>/dev/null | wc -l | tr -d ' ')
NODE_READY=$("${KC[@]}" get nodes --no-headers 2>/dev/null | awk '$2=="Ready"' | wc -l | tr -d ' ')
if [ "$NODE_TOTAL" -gt 0 ] && [ "$NODE_TOTAL" = "$NODE_READY" ]; then
  pass "nodes Ready: $NODE_READY/$NODE_TOTAL"
else
  fail "nodes Ready: $NODE_READY/$NODE_TOTAL"
fi
"${KC[@]}" get nodes -o wide 2>/dev/null || true
# Wait briefly for system/default pods to settle after a containerd/k3s restart.
for _ in $(seq 1 30); do
  not_ok=$("${KC[@]}" get pods -A --no-headers 2>/dev/null | awk '
    $4 != "Running" && $4 != "Completed" && $4 != "Succeeded" {c++} END {print c+0}')
  # Also count non-ready containers among Running pods.
  unready=$("${KC[@]}" get pods -A --no-headers 2>/dev/null | awk '
    $4 == "Running" {split($3, a, "/"); if (a[1] != a[2]) c++} END {print c+0}')
  [ "$not_ok" = "0" ] && [ "$unready" = "0" ] && break
  sleep 2
done
BAD_PODS=$("${KC[@]}" get pods -A --no-headers 2>/dev/null | awk '
  ($4 != "Running" && $4 != "Completed" && $4 != "Succeeded") {
    print $1"/"$2" "$3" "$4; next
  }
  ($4 == "Running") {
    split($3, a, "/"); if (a[1] != a[2]) print $1"/"$2" "$3" "$4
  }')
if [ -z "$BAD_PODS" ]; then
  pass "all cluster Pods Running/Completed and Ready"
else
  fail "unhealthy existing Pods after runtime install:"
  echo "$BAD_PODS" | sed 's/^/    /'
fi
"${KC[@]}" get pods -A -o wide 2>/dev/null | head -n 30 || true

check_runtime_registration() {
  local rc="$1"
  local runtime_name="$2"
  if ! "${KC[@]}" get runtimeclass "$rc" >/dev/null 2>&1; then
    fail "RuntimeClass $rc not found"
    return
  fi
  local handler
  handler="$("${KC[@]}" get runtimeclass "$rc" -o jsonpath='{.handler}' 2>/dev/null || true)"
  if [ "$handler" = "$runtime_name" ]; then
    pass "RuntimeClass $rc handler=$handler"
  else
    fail "RuntimeClass $rc handler='$handler' (expected $runtime_name)"
  fi
  local sel
  sel="$("${KC[@]}" get runtimeclass "$rc" -o jsonpath='{.scheduling.nodeSelector}' 2>/dev/null || true)"
  echo "    scheduling.nodeSelector: ${sel:-<none>}"

  # Containerd runtime handler check via CRI (k3s crictl needs K3S_DATA_DIR
  # when the k3s data dir is not /var/lib/rancher/k3s).
  if [ -x /usr/local/bin/crictl ] && "${AS_ROOT[@]}" env K3S_DATA_DIR="$DATA_DIR" /usr/local/bin/crictl info >/dev/null 2>&1; then
    if "${AS_ROOT[@]}" env K3S_DATA_DIR="$DATA_DIR" /usr/local/bin/crictl info 2>/dev/null | python3 -c '
import json, sys
name = sys.argv[1]
d = json.load(sys.stdin)
sys.exit(0 if name in d["config"]["containerd"]["runtimes"] else 1)
' "$runtime_name"; then
      pass "containerd runtime handler registered: $runtime_name"
    else
      fail "containerd runtime handler '$runtime_name' missing from crictl info"
    fi
  else
    if grep -q "runtimes\.${runtime_name}'" "$DATA_DIR/agent/etc/containerd/config.toml" 2>/dev/null; then
      pass "containerd config.toml contains runtime '$runtime_name' (crictl unavailable)"
    else
      fail "could not verify containerd runtime handler '$runtime_name'"
    fi
  fi
}

policy_labels_for_template() {
  local template="$1"
  "${KC[@]}" -n "$NS" get networkpolicy -o json 2>/dev/null | python3 -c '
import json, sys
template = sys.argv[1]
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(1)
for item in d.get("items", []):
    meta = item.get("metadata", {})
    owners = [o.get("name", "") for o in meta.get("ownerReferences", [])]
    if template in owners or meta.get("name", "") == template + "-network-policy":
        sel = item.get("spec", {}).get("podSelector", {}).get("matchLabels", {}) or {}
        for k, v in sel.items():
            print(f"{k}={v}")
        sys.exit(0)
sys.exit(1)
' "$template" 2>/dev/null || true
}

build_net_cmd() {
  cat <<EOF
# Allow kube-router to program the new Pod's NetworkPolicy rules before probing.
sleep 3
echo "NETPOL_BEGIN"
if /bin/busybox nc -w 2 100.100.100.100 53 </dev/null >/dev/null 2>&1; then echo "NET_100_64_ALLOWED"; else echo "NET_100_64_BLOCKED"; fi
if /bin/busybox nc -w 2 ${NET_POSTGRES_HOST} 5432 </dev/null >/dev/null 2>&1; then echo "NET_POSTGRES_ALLOWED"; else echo "NET_POSTGRES_BLOCKED"; fi
if /bin/busybox nc -w 2 ${NET_RUSTFS_HOST} 9000 </dev/null >/dev/null 2>&1; then echo "NET_RUSTFS_ALLOWED"; else echo "NET_RUSTFS_BLOCKED"; fi
if /bin/busybox nc -w 2 ${NET_RUNTIME_AGENT_HOST} 9443 </dev/null >/dev/null 2>&1; then echo "NET_RUNTIME_AGENT_ALLOWED"; else echo "NET_RUNTIME_AGENT_BLOCKED"; fi
if /bin/busybox nc -w 2 ${NET_PRIVATE_HOST} 6443 </dev/null >/dev/null 2>&1; then echo "NET_PRIVATE_ALLOWED"; else echo "NET_PRIVATE_BLOCKED"; fi
if /bin/busybox nc -w 2 ${NET_GATEWAY_HOST} 8080 </dev/null >/dev/null 2>&1; then echo "NET_GATEWAY_8080_ALLOWED"; else echo "NET_GATEWAY_8080_BLOCKED"; fi
if /bin/busybox nc -w 2 ${NET_GATEWAY_HOST} 18080 </dev/null >/dev/null 2>&1; then echo "NET_GATEWAY_18080_ALLOWED"; else echo "NET_GATEWAY_18080_BLOCKED"; fi
if /bin/busybox nc -w 3 ${NET_EXTERNAL_HOST} 443 </dev/null >/dev/null 2>&1; then echo "NET_EXTERNAL_ALLOWED"; else echo "NET_EXTERNAL_BLOCKED"; fi
echo "NETPOL_END"
EOF
}

verify_netpolicy() {
  local rc="$1" log="$2"
  for marker in NET_100_64 NET_POSTGRES NET_RUSTFS NET_RUNTIME_AGENT NET_PRIVATE; do
    if grep -q "^${marker}_BLOCKED$" "$log"; then
      pass "$rc NetworkPolicy blocks ${marker#NET_}"
    else
      fail "$rc NetworkPolicy did not block ${marker#NET_}"
    fi
  done
  for marker in NET_GATEWAY_8080 NET_GATEWAY_18080 NET_EXTERNAL; do
    if grep -q "^${marker}_ALLOWED$" "$log"; then
      pass "$rc NetworkPolicy allows ${marker#NET_}"
    else
      fail "$rc NetworkPolicy did not allow ${marker#NET_}"
    fi
  done
}

write_pod_yaml() {
  local file="$1" name="$2" rc="$3" cmd="$4" labels="${5:-}"
  {
    cat <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${name}
  namespace: ${NS}
  labels:
    app: ccs-runtime-validation
EOF
    while IFS='=' read -r lk lv; do
      [ -n "$lk" ] || continue
      printf '    %s: "%s"\n' "$lk" "$lv"
    done <<< "$labels"
    cat <<EOF
spec:
  runtimeClassName: ${rc}
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: smoke
      image: ${SMOKE_IMAGE}
      imagePullPolicy: IfNotPresent
      command:
        - sh
        - -c
        - |
EOF
    printf '%s\n' "$cmd" | sed 's/^/          /'
    cat <<EOF
EOF
  } > "$file"
}

run_smoke_pod() {
  local rc="$1" name="$2" cmd="$3" logfile="$4" labels="${5:-}" phase=""
  write_pod_yaml "$TMPDIR_VAL/${name}.yaml" "$name" "$rc" "$cmd" "$labels"
  "${KC[@]}" -n "$NS" delete pod "$name" --ignore-not-found --grace-period=0 --force >/dev/null 2>&1 || true
  PODS+=("$name")
  echo "==> creating smoke Pod $name (runtimeClassName=$rc, image=$SMOKE_IMAGE)"
  if ! "${KC[@]}" apply -f "$TMPDIR_VAL/${name}.yaml" >/dev/null; then
    echo "ERROR: failed to create smoke Pod $name" >&2
    return 1
  fi
  local deadline=$(( $(date +%s) + RUN_TIMEOUT ))
  local saw_qemu=0 saw_runsc=0
  while [ "$(date +%s)" -lt "$deadline" ]; do
    phase="$("${KC[@]}" -n "$NS" get pod "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    case "$phase" in
      Succeeded|Failed) break ;;
      Running)
        if [ "$rc" = "kata-qemu" ] && pgrep -af 'qemu-system-x86_64' >/dev/null 2>&1; then saw_qemu=1; fi
        if [ "$rc" = "gvisor" ] && pgrep -af 'runsc' >/dev/null 2>&1; then saw_runsc=1; fi
        ;;
    esac
    sleep 0.5
  done
  if [ "$rc" = "kata-qemu" ] && [ "$saw_qemu" = "1" ]; then
    pass "host shows qemu-system-x86_64 process while kata-qemu Pod ran"
  elif [ "$rc" = "kata-qemu" ]; then
    warn "did not observe host qemu-system-x86_64 process while Pod ran"
  fi
  if [ "$rc" = "gvisor" ] && [ "$saw_runsc" = "1" ]; then
    pass "host shows runsc process while gvisor Pod ran"
  fi
  echo "    phase: ${phase:-unknown}"
  if [ "${phase:-}" != "Succeeded" ]; then
    "${KC[@]}" -n "$NS" describe pod "$name" 2>/dev/null | tail -n 25 >&2 || true
    "${KC[@]}" -n "$NS" logs "$name" >"$logfile" 2>/dev/null || true
    return 1
  fi
  "${KC[@]}" -n "$NS" logs "$name" >"$logfile" 2>/dev/null || true
  return 0
}

COMMON_CMD=$(cat <<EOF
echo "UNAME_BEGIN"
uname -a
echo "UNAME_END"
echo "RELEASE_BEGIN"
uname -r
echo "RELEASE_END"
echo "PROC_VERSION_BEGIN"
cat /proc/version
echo "PROC_VERSION_END"
if nslookup ${DNS_TEST_HOST} >/tmp/dns.out 2>&1; then
  echo "DNS_OK"
else
  echo "DNS_FAIL"
fi
head -n 6 /tmp/dns.out 2>/dev/null || true
if mkdir -p /tmp/ccs-mkdir-check 2>/dev/null && rmdir /tmp/ccs-mkdir-check 2>/dev/null; then
  echo "MKDIR_OK"
else
  echo "MKDIR_FAIL"
fi
EOF
)

verify_common() {
  local rc="$1" log="$2"
  local pod_release host_release
  pod_release="$(awk '/^RELEASE_BEGIN$/{f=1;next}/^RELEASE_END$/{f=0}f' "$log" | head -n1 | tr -d '\r')"
  host_release="$(uname -r)"
  echo "    pod kernel release: ${pod_release:-<missing>} (host: $host_release)"
  if [ -n "$pod_release" ] && [ "$pod_release" != "$host_release" ]; then
    pass "$rc guest kernel differs from host kernel ($pod_release != $host_release)"
  else
    fail "$rc guest kernel equals/unknown vs host ($pod_release == $host_release)"
  fi
  if grep -q '^DNS_OK$' "$log"; then
    pass "$rc DNS resolution works for $DNS_TEST_HOST"
  else
    fail "$rc DNS resolution failed for $DNS_TEST_HOST"
  fi
  if grep -q '^MKDIR_OK$' "$log"; then
    pass "$rc /tmp mkdir works (gVisor overlay2 / rootfs sanity)"
  else
    fail "$rc /tmp mkdir failed (check runsc overlay2/rootfs permissions)"
  fi
}

validate_gvisor() {
  echo
  echo "==> [gvisor] RuntimeClass + daemon checks"
  check_runtime_registration gvisor runsc
  if [ -x /usr/local/bin/runsc ]; then
    pass "runsc version: $(/usr/local/bin/runsc --version 2>&1 | head -n1)"
  fi
  if [ -d /usr/local/bin/gvisor-bin ]; then
    pass "gvisor-bin sidecar helpers present (/usr/local/bin/gvisor-bin)"
  else
    warn "gvisor-bin sidecar directory missing (required by newer runsc releases)"
  fi

  local pod="gvisor-smoke-$(date +%s)-$RANDOM" log="$TMPDIR_VAL/gvisor.log"
  local policy_labels net_cmd=""
  policy_labels="$(policy_labels_for_template "$GVISOR_TEMPLATE_NAME" || true)"
  if [ -n "$policy_labels" ]; then
    net_cmd="$(build_net_cmd)"
    echo "    NetworkPolicy selector labels (template $GVISOR_TEMPLATE_NAME): $(tr '\n' ' ' <<<"$policy_labels")"
  else
    warn "no NetworkPolicy found for template $GVISOR_TEMPLATE_NAME; skipping egress assertions"
  fi
  local cmd="${COMMON_CMD}
${net_cmd}
echo \"DMESG_BEGIN\"
dmesg 2>&1 | head -n 8
echo \"DMESG_END\"
echo \"GVISOR_CHECK_DONE\""
  if run_smoke_pod gvisor "$pod" "$cmd" "$log" "$policy_labels"; then
    pass "gvisor smoke Pod succeeded"
    verify_common gvisor "$log"
    echo "    --- pod log ---"
    sed 's/^/    /' "$log"
    if grep -qi 'Starting gVisor' "$log"; then
      pass "gVisor dmesg banner found (Starting gVisor)"
    elif grep -qi 'gvisor' "$log"; then
      pass "gVisor signature found in pod output"
    else
      fail "no gVisor isolation signature (dmesg banner/uname) in pod output"
    fi
    [ -n "$policy_labels" ] && verify_netpolicy gvisor "$log"
  else
    fail "gvisor smoke Pod did not succeed"
    [ -s "$log" ] && sed 's/^/    /' "$log"
  fi
}

validate_kata() {
  echo
  echo "==> [kata-qemu] RuntimeClass + daemon checks"
  check_runtime_registration kata-qemu kata-qemu
  if [ -x /opt/kata/bin/kata-runtime ]; then
    echo "    kata-runtime: $(/opt/kata/bin/kata-runtime --version 2>&1 | head -n1)"
  fi
  if [ -x /opt/kata/bin/qemu-system-x86_64 ]; then
    echo "    qemu: $(/opt/kata/bin/qemu-system-x86_64 --version 2>&1 | head -n1)"
  fi
  if "${AS_ROOT[@]}" test -f /etc/kata-containers/configuration-qemu.toml 2>/dev/null; then
    pass "Kata config present: /etc/kata-containers/configuration-qemu.toml"
  else
    warn "Kata config not readable at /etc/kata-containers/configuration-qemu.toml"
  fi

  local pod="kata-smoke-$(date +%s)-$RANDOM" log="$TMPDIR_VAL/kata.log"
  local policy_labels net_cmd=""
  policy_labels="$(policy_labels_for_template "$KATA_TEMPLATE_NAME" || true)"
  if [ -n "$policy_labels" ]; then
    net_cmd="$(build_net_cmd)"
    echo "    NetworkPolicy selector labels (template $KATA_TEMPLATE_NAME): $(tr '\n' ' ' <<<"$policy_labels")"
  else
    warn "no NetworkPolicy found for template $KATA_TEMPLATE_NAME; skipping egress assertions"
  fi
  local cmd="${COMMON_CMD}
${net_cmd}
echo \"KVM_CHECK_BEGIN\"
if [ -e /dev/kvm ]; then echo KVM_PRESENT; else echo KVM_ABSENT; fi
ls -l /dev/kvm 2>&1 || true
echo \"KVM_CHECK_END\"
echo \"CGROUP_BEGIN\"
cat /proc/1/cgroup 2>/dev/null | head -n 3 || true
echo \"CGROUP_END\"
sleep 2
echo \"KATA_CHECK_DONE\""
  if run_smoke_pod kata-qemu "$pod" "$cmd" "$log" "$policy_labels"; then
    pass "kata-qemu smoke Pod succeeded"
    verify_common kata-qemu "$log"
    echo "    --- pod log ---"
    sed 's/^/    /' "$log"
    if grep -q '^KVM_ABSENT$' "$log"; then
      pass "/dev/kvm is absent inside the Kata guest"
    else
      fail "/dev/kvm is visible inside the Kata guest (expected absent from guest)"
    fi
    [ -n "$policy_labels" ] && verify_netpolicy kata-qemu "$log"
  else
    fail "kata-qemu smoke Pod did not succeed"
    [ -s "$log" ] && sed 's/^/    /' "$log"
  fi
}

if [ "$VALIDATE_GVISOR" = "1" ]; then validate_gvisor; fi
if [ "$VALIDATE_KATA" = "1" ]; then validate_kata; fi

echo
if [ "$FAILURES" -eq 0 ]; then
  echo "OK: runtime validation passed."
  exit 0
else
  echo "FAILED: $FAILURES check(s) failed."
  exit 1
fi
