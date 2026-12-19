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

echo "==> importing images ($TAG)"
for f in controller gateway postgres sandbox rustfs; do
  echo "    $f"
  sudo k3s ctr images import "$ASSET_DIR/images/$f.tar" >/dev/null
done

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
ANTHROPIC_AUTH_TOKEN="${ANTHROPIC_AUTH_TOKEN:-mock}"

DB_PASSWORD="$DB_PASSWORD" \
CCS_API_KEY="$CCS_API_KEY" \
RUSTFS_ACCESS_KEY="$RUSTFS_ACCESS_KEY" \
RUSTFS_SECRET_KEY="$RUSTFS_SECRET_KEY" \
CCS_LLM_TOKEN_SECRET="$CCS_LLM_TOKEN_SECRET" \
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
  --dry-run=client -o yaml | "${KC[@]}" apply -f -

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

echo "==> rendering manifests"
sed "s|image: claude-code-sandbox:[^[:space:]]*|image: claude-code-sandbox:$TAG|" \
  "$MAN/sandbox-template.yaml" > "$WORK/sandbox-template.yaml"
sed "s|image: ccs-gateway:[^[:space:]]*|image: ccs-gateway:$TAG|" \
  "$MAN/gateway.yaml" > "$WORK/gateway.yaml"

HARNESS="$HARNESS" LLM_BASE_URL="$LLM_BASE_URL" LLM_MODEL="$LLM_MODEL" \
python3 - "$WORK/sandbox-template.yaml" "$WORK/gateway.yaml" <<'PY'
import os, sys
tmpl, gw = sys.argv[1:3]
harness = os.environ["HARNESS"]
base = os.environ["LLM_BASE_URL"]
model = os.environ["LLM_MODEL"]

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

echo "==> sandbox template + warm pool"
"${KC[@]}" apply -f "$WORK/sandbox-template.yaml" -f "$MAN/warmpool.yaml" >/dev/null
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

echo "==> gateway"
"${KC[@]}" apply -f "$WORK/gateway.yaml" -f "$MAN/gateway-nodeport.yaml" >/dev/null
"${KC[@]}" -n default rollout status deploy/ccs-gateway --timeout=180s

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
