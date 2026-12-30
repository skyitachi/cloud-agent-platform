#!/usr/bin/env bash
# Deploy the web chat agent (chat UI + Claude Code runtime) to the Omarchy
# Agent Substrate cluster as an Actor.
#
#   ./deploy.sh              build image, push to kind registry, create
#                            atespace/workerpool/template/actor/egress policy
#   ./deploy.sh --serve      also run `kubectl ate proxy` on 0.0.0.0:8095
#
# Env:
#   ANTHROPIC_API_KEY   DeepSeek token (default: read from ~/.claude/settings.json)
#   KO_DOCKER_REPO      image registry (default localhost:5001)
#   KCTX                kube context (default kind-substrate)
set -euo pipefail
cd "$(dirname "$0")"

export PATH="$HOME/.local/bin:$HOME/.local/go/bin:$HOME/go/bin:$PATH"
KCTX="${KCTX:-kind-substrate}"
REPO="${KO_DOCKER_REPO:-localhost:5001}"
ATESPACE="web-agent-demo"
TEMPLATE="web-agent-chat"
ACTOR="chat-1"
IMAGE_NAME="web-agent-chat"
TAG="build-$(date +%s)"
SERVE=0
[ "${1:-}" = "--serve" ] && SERVE=1

kctl() { kubectl --context "$KCTX" "$@"; }
ate() { kubectl ate --context "$KCTX" "$@"; }

TOKEN="${ANTHROPIC_API_KEY:-}"
if [ -z "$TOKEN" ]; then
  TOKEN="$(python3 -c 'import json,os;print(json.load(open(os.path.expanduser("~/.claude/settings.json")))["env"]["ANTHROPIC_AUTH_TOKEN"])')"
fi
if [ -z "$TOKEN" ]; then
  echo "ANTHROPIC_API_KEY is required (or configure ~/.claude/settings.json)" >&2
  exit 1
fi

echo "[1/6] building and pushing $REPO/$IMAGE_NAME:$TAG"
META="$(mktemp)"
trap 'rm -f "$META" /tmp/web-agent-pool.yaml /tmp/web-agent-template.yaml' EXIT
docker buildx build --push --platform linux/amd64 --metadata-file "$META" \
  -t "$REPO/$IMAGE_NAME:$TAG" . >/dev/null
DIGEST="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["containerimage.digest"])' "$META")"
IMAGE="$REPO/$IMAGE_NAME@$DIGEST"
echo "      image: $IMAGE"

echo "[2/6] namespace + workerpool"
WORKER_IMAGE="$(kctl get workerpool -n claude-multiplex-demo claude-workerpool -o jsonpath='{.spec.workerImage}' 2>/dev/null || true)"
if [ -z "$WORKER_IMAGE" ]; then
  WORKER_IMAGE="$REPO/ateworker-gvisor:latest"
fi
python3 - "$WORKER_IMAGE" <<'PY' > /tmp/web-agent-pool.yaml
import sys
print(open("k8s/pool.yaml").read().replace("${WORKER_IMAGE}", sys.argv[1]))
PY
kctl apply -f /tmp/web-agent-pool.yaml
kctl -n "$ATESPACE" rollout status deployment/web-agent-pool --timeout=180s

echo "[3/6] atespace $ATESPACE"
ate create atespace "$ATESPACE" >/dev/null 2>&1 || true

echo "[4/6] actor template $TEMPLATE"
if ate get actor-template "$TEMPLATE" -a "$ATESPACE" >/dev/null 2>&1; then
  echo "      template exists; deleting and recreating (templates are immutable)"
  ate delete actor-template "$TEMPLATE" -a "$ATESPACE" >/dev/null 2>&1 || true
fi
python3 - "$IMAGE" "$TOKEN" <<'PY' > /tmp/web-agent-template.yaml
import sys
s = open("k8s/template.yaml").read()
s = s.replace("${IMAGE}", sys.argv[1]).replace("${ANTHROPIC_API_KEY}", sys.argv[2])
print(s)
PY
ate create actor-template -f /tmp/web-agent-template.yaml

echo "[5/6] waiting for golden snapshot..."
GOLDEN=""
for _ in $(seq 1 60); do
  GOLDEN="$(ate get actor-template "$TEMPLATE" -a "$ATESPACE" -o yaml 2>/dev/null | python3 -c '
import sys, re
s = sys.stdin.read()
m = re.search(r"goldenTag:\s*\n\s*atespace:.*\n\s*name:\s*(\S+)", s)
print(m.group(1) if m else "")
' || true)"
  if [ -n "$GOLDEN" ]; then break; fi
  ERR="$(ate get actor-template "$TEMPLATE" -a "$ATESPACE" -o yaml 2>/dev/null | grep -i "errorMessage" || true)"
  if [ -n "$ERR" ]; then echo "      template failed: $ERR" >&2; exit 1; fi
  sleep 3
done
if [ -z "$GOLDEN" ]; then
  echo "      timed out waiting for golden snapshot" >&2
  exit 1
fi
echo "      golden tag: $GOLDEN"

echo "[6/6] actor $ACTOR + egress policy"
if ! ate get actor "$ACTOR" -a "$ATESPACE" >/dev/null 2>&1; then
  ate create actor "$ACTOR" -a "$ATESPACE" --template "$TEMPLATE"
fi
ate create egress-policy "$ACTOR" -a "$ATESPACE" -f k8s/egress.yaml >/dev/null 2>&1 || \
  echo "      egress policy already exists; keeping it"

echo
echo "deployed: actor $ATESPACE/$ACTOR"
echo "serve:    kubectl ate --context $KCTX proxy actor $ACTOR -a $ATESPACE 8095:80 --address 0.0.0.0"
if [ "$SERVE" = "1" ]; then
  exec kubectl ate --context "$KCTX" proxy actor "$ACTOR" -a "$ATESPACE" 8095:80 --address 0.0.0.0
fi
