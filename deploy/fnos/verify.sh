#!/usr/bin/env bash
# End-to-end smoke test: create a session, run one turn, print the result.
#
#   ./verify.sh
#   PROMPT='只回复两个字：收到' ./verify.sh
#   BASE_URL=http://192.168.0.112:30080 CCS_API_KEY=... ./verify.sh
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ASSET_DIR="${ASSET_DIR:-$HERE}"
if [ -f "$ASSET_DIR/credentials.env" ]; then
  # shellcheck disable=SC1091
  . "$ASSET_DIR/credentials.env"
fi

BASE_URL="${BASE_URL:-http://${NODE_IP:-127.0.0.1}:${NODEPORT:-30080}}"
if [ -z "${CCS_API_KEY:-}" ]; then
  CCS_API_KEY="$(kubectl -n default get secret ccs-gateway-auth -o jsonpath='{.data.api-key}' | base64 -d)"
fi
PROMPT="${PROMPT:-只回复两个字：收到}"

echo "==> health: $BASE_URL"
curl -fsS "$BASE_URL/healthz"; echo

echo "==> create session"
RESP="$(curl -fsS -X POST "$BASE_URL/v1/sessions" \
  -H "X-API-Key: $CCS_API_KEY" -H 'Content-Type: application/json' \
  -d '{"agent_id":"agent_dev","title":"fnos smoke"}')"
echo "$RESP"
SID="$(printf '%s' "$RESP" | python3 -c 'import sys,json; print(json.load(sys.stdin)["session_id"])')"

echo "==> submit turn: $PROMPT"
TRESP="$(curl -fsS -X POST "$BASE_URL/v1/sessions/$SID/turns" \
  -H "X-API-Key: $CCS_API_KEY" -H 'Content-Type: application/json' \
  -d "$(python3 -c 'import json,sys; print(json.dumps({"client_msg_id":"verify-1","message":{"parts":[{"type":"text","text":sys.argv[1]}]}}))' "$PROMPT")")"
echo "$TRESP"
TID="$(printf '%s' "$TRESP" | python3 -c 'import sys,json; print(json.load(sys.stdin)["turn_id"])')"

echo "==> waiting for the assistant message"
ok=false
for i in $(seq 1 60); do
  OUT="$(curl -fsS "$BASE_URL/v1/sessions/$SID" -H "X-API-Key: $CCS_API_KEY")"
  if printf '%s' "$OUT" | TID="$TID" python3 -c '
import os, sys, json
d = json.load(sys.stdin)
sys.exit(0 if any(m["role"] == "assistant" and m["turn_id"] == os.environ["TID"] for m in d["messages"]) else 1)
'; then
    ok=true
    echo "    completed after ~$((i * 3))s"
    break
  fi
  sleep 3
done

printf '%s\n' "$OUT" | python3 -c '
import sys, json
d = json.load(sys.stdin)
for m in d["messages"]:
    role = m["role"]
    text = "".join(p.get("text", "") for p in m.get("parts", []) if p.get("type") == "text")
    print(f"{role:9} | {text[:300]}")
'

if [ "$ok" != "true" ]; then
  echo "turn did not complete; recent events:" >&2
  curl -sSN --max-time 5 "$BASE_URL/v1/sessions/$SID/events" -H "X-API-Key: $CCS_API_KEY" >&2 || true
  exit 1
fi
