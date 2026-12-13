#!/usr/bin/env bash
set -euo pipefail

HOST_WORKSPACE="${HOST_WORKSPACE:-/home/skyitachi/lab/t3code}"
SETTINGS_FILE="${CLAUDE_SETTINGS_FILE:-$HOME/.claude/settings.json}"
IMAGE="${IMAGE:-claude-code-sandbox:latest}"

if [ ! -d "$HOST_WORKSPACE" ]; then
  echo "workspace not found: $HOST_WORKSPACE" >&2
  exit 1
fi
if [ ! -f "$SETTINGS_FILE" ]; then
  echo "Claude settings not found: $SETTINGS_FILE" >&2
  exit 1
fi

docker_args=(-i)
if [ -t 0 ] && [ -t 1 ]; then
  docker_args+=(-t)
fi

# No args would start the long-running runtime server; default to a one-shot
# prompt instead since this script is the one-shot entry point.
if [ "$#" -eq 0 ]; then
  set -- "列出 /workspace 的顶层目录，并用一句话说明这是什么项目。"
fi

exec docker run --rm "${docker_args[@]}" \
  --name claude-code-sandbox \
  --security-opt seccomp=unconfined \
  --security-opt systempaths=unconfined \
  --user 1000:1000 \
  -v "$HOST_WORKSPACE:/workspace" \
  -v "$SETTINGS_FILE:/config/settings.json:ro" \
  "$IMAGE" "$@"
