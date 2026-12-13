#!/bin/sh
# One entrypoint: the resident runtime.
#
#   no args        -> HTTP runtime on :8888 (k8s Sandbox / warm pool)
#   --once "..."   -> one-shot turn, then exit (CI / local)
#   "prompt"       -> legacy `docker run image "prompt"` form, mapped to --once
set -e

# With the inner bubblewrap sandbox off, the subprocess env scrub must go too:
# setting CLAUDE_CODE_SUBPROCESS_ENV_SCRUB makes the CLI run every command
# through bwrap regardless of sandbox.enabled, which fails inside a k8s pod.
if [ "${CCS_INNER_SANDBOX:-on}" = "off" ]; then
  unset CLAUDE_CODE_SUBPROCESS_ENV_SCRUB
fi

if [ "$#" -gt 0 ] && [ "$1" != "--once" ]; then
  set -- --once "$@"
fi

exec node /opt/claude/server.mjs "$@"
