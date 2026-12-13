FROM node:22-bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive \
    HOME=/home/node \
    NODE_ENV=production \
    CLAUDE_CODE_SUBPROCESS_ENV_SCRUB=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       bubblewrap \
       socat \
       ripgrep \
       ca-certificates \
       git \
       curl \
       jq \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/claude

COPY package.json ./
RUN npm config set registry https://registry.npmmirror.com \
    && npm install --omit=dev --no-audit --no-fund

COPY agent.mjs /opt/claude/agent.mjs
COPY server.mjs /opt/claude/server.mjs
COPY cli.mjs /opt/claude/cli.mjs
COPY harness /opt/claude/harness
COPY claude-run /usr/local/bin/claude-run
COPY entrypoint.sh /usr/local/bin/entrypoint.sh

# Build stamp: `deploy.sh` passes the image tag, so `GET /` reports exactly
# which build a sandbox is running.
ARG BUILD_TAG=dev
RUN echo "$BUILD_TAG" > /opt/claude/build.txt

RUN chmod 755 /usr/local/bin/claude-run /usr/local/bin/entrypoint.sh \
    && mkdir -p /workspace && chown node:node /workspace

USER node

WORKDIR /workspace

# No args: long-running runtime server on :8888 (SDK-compatible).
# With args: one-shot agent run, kept for `docker run image "prompt"`.
EXPOSE 8888
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
