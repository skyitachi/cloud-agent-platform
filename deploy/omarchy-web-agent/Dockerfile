FROM node:22-bookworm-slim

# Claude Code CLI is the agent brain; npmmirror keeps the build fast in CN.
RUN npm install -g --registry=https://registry.npmmirror.com @anthropic-ai/claude-code@latest

WORKDIR /app
COPY server.mjs ./server.mjs
COPY public ./public

ENV PORT=80 \
    DATA_DIR=/data \
    ANTHROPIC_BASE_URL=https://api.deepseek.com/anthropic \
    ANTHROPIC_MODEL=deepseek-flash \
    ANTHROPIC_DEFAULT_HAIKU_MODEL=deepseek-flash \
    ANTHROPIC_DEFAULT_SONNET_MODEL=deepseek-flash \
    ANTHROPIC_DEFAULT_OPUS_MODEL=deepseek-v4-pro

EXPOSE 80
CMD ["node", "/app/server.mjs"]
