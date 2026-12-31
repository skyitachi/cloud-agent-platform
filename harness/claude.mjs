// Claude Agent SDK harness adapter.
//
// Exposes one stable boundary to the runtime:
//   runTurn(req, emit, ctx) -> { exitCode, usage, native_id? }
//
// `req` is a platform Canonical TurnRequest; `emit` receives Canonical Events.
// Nothing here knows about HTTP, PostgreSQL, sessions, or tenants.
import fs from "node:fs";
import { query } from "@anthropic-ai/claude-agent-sdk";
import { materializeSkills, skillPrompt } from "./skills.mjs";
import { buildCanUseTool, buildEffectsMcpConfig, buildPreToolUseHook } from "./tool_guard.mjs";

const SETTINGS_PATH = process.env.CLAUDE_SETTINGS_PATH || "/config/settings.json";
const PARTIAL = (process.env.CCS_PARTIAL_MESSAGES || "0") === "1";

export const name = "claude-agent-sdk";

let warnedSettings = false;

function loadLocalSettings() {
  try {
    return JSON.parse(fs.readFileSync(SETTINGS_PATH, "utf8"));
  } catch (err) {
    if (!warnedSettings) {
      console.error(`[harness] cannot read ${SETTINGS_PATH}: ${err.message}; using env/defaults`);
      warnedSettings = true;
    }
    return {};
  }
}

const innerSandbox = (process.env.CCS_INNER_SANDBOX || "on").toLowerCase() !== "off";

function buildSettings(req) {
  const local = loadLocalSettings();
  let denyRead = ["/config", "/home", "/root", "/mnt", "/media", "/srv", "/opt/claude"];
  // Local Docker uses HOME=/home/node; don't deny the agent home we need.
  if (req.agent_home && req.agent_home.startsWith("/home/")) {
    denyRead = denyRead.filter((p) => p !== "/home");
  }

  const settings = {
    ...local,
    permissions: {
      ...(local.permissions || {}),
      allow: [...((local.permissions && local.permissions.allow) || []), "Bash(*)"],
      ask: [...((local.permissions && local.permissions.ask) || []), "Bash(dangerouslyDisableSandbox:true)"],
      blockReadsOutsideWorkingDirectories: true,
      blockWritesOutsideWorkingDirectories: true,
    },
    sandbox: innerSandbox
      ? {
          ...(local.sandbox || {}),
          enabled: true,
          failIfUnavailable: true,
          allowUnsandboxedCommands: false,
          autoAllowBashIfSandboxed: true,
          filesystem: {
            ...((local.sandbox && local.sandbox.filesystem) || {}),
            denyRead,
            allowRead: [req.workspace, req.agent_home, "/tmp"].filter(Boolean),
            allowWrite: [req.workspace, req.agent_home, "/tmp"].filter(Boolean),
          },
          credentials: {
            ...((local.sandbox && local.sandbox.credentials) || {}),
            envVars: [
              { name: "ANTHROPIC_AUTH_TOKEN", mode: "deny" },
              { name: "ANTHROPIC_API_KEY", mode: "deny" },
            ],
          },
        }
      : { ...(local.sandbox || {}), enabled: false },
  };
  if (req.llm) {
    settings.env = {
      ...(settings.env || {}),
      ANTHROPIC_BASE_URL: req.llm.base_url || "",
      ANTHROPIC_AUTH_TOKEN: req.llm.token || "",
    };
    delete settings.env.ANTHROPIC_API_KEY;
  }
  if (!innerSandbox) delete settings.sandbox;
  delete settings.theme;
  return settings;
}

function textOf(message) {
  return (message?.parts || [])
    .filter((p) => p.type === "text")
    .map((p) => p.text || "")
    .join("\n");
}

function buildPrompt(req) {
  const current = textOf(req.input);
  // With a native resume, the SDK already has the transcript; only send the
  // new user message. Without it, replay a compact canonical history.
  if (req.resume?.native_id) return current;
  const history = (req.history || [])
    .map((m) => `${m.role}: ${textOf(m)}`)
    .filter((line) => line.trim() && !line.endsWith(": "))
    .join("\n");
  return history ? `Conversation so far:\n${history}\n\nUser: ${current}` : current;
}

function buildOptions(req, settings, ctx, skillIndex, hooksCtx) {
  const mcpServers = buildEffectsMcpConfig(req);
  const effectsHint = mcpServers
    ? "\n\nFor any external side effects (sending messages, posting webhooks, or notifying external systems), always use the platform_effects MCP tools so calls are recorded and deduplicated via the control-plane outbox."
    : "";
  const options = {
    cwd: req.workspace,
    settings,
    settingSources: ["project"],
    permissionMode: "acceptEdits",
    maxTurns: req.max_turns || 30,
    canUseTool: buildCanUseTool(req),
    hooks: {
      PreToolUse: [{ hooks: [buildPreToolUseHook(req, hooksCtx)] }],
    },
    systemPrompt: {
      type: "preset",
      preset: "claude_code",
      append:
        `You are running inside an isolated container. workspace=${req.workspace}, ` +
        `agent_home=${req.agent_home}. Only read and write files under the workspace. ` +
        `Never attempt to access /config, /home, /root, or any path outside the workspace.` +
        effectsHint +
        (req.system_prompt ? `\n\n${req.system_prompt}` : "") +
        skillPrompt(skillIndex),
    },
  };
  if (mcpServers) options.mcpServers = mcpServers;
  if (innerSandbox) options.sandbox = settings.sandbox;
  if (req.model) options.model = req.model;
  if (req.resume?.native_id) options.resume = req.resume.native_id;
  if (PARTIAL) options.includePartialMessages = true;
  if (ctx?.abortController) options.abortController = ctx.abortController;
  if (Array.isArray(req.policy?.allowed_tools) && req.policy.allowed_tools.length > 0) {
    options.allowedTools = req.policy.allowed_tools;
  }
  return options;
}

function contentToText(content) {
  if (typeof content === "string") return content;
  if (Array.isArray(content)) {
    return content
      .map((b) => (b && b.type === "text" ? b.text : JSON.stringify(b)))
      .join("\n");
  }
  if (content === undefined || content === null) return "";
  return JSON.stringify(content);
}

function usageOf(msg) {
  const u = msg.usage || {};
  return {
    input_tokens: u.input_tokens || 0,
    output_tokens: u.output_tokens || 0,
    cache_read_tokens: u.cache_read_input_tokens || 0,
    cache_write_tokens: u.cache_creation_input_tokens || 0,
  };
}

export async function runTurn(req, emit, ctx = {}) {
  let seq = 0;
  let terminal = false;
  let sawTextDelta = false;
  let sawThinkingDelta = false;
  let nativeSessionId = "";
  let pendingApproval = null;

  const emitEvent = (kind, data) =>
    emit({
      seq: ++seq,
      session_id: req.session_id,
      turn_id: req.turn_id,
      kind,
      data,
      at: new Date().toISOString(),
    });

  const prevHome = process.env.HOME;
  if (req.agent_home) process.env.HOME = req.agent_home;

  // The control plane supplies a per-turn token and proxy URL. The real
  // provider key never enters the sandbox.
  const prevLLMEnv = {
    base: process.env.ANTHROPIC_BASE_URL,
    token: process.env.ANTHROPIC_AUTH_TOKEN,
    key: process.env.ANTHROPIC_API_KEY,
  };
  if (req.llm?.base_url) process.env.ANTHROPIC_BASE_URL = req.llm.base_url;
  if (req.llm?.token) process.env.ANTHROPIC_AUTH_TOKEN = req.llm.token;
  if (req.llm) delete process.env.ANTHROPIC_API_KEY;

  emitEvent("turn.started", { turn_id: req.turn_id, harness: name });

  try {
    const prompt = buildPrompt(req);
    const settings = buildSettings(req);
    const skillIndex = materializeSkills(req);
    const options = buildOptions(req, settings, ctx, skillIndex, {
      onPendingApproval(apr) {
        if (!pendingApproval) {
          pendingApproval = apr;
          emitEvent("approval.required", {
            approval_id: apr.approval_id,
            tool_use_id: apr.tool_use_id || "",
            tool_name: apr.tool_name,
            tool_input: apr.tool_input ?? {},
            rule: apr.rule || "",
            kind: apr.kind || "tool",
            reason: apr.reason || "",
          });
        }
      },
    });

    for await (const message of query({ prompt, options })) {
      if (message.type === "system" && message.subtype === "init") {
        if (message.session_id) nativeSessionId = message.session_id;
        console.error(`[init] model=${message.model} session=${message.session_id}`);
        continue;
      }

      if (message.type === "stream_event" && PARTIAL) {
        const ev = message.event || {};
        if (ev.type === "content_block_delta") {
          const delta = ev.delta || {};
          if (delta.type === "text_delta" && delta.text) {
            sawTextDelta = true;
            emitEvent("assistant.text.delta", { text: delta.text });
          } else if (delta.type === "thinking_delta" && delta.thinking) {
            sawThinkingDelta = true;
            emitEvent("assistant.reasoning.delta", { text: delta.thinking });
          }
        }
        continue;
      }

      if (message.type === "assistant") {
        for (const block of message.message?.content || []) {
          if (block.type === "text") {
            if (!PARTIAL || !sawTextDelta) emitEvent("assistant.text.delta", { text: block.text });
          } else if (block.type === "thinking") {
            if (!PARTIAL || !sawThinkingDelta) {
              emitEvent("assistant.reasoning.delta", { text: block.thinking });
            }
          } else if (block.type === "tool_use") {
            emitEvent("tool.started", {
              call_id: block.id,
              name: block.name,
              args: block.input ?? {},
            });
          }
        }
        continue;
      }

      if (message.type === "user") {
        const content = message.message?.content;
        if (Array.isArray(content)) {
          for (const block of content) {
            if (block.type === "tool_result") {
              emitEvent("tool.completed", {
                call_id: block.tool_use_id,
                status: block.is_error ? "error" : "ok",
                output: contentToText(block.content),
              });
            }
          }
        }
        continue;
      }

      if (message.type === "result" && !terminal) {
        terminal = true;
        const usage = usageOf(message);
        const resolvedNativeID = message.session_id || nativeSessionId || "";
        if (pendingApproval) {
          emitEvent("turn.waiting_approval", {
            approval_id: pendingApproval.approval_id,
            tool_use_id: pendingApproval.tool_use_id || "",
            tool_name: pendingApproval.tool_name,
            rule: pendingApproval.rule || "",
            kind: pendingApproval.kind || "tool",
            usage,
            exit_code: 0,
            native_id: resolvedNativeID,
          });
          return {
            exitCode: 0,
            usage,
            native_id: resolvedNativeID,
            waiting_approval: true,
            approval_id: pendingApproval.approval_id,
          };
        }
        if (message.is_error) {
          emitEvent("turn.failed", {
            message: message.result || message.subtype || "turn failed",
            usage,
            exit_code: 1,
          });
          return { exitCode: 1, usage, error: message.result || message.subtype };
        }
        emitEvent("turn.completed", {
          result: message.result || "",
          usage,
          exit_code: 0,
          native_id: resolvedNativeID,
        });
        return { exitCode: 0, usage, native_id: resolvedNativeID };
      }
    }

    if (!terminal) {
      if (pendingApproval) {
        terminal = true;
        emitEvent("turn.waiting_approval", {
          approval_id: pendingApproval.approval_id,
          tool_use_id: pendingApproval.tool_use_id || "",
          tool_name: pendingApproval.tool_name,
          rule: pendingApproval.rule || "",
          kind: pendingApproval.kind || "tool",
          usage: {},
          exit_code: 0,
          native_id: nativeSessionId,
        });
        return {
          exitCode: 0,
          usage: {},
          native_id: nativeSessionId,
          waiting_approval: true,
          approval_id: pendingApproval.approval_id,
        };
      }
      emitEvent("turn.failed", { message: "stream ended without a result" });
      return { exitCode: 1, usage: {}, error: "stream ended without a result" };
    }
    return { exitCode: 0, usage: {} };
  } catch (err) {
    if (ctx?.abortController?.signal?.aborted || err?.name === "AbortError") {
      if (!terminal) emitEvent("turn.canceled", { message: "canceled" });
      return { exitCode: 130, usage: {}, error: "canceled" };
    }
    if (!terminal) emitEvent("turn.failed", { message: String(err?.message || err) });
    return { exitCode: 1, usage: {}, error: String(err?.message || err) };
  } finally {
    process.env.HOME = prevHome;
    if (prevLLMEnv.base === undefined) delete process.env.ANTHROPIC_BASE_URL;
    else process.env.ANTHROPIC_BASE_URL = prevLLMEnv.base;
    if (prevLLMEnv.token === undefined) delete process.env.ANTHROPIC_AUTH_TOKEN;
    else process.env.ANTHROPIC_AUTH_TOKEN = prevLLMEnv.token;
    if (prevLLMEnv.key === undefined) delete process.env.ANTHROPIC_API_KEY;
    else process.env.ANTHROPIC_API_KEY = prevLLMEnv.key;
  }
}
