// Control-plane side-effect routing, approval suspend/resume gating, and tool
// guard for @anthropic-ai/claude-agent-sdk.
//
// Guarantees that:
//   1) Side-effectful external actions flow through the platform's transactional
//      outbox (/internal/mcp) rather than ad-hoc Bash network mutations.
//   2) Agent policy.approval_required suspends the turn durably via
//      POST /internal/approvals and returns { continue: false } so the sandbox
//      Pod is immediately released instead of blocking while waiting for a human.
//   3) Resumed turns carry single-use ApprovedCall grants matched by canonical
//      JSON SHA-256 hash so only the exact approved tool + input can run once.
import crypto from "node:crypto";

export function buildEffectsMcpConfig(req) {
  const url = String(req?.effects?.mcp_url || "").trim();
  const token = String(req?.effects?.token || "").trim();
  if (!url || !token) return null;
  return {
    platform_effects: {
      type: "http",
      url,
      headers: {
        Authorization: `Bearer ${token}`,
      },
    },
  };
}

function canonicalize(value) {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return "[" + value.map((v) => canonicalize(v === undefined ? null : v)).join(",") + "]";
  }
  const keys = Object.keys(value)
    .filter((k) => value[k] !== undefined)
    .sort();
  return "{" + keys.map((k) => JSON.stringify(k) + ":" + canonicalize(value[k])).join(",") + "}";
}

// hashToolInput matches Go's contracts.HashToolInput (sorted keys, compact JSON, SHA-256 hex).
export function hashToolInput(input) {
  const normalized = input && typeof input === "object" ? input : {};
  const canon = canonicalize(normalized);
  return crypto.createHash("sha256").update(canon, "utf8").digest("hex");
}

function matchesPattern(pattern, target) {
  const p = String(pattern || "").trim();
  if (!p) return false;
  if (p === "*" || p === target) return true;
  if (p.endsWith("*")) {
    return target.startsWith(p.slice(0, -1));
  }
  return false;
}

function normalizeToolName(toolName) {
  const raw = String(toolName || "").trim();
  const stripped = raw.startsWith("mcp__platform_effects__")
    ? raw.slice("mcp__platform_effects__".length)
    : raw;
  return { raw, stripped };
}

function matchesApprovalRule(rule, toolName, input) {
  const r = String(rule || "").trim();
  if (!r) return false;
  const { raw, stripped } = normalizeToolName(toolName);

  // Support Bash(<command-prefix>) rules such as "Bash(git push)" or "Bash(rm -rf*)".
  const bashMatch = /^Bash\((.+)\)$/.exec(r);
  if (bashMatch) {
    if (raw !== "Bash") return false;
    const cmd = String(input?.command || "").trim();
    const inner = bashMatch[1].trim();
    if (inner === "*") return true;
    if (inner.endsWith("*")) return cmd.startsWith(inner.slice(0, -1));
    return cmd === inner || cmd.startsWith(inner + " ");
  }

  return matchesPattern(r, raw) || matchesPattern(r, stripped);
}

// Detect obvious outbound HTTP mutation commands from Bash targeting external
// (non-loopback) hosts so models use the idempotent platform_effects MCP tools.
export function isDirectExternalHttpMutation(command) {
  const cmd = String(command || "");
  if (!/\b(curl|wget|httpie|http)\b/i.test(cmd)) return false;

  const isMutation =
    /(?:^|\s)(?:-X|--request)\s+['"]?(POST|PUT|PATCH|DELETE)\b/i.test(cmd) ||
    /(?:^|\s)(?:-d|--data(?:-raw|-binary|-urlencode)?|--json|-F|--form|--post-data|--post-file)\b/i.test(cmd);
  if (!isMutation) return false;

  const urls = cmd.match(/https?:\/\/[^\s'"]+/gi) || [];
  if (urls.length === 0) return false;
  for (const rawURL of urls) {
    try {
      const host = new URL(rawURL).hostname.toLowerCase();
      if (host !== "localhost" && host !== "127.0.0.1" && host !== "::1" && host !== "[::1]") {
        return true;
      }
    } catch {
      return true;
    }
  }
  return false;
}

function createGrantTracker(req) {
  const grants = (Array.isArray(req?.approved_calls) ? req.approved_calls : []).map((g) => ({
    approval_id: String(g?.approval_id || ""),
    tool_name: String(g?.tool_name || ""),
    input_hash: String(g?.input_hash || (g?.tool_input ? hashToolInput(g.tool_input) : "")),
    consumed: false,
  }));

  return function consumeApprovedGrant(toolName, toolInput) {
    if (grants.length === 0) return null;
    const { raw, stripped } = normalizeToolName(toolName);
    const hash = hashToolInput(toolInput);
    for (const g of grants) {
      if (g.consumed) continue;
      if ((g.tool_name === raw || g.tool_name === stripped) && g.input_hash === hash) {
        g.consumed = true;
        return g;
      }
    }
    return null;
  };
}

function findMatchingApprovalRule(approvalRules, toolName, input) {
  for (const rule of approvalRules) {
    if (matchesApprovalRule(rule, toolName, input)) {
      return rule;
    }
  }
  return "";
}

async function registerApproval(req, { toolUseID, toolName, toolInput, rule, kind, reason }, fetchFn = globalThis.fetch) {
  const url = String(req?.effects?.approvals_url || "").trim();
  const token = String(req?.effects?.token || "").trim();
  if (!url || !token || typeof fetchFn !== "function") {
    return null;
  }
  const res = await fetchFn(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      tool_use_id: String(toolUseID || ""),
      tool_name: toolName,
      tool_input: toolInput && typeof toolInput === "object" ? toolInput : {},
      rule,
      kind,
      reason,
    }),
  });
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`register approval HTTP ${res.status}: ${text.slice(0, 200)}`);
  }
  const data = await res.json();
  return data.approval || { approval_id: data.approval_id, tool_name: toolName, tool_input: toolInput, rule, kind, reason };
}

export function buildCanUseTool(req) {
  const approvalRules = Array.isArray(req?.policy?.approval_required)
    ? req.policy.approval_required
    : [];
  const hasEffectsGateway = Boolean(req?.effects?.mcp_url && req?.effects?.token);
  const consumeGrant = createGrantTracker(req);

  return async function canUseTool(toolName, input) {
    if (consumeGrant(toolName, input)) {
      return { behavior: "allow", updatedInput: input };
    }

    const matchedRule = findMatchingApprovalRule(approvalRules, toolName, input);
    if (matchedRule) {
      return {
        behavior: "deny",
        message: `Tool "${toolName}" is gated by approval_required rule "${matchedRule}" and cannot run unattended without explicit human approval.`,
      };
    }

    if (toolName === "Bash" && hasEffectsGateway) {
      const cmd = String(input?.command || "");
      if (isDirectExternalHttpMutation(cmd)) {
        return {
          behavior: "deny",
          message:
            "Direct outbound HTTP mutations from Bash bypass the platform transactional outbox. " +
            "Use the platform_effects MCP tools (such as webhook_post or feishu_send_message) instead.",
        };
      }
    }

    return {
      behavior: "allow",
      updatedInput: input,
    };
  };
}

// Step-1 PreToolUse hook callback for @anthropic-ai/claude-agent-sdk.
// Unlike canUseTool (Step 6), PreToolUse runs BEFORE permissions.allow ("Bash(*)"),
// autoAllowBashIfSandboxed, and permissionMode ("acceptEdits"), so denials and
// approval suspensions cannot be silently bypassed by earlier auto-allow rules.
// It also enforces single-use approved_calls grants on resumed turns and injects
// Claude's per-call tool_use_id as idempotency_key for platform_effects MCP tools.
export function buildPreToolUseHook(req, hooksCtx = {}) {
  const approvalRules = Array.isArray(req?.policy?.approval_required)
    ? req.policy.approval_required
    : [];
  const hasEffectsGateway = Boolean(req?.effects?.mcp_url && req?.effects?.token);
  const hasApprovalsGateway = Boolean(req?.effects?.approvals_url && req?.effects?.token);
  const consumeGrant = createGrantTracker(req);
  const fetchFn = hooksCtx.fetch || globalThis.fetch;

  return async function preToolUseHook(inputData, toolUseID) {
    const toolName = String(inputData?.tool_name || "");
    const toolInput =
      inputData?.tool_input && typeof inputData.tool_input === "object"
        ? inputData.tool_input
        : {};

    // 1) Check if this exact tool call has an explicit single-use approval grant.
    const grant = consumeGrant(toolName, toolInput);
    if (grant) {
      return {
        hookSpecificOutput: {
          hookEventName: "PreToolUse",
          permissionDecision: "allow",
          permissionDecisionReason: `Approved by human decision (${grant.approval_id}).`,
        },
      };
    }

    // 2) Check policy.approval_required -> suspend turn durably via control plane.
    const matchedRule = findMatchingApprovalRule(approvalRules, toolName, toolInput);
    if (matchedRule) {
      const kind = toolName.startsWith("mcp__platform_effects__") ? "effect" : "tool";
      const reason = `Tool "${toolName}" is gated by approval_required rule "${matchedRule}" and requires explicit human approval.`;
      if (hasApprovalsGateway) {
        try {
          const apr = await registerApproval(
            req,
            {
              toolUseID,
              toolName,
              toolInput,
              rule: matchedRule,
              kind,
              reason,
            },
            fetchFn,
          );
          if (apr && apr.approval_id) {
            hooksCtx.onPendingApproval?.({
              approval_id: apr.approval_id,
              tool_use_id: String(toolUseID || ""),
              tool_name: apr.tool_name || toolName,
              tool_input: apr.tool_input || toolInput,
              rule: matchedRule,
              kind,
              reason,
            });
            return {
              continue: false,
              stopReason: `approval_required:${apr.approval_id}`,
              hookSpecificOutput: {
                hookEventName: "PreToolUse",
                permissionDecision: "deny",
                permissionDecisionReason: `Turn suspended waiting for human approval (${apr.approval_id}) for rule "${matchedRule}".`,
              },
            };
          }
        } catch (err) {
          console.error(`[harness] register approval failed: ${err?.message || err}`);
        }
      }
      return {
        hookSpecificOutput: {
          hookEventName: "PreToolUse",
          permissionDecision: "deny",
          permissionDecisionReason: reason,
        },
      };
    }

    // 3) Block direct external HTTP mutations from Bash when platform_effects is configured.
    if (toolName === "Bash" && hasEffectsGateway) {
      const cmd = String(toolInput?.command || "");
      if (isDirectExternalHttpMutation(cmd)) {
        return {
          hookSpecificOutput: {
            hookEventName: "PreToolUse",
            permissionDecision: "deny",
            permissionDecisionReason:
              "Direct outbound HTTP mutations from Bash bypass the platform transactional outbox. " +
              "Use the platform_effects MCP tools (such as webhook_post or feishu_send_message) instead.",
          },
        };
      }
    }

    // 4) Auto-inject Claude's per-call tool_use_id as idempotency_key for platform_effects MCP tools.
    if (
      hasEffectsGateway &&
      toolName.startsWith("mcp__platform_effects__") &&
      toolUseID &&
      !toolInput.idempotency_key
    ) {
      return {
        hookSpecificOutput: {
          hookEventName: "PreToolUse",
          permissionDecision: "allow",
          updatedInput: {
            ...toolInput,
            idempotency_key: String(toolUseID),
          },
        },
      };
    }

    return {};
  };
}
