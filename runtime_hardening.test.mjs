import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { safePath } from "./harness/path_confinement.mjs";
import { materializeSkills, skillPrompt } from "./harness/skills.mjs";
import { buildCanUseTool, buildEffectsMcpConfig, buildPreToolUseHook, hashToolInput, isDirectExternalHttpMutation } from "./harness/tool_guard.mjs";

test("safePath blocks lexical traversal, symlink escape, and broken symlinks", () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "ccs-safepath-"));
  const ws = path.join(tmp, "workspace");
  const outside = path.join(tmp, "outside");
  fs.mkdirSync(ws, { recursive: true });
  fs.mkdirSync(outside, { recursive: true });
  fs.writeFileSync(path.join(outside, "secret.txt"), "top-secret");
  fs.writeFileSync(path.join(ws, "hello.txt"), "hello");
  fs.symlinkSync(path.join(outside, "secret.txt"), path.join(ws, "escape-file"));
  fs.symlinkSync(outside, path.join(ws, "escape-dir"));
  fs.symlinkSync(path.join(outside, "missing.txt"), path.join(ws, "broken-link"));
  fs.symlinkSync(path.join(ws, "hello.txt"), path.join(ws, "internal-link"));

  try {
    const wsReal = fs.realpathSync(ws);
    // Normal file and non-existent nested write path inside workspace succeed.
    assert.equal(safePath("hello.txt", ws), path.join(wsReal, "hello.txt"));
    assert.equal(safePath("sub/new.txt", ws), path.join(wsReal, "sub/new.txt"));
    // Internal symlink resolves inside workspace.
    assert.equal(safePath("internal-link", ws), path.join(wsReal, "hello.txt"));

    // Lexical traversal, symlink file escape, symlink dir escape, broken symlink, null byte all throw Access denied.
    for (const bad of ["../outside/secret.txt", "escape-file", "escape-dir/secret.txt", "escape-dir/new.txt", "broken-link", "a\0b"]) {
      assert.throws(() => safePath(bad, ws), /Access denied/, `expected Access denied for ${bad}`);
    }
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("materializeSkills writes read-only SKILL.md files under workspace and injects only compact index", () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "ccs-skills-"));
  const ws = path.join(tmp, "workspace");
  const home = path.join(tmp, "agent-home");
  fs.mkdirSync(ws, { recursive: true });
  fs.mkdirSync(home, { recursive: true });
  try {
    const secretBody = "VERY_LONG_SKILL_INSTRUCTIONS_ONLY_READ_ON_DEMAND_12345";
    const req = {
      workspace: ws,
      agent_home: home,
      skills: [
        {
          name: "deploy-k8s",
          version: "2",
          description: "Use when deploying manifests to k3s",
          instructions_md: secretBody,
        },
      ],
    };

    const idx = materializeSkills(req);
    assert.equal(idx.length, 1);
    assert.ok(idx[0].path.startsWith(path.join(ws, ".ccs-skills") + path.sep), "must materialize under workspace/.ccs-skills");
    assert.ok(idx[0].path.endsWith("SKILL.md"));
    const onDisk = fs.readFileSync(idx[0].path, "utf8");
    assert.ok(onDisk.includes(secretBody));
    assert.equal(fs.statSync(idx[0].path).mode & 0o222, 0, "SKILL.md should be read-only");

    const prompt = skillPrompt(idx);
    assert.ok(prompt.includes("deploy-k8s"));
    assert.ok(prompt.includes("Use when deploying manifests to k3s"));
    assert.ok(prompt.includes(idx[0].path));
    assert.ok(!prompt.includes(secretBody), "full instructions_md must not be dumped into system prompt");

    // Re-running on a subsequent turn cleanly replaces previous read-only directory.
    const idx2 = materializeSkills({
      workspace: ws,
      agent_home: home,
      skills: [{ name: "deploy-k8s", version: "3", description: "Updated", instructions_md: "NEW_BODY" }],
    });
    assert.ok(fs.readFileSync(idx2[0].path, "utf8").includes("NEW_BODY"));

    // Empty skills list removes stale .ccs-skills directory cleanly.
    const idx3 = materializeSkills({ workspace: ws, agent_home: home, skills: [] });
    assert.equal(idx3.length, 0);
    assert.equal(fs.existsSync(path.join(ws, ".ccs-skills")), false);
  } finally {
    // Restore write perms before cleanup.
    const skillsRoot = path.join(ws, ".ccs-skills");
    if (fs.existsSync(skillsRoot)) {
      fs.chmodSync(skillsRoot, 0o755);
      for (const d of fs.readdirSync(skillsRoot)) {
        const sub = path.join(skillsRoot, d);
        fs.chmodSync(sub, 0o755);
        for (const f of fs.readdirSync(sub)) fs.chmodSync(path.join(sub, f), 0o644);
      }
    }
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("buildEffectsMcpConfig wires platform_effects HTTP MCP server with bearer token", () => {
  assert.equal(buildEffectsMcpConfig({}), null);
  const cfg = buildEffectsMcpConfig({
    effects: { mcp_url: "http://ccs-gateway:8080/internal/mcp", token: "tok_123" },
  });
  assert.deepEqual(cfg, {
    platform_effects: {
      type: "http",
      url: "http://ccs-gateway:8080/internal/mcp",
      headers: { Authorization: "Bearer tok_123" },
    },
  });
});

test("buildCanUseTool enforces approval_required and blocks direct outbound HTTP mutations from Bash", async () => {
  const canUseTool = buildCanUseTool({
    effects: { mcp_url: "http://ccs-gateway:8080/internal/mcp", token: "tok_123" },
    policy: {
      approval_required: ["webhook_post", "Bash(git push)"],
    },
  });

  // MCP tool matching approval_required is denied.
  const r1 = await canUseTool("mcp__platform_effects__webhook_post", { url: "https://example.com" });
  assert.equal(r1.behavior, "deny");

  // Bash(git push) matching approval_required is denied.
  const r2 = await canUseTool("Bash", { command: "git push origin main" });
  assert.equal(r2.behavior, "deny");

  // Direct outbound HTTP POST from Bash bypassing Outbox is denied.
  const r3 = await canUseTool("Bash", { command: "curl -X POST https://hooks.slack.com/services/T/B/X -d '{\"text\":\"hi\"}'" });
  assert.equal(r3.behavior, "deny");
  assert.match(r3.message, /outbox/i);

  // Local loopback POST and external read-only GET remain allowed.
  const r4 = await canUseTool("Bash", { command: "curl -X POST http://127.0.0.1:3000/api/test -d '{}'" });
  assert.equal(r4.behavior, "allow");
  const r5 = await canUseTool("Bash", { command: "curl -s https://example.com/status" });
  assert.equal(r5.behavior, "allow");

  // Unblocked MCP tool (feishu_send_message) is allowed.
  const r6 = await canUseTool("mcp__platform_effects__feishu_send_message", { chat_id: "oc_1", text: "ok" });
  assert.equal(r6.behavior, "allow");

  assert.equal(isDirectExternalHttpMutation("curl -d 'a=1' https://api.github.com/repos"), true);
  assert.equal(isDirectExternalHttpMutation("curl https://api.github.com/repos"), false);
});

test("buildPreToolUseHook denies before allow-rules and injects tool_use_id as idempotency_key", async () => {
  const hook = buildPreToolUseHook({
    effects: { mcp_url: "http://ccs-gateway:8080/internal/mcp", token: "tok_123" },
    policy: { approval_required: ["Bash(git push)"] },
  });

  // Denies Bash(git push) at Step 1 even when permissions.allow includes Bash(*).
  const denied = await hook({ tool_name: "Bash", tool_input: { command: "git push origin main" } }, "toolu_1");
  assert.equal(denied.hookSpecificOutput.permissionDecision, "deny");

  // Auto-injects tool_use_id into platform_effects MCP calls when caller omits idempotency_key.
  const injected = await hook(
    { tool_name: "mcp__platform_effects__feishu_send_message", tool_input: { chat_id: "oc_1", text: "hi" } },
    "toolu_abc123",
  );
  assert.equal(injected.hookSpecificOutput.permissionDecision, "allow");
  assert.equal(injected.hookSpecificOutput.updatedInput.idempotency_key, "toolu_abc123");

  // Preserves explicit idempotency_key if model already provided one.
  const preserved = await hook(
    { tool_name: "mcp__platform_effects__feishu_send_message", tool_input: { chat_id: "oc_1", text: "hi", idempotency_key: "explicit-1" } },
    "toolu_xyz",
  );
  assert.deepEqual(preserved, {});
});

test("buildPreToolUseHook suspends with continue:false via /internal/approvals and enforces single-use approved_calls grants", async () => {
  // Canonical hash is independent of object key order.
  assert.equal(
    hashToolInput({ b: 2, a: 1, nested: { y: true, x: "hi" } }),
    hashToolInput({ a: 1, nested: { x: "hi", y: true }, b: 2 }),
  );

  // 1) Initial turn: hitting approval_required registers durable approval and returns continue:false.
  const registered = [];
  let pendingCaptured = null;
  const suspendHook = buildPreToolUseHook(
    {
      effects: {
        mcp_url: "http://ccs-gateway:8080/internal/mcp",
        approvals_url: "http://ccs-gateway:8080/internal/approvals",
        token: "tok_apr",
      },
      policy: { approval_required: ["Bash(git push)"] },
    },
    {
      fetch: async (url, init) => {
        registered.push({ url, body: JSON.parse(init.body) });
        return {
          ok: true,
          status: 201,
          json: async () => ({
            approval_id: "apr_test123",
            approval: { approval_id: "apr_test123", tool_name: "Bash", tool_input: { command: "git push origin main" }, kind: "tool" },
          }),
        };
      },
      onPendingApproval: (apr) => {
        pendingCaptured = apr;
      },
    },
  );

  const susp = await suspendHook({ tool_name: "Bash", tool_input: { command: "git push origin main" } }, "toolu_push1");
  assert.equal(susp.continue, false);
  assert.equal(susp.stopReason, "approval_required:apr_test123");
  assert.equal(susp.hookSpecificOutput.permissionDecision, "deny");
  assert.equal(registered.length, 1);
  assert.equal(registered[0].body.tool_use_id, "toolu_push1");
  assert.equal(pendingCaptured.approval_id, "apr_test123");

  // 2) Resumed turn: exact approved tool + input is allowed ONCE; tampered input or second call is blocked.
  const approvedInput = { command: "git push origin main" };
  const resumeHook = buildPreToolUseHook({
    effects: {
      mcp_url: "http://ccs-gateway:8080/internal/mcp",
      token: "tok_resume",
    },
    policy: { approval_required: ["Bash(git push)"] },
    approved_calls: [
      {
        approval_id: "apr_test123",
        tool_name: "Bash",
        input_hash: hashToolInput(approvedInput),
        rule: "Bash(git push)",
      },
    ],
  });

  // Tampered command does not match hash -> denied.
  const tampered = await resumeHook({ tool_name: "Bash", tool_input: { command: "git push --force origin main" } }, "toolu_bad");
  assert.equal(tampered.hookSpecificOutput.permissionDecision, "deny");

  // Exact approved command -> allowed once.
  const allowed = await resumeHook({ tool_name: "Bash", tool_input: { command: "git push origin main" } }, "toolu_ok");
  assert.equal(allowed.hookSpecificOutput.permissionDecision, "allow");

  // Re-using the single-use grant a second time -> denied.
  const reused = await resumeHook({ tool_name: "Bash", tool_input: { command: "git push origin main" } }, "toolu_again");
  assert.equal(reused.hookSpecificOutput.permissionDecision, "deny");
});
