// One-shot CLI path. Kept as a thin wrapper so `docker run image "prompt"`
// and the legacy `claude-run` keep working while the resident server remains
// the only execution entrypoint.
import { getHarness } from "./harness/index.mjs";

export async function runOnce(prompt, opts = {}) {
  const harness = getHarness(opts.harness || "claude-agent-sdk");
  const now = Date.now();
  const req = {
    session_id: opts.sessionId || "oneshot",
    turn_id: opts.turnId || `oneshot-${now}`,
    input: { role: "user", parts: [{ type: "text", text: prompt }] },
    history: [],
    skills: [],
    policy: {},
    workspace: opts.workspace || "/workspace",
    agent_home: opts.agentHome || process.env.HOME || "/home/node",
    max_turns: opts.maxTurns || 30,
  };

  let exitCode = 0;
  const emit = (ev) => {
    const data = ev.data || {};
    switch (ev.kind) {
      case "assistant.text.delta":
        if (data.text) process.stdout.write(data.text);
        break;
      case "assistant.reasoning.delta":
        // Reasoning is noisy for a CLI; keep it on stderr.
        if (data.text) console.error(`[reasoning] ${data.text}`);
        break;
      case "tool.started":
        console.error(`[tool] ${data.name || "unknown"}`);
        break;
      case "turn.completed":
        process.stdout.write("\n");
        if (data.result) console.error(`\n[result] ${data.result}`);
        break;
      case "turn.failed":
        console.error(`\n[error] ${data.message || "turn failed"}`);
        exitCode = 1;
        break;
      case "turn.canceled":
        exitCode = 130;
        break;
      default:
        break;
    }
  };

  await harness.runTurn(req, emit, opts);
  return exitCode;
}
