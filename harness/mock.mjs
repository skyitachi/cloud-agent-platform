// Deterministic harness for local integration tests. It is registered only
// when CCS_ENABLE_MOCK_HARNESS=1, so it is not reachable in production.
import fs from "node:fs";
import path from "node:path";

export const name = "mock";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const delay = Number(process.env.MOCK_DELAY_MS || 40);

export async function runTurn(req, emit, ctx = {}) {
  let seq = 0;
  const emitEvent = (kind, data) =>
    emit({
      seq: ++seq,
      session_id: req.session_id,
      turn_id: req.turn_id,
      kind,
      data,
      at: new Date().toISOString(),
    });

  emitEvent("turn.started", {
    turn_id: req.turn_id,
    harness: name,
    llm: Boolean(req.llm?.base_url && req.llm?.token),
  });

  // Prove cross-Pod persistence: write a marker to each snapshot root and
  // report what was already there (restored from the previous turn).
  const marker = path.join(req.workspace, "demo.txt");
  let prior = "";
  try {
    prior = fs.readFileSync(marker, "utf8");
  } catch {
    /* first turn */
  }
  try {
    fs.writeFileSync(marker, prior + `turn ${req.turn_id}\n`);
  } catch (err) {
    console.error(`[mock] workspace marker: ${err.message}`);
  }

  const homeMarker = path.join(req.agent_home, "demo-home.txt");
  let priorHome = "";
  try {
    priorHome = fs.readFileSync(homeMarker, "utf8");
  } catch {
    /* first turn */
  }
  try {
    fs.writeFileSync(homeMarker, priorHome + `turn ${req.turn_id}\n`);
  } catch (err) {
    console.error(`[mock] home marker: ${err.message}`);
  }

  const text = `mock response; workspace_before=${JSON.stringify(prior)}; home_before=${JSON.stringify(priorHome)}`;
  for (const ch of text) {
    if (ctx.abortController?.signal?.aborted) {
      emitEvent("turn.canceled", { message: "canceled" });
      return { exitCode: 130, usage: {} };
    }
    emitEvent("assistant.text.delta", { text: ch });
    await sleep(delay);
  }

  if (ctx.abortController?.signal?.aborted) {
    emitEvent("turn.canceled", { message: "canceled" });
    return { exitCode: 130, usage: {} };
  }

  const usage = { input_tokens: 1, output_tokens: 2 };
  emitEvent("turn.completed", { result: text, usage, exit_code: 0, native_id: "mock-native" });
  return { exitCode: 0, usage, native_id: "mock-native" };
}
