// Harness registry. A session records harness_type; the runtime resolves it
// here. Adding a harness is a new module + one registry entry.
import * as claude from "./claude.mjs";
import * as mock from "./mock.mjs";

const registry = new Map([
  ["claude-agent-sdk", claude],
  ["claude", claude],
]);

// Test-only harness. Never registered in production.
if (process.env.CCS_ENABLE_MOCK_HARNESS === "1") {
  registry.set("mock", mock);
}

export function getHarness(name) {
  return registry.get(name || "claude-agent-sdk") || registry.get("claude-agent-sdk");
}

export function listHarnesses() {
  return [...registry.keys()];
}
