// Thin one-shot CLI. The resident server is the only execution entrypoint;
// this file keeps `node agent.mjs "prompt"` working for local use.
import { runOnce } from "./cli.mjs";

const prompt =
  process.argv.slice(2).join(" ").trim() ||
  "List the files in the current workspace and summarize what this project is.";

runOnce(prompt)
  .then((code) => process.exit(code))
  .catch((err) => {
    console.error(`[fatal] ${err?.stack || err}`);
    process.exit(1);
  });
