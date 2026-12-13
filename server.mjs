// Long-running sandbox runtime server.
//
// Implements the same HTTP contract as the Agent Sandbox "legacy-python"
// runtime (port 8888), so the official SDKs (Go/Python) can talk to this
// container without any client-side changes:
//
//   GET  /                      health check (reports the build stamp)
//   POST /execute               {"command", "timeout_seconds"} -> {"stdout","stderr","exit_code","timed_out"}
//   POST /execute_stream        same input, NDJSON out: {"stream","data"} chunks then {"event":"exit"}
//   GET  /exists/<path>         {"path", "exists"}
//   GET  /list/<path>           [{name, size, type, mod_time}]
//   GET  /download/<path>       raw file
//   POST /upload                multipart form-data, one file
//
// All command execution and file access is confined to SANDBOX_BASE_DIR
// (default /workspace).
import http from "node:http";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import { spawn } from "node:child_process";
import { getHarness } from "./harness/index.mjs";
import { runOnce } from "./cli.mjs";

const PORT = Number(process.env.SANDBOX_PORT || 8888);
const BASE_DIR = path.resolve(process.env.SANDBOX_BASE_DIR || "/workspace");
const EXEC_TIMEOUT_MS = Math.max(1, Number(process.env.SANDBOX_EXEC_TIMEOUT_SECONDS || 300)) * 1000;
const IDLE_TIMEOUT_MS = Math.max(0, Number(process.env.SANDBOX_IDLE_TIMEOUT_SECONDS || 0)) * 1000;
const MAX_BODY = 32 << 20;      // 32 MB request body
const MAX_OUTPUT = 16 << 20;    // 16 MB per stream, matches the SDK limit
const TIMEOUT_EXIT_CODE = 124;

// Build stamp baked in at `docker build` time, so a running sandbox can tell
// you which image version it actually came from (stale tag / stale pod check).
const BUILD = (() => {
  try {
    return fs.readFileSync("/opt/claude/build.txt", "utf8").trim() || "unknown";
  } catch {
    return "dev";
  }
})();

let lastActivity = Date.now();
function touch() {
  lastActivity = Date.now();
}

// P0 single-writer runtime: at most one turn per Pod.
let activeTurn = null; // { turnId, abortController }

// resolve a caller-supplied path and refuse anything outside the base dir
function safePath(p) {
  const rel = decodeURIComponent(p || "").replace(/^\/+/, "");
  const full = path.resolve(BASE_DIR, rel);
  if (full !== BASE_DIR && !full.startsWith(BASE_DIR + path.sep)) {
    throw new Error("Access denied: path must stay inside " + BASE_DIR);
  }
  return full;
}

function send(res, status, body, headers = {}) {
  const payload = typeof body === "string" || Buffer.isBuffer(body) ? body : JSON.stringify(body);
  res.writeHead(status, {
    "Content-Type": typeof body === "object" && !Buffer.isBuffer(body) ? "application/json" : "text/plain; charset=utf-8",
    "Content-Length": Buffer.byteLength(payload),
    ...headers,
  });
  res.end(payload);
}

function readBody(req, limit = MAX_BODY) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (c) => {
      size += c.length;
      if (size > limit) {
        reject(new Error("request body too large"));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function runCommand(command, timeoutMs) {
  return new Promise((resolve) => {
    const child = spawn("/bin/sh", ["-c", command], {
      cwd: BASE_DIR,
      env: process.env,
      // own process group so a timeout kills the whole tree
      detached: true,
      stdio: ["ignore", "pipe", "pipe"],
    });

    const out = [];
    const err = [];
    let outLen = 0;
    let errLen = 0;
    let timedOut = false;

    const collect = (arr, chunk, which) => {
      const room = MAX_OUTPUT - (which === "out" ? outLen : errLen);
      if (room <= 0) return;
      const slice = chunk.length > room ? chunk.subarray(0, room) : chunk;
      arr.push(slice);
      if (which === "out") outLen += slice.length;
      else errLen += slice.length;
    };

    child.stdout.on("data", (c) => collect(out, c, "out"));
    child.stderr.on("data", (c) => collect(err, c, "err"));

    const timer = setTimeout(() => {
      timedOut = true;
      try {
        process.kill(-child.pid, "SIGKILL");
      } catch {
        child.kill("SIGKILL");
      }
    }, timeoutMs);

    child.on("error", (e) => {
      clearTimeout(timer);
      resolve({ stdout: "", stderr: `failed to start command: ${e.message}`, exit_code: 1, timed_out: false });
    });

    child.on("close", (code, signal) => {
      clearTimeout(timer);
      let stderr = Buffer.concat(err).toString("utf8");
      if (timedOut) {
        if (stderr && !stderr.endsWith("\n")) stderr += "\n";
        stderr += `Command timed out after ${timeoutMs / 1000}s`;
        return resolve({
          stdout: Buffer.concat(out).toString("utf8"),
          stderr,
          exit_code: TIMEOUT_EXIT_CODE,
          timed_out: true,
        });
      }
      resolve({
        stdout: Buffer.concat(out).toString("utf8"),
        stderr,
        exit_code: signal ? 128 + (signal === "SIGKILL" ? 9 : 15) : code ?? 0,
        timed_out: false,
      });
    });
  });
}

// Minimal multipart/form-data parser: enough for a single small file upload.
function parseMultipart(body, contentType) {
  const m = /boundary=(?:"([^"]+)"|([^;]+))/i.exec(contentType || "");
  if (!m) throw new Error("missing multipart boundary");
  const boundary = `--${m[1] || m[2]}`;
  const parts = [];
  let start = body.indexOf(boundary);
  while (start !== -1) {
    const next = body.indexOf(boundary, start + boundary.length);
    if (next === -1) break;
    const chunk = body.subarray(start + boundary.length + 2, next - 2); // strip CRLF
    const headerEnd = chunk.indexOf("\r\n\r\n");
    if (headerEnd !== -1) {
      const headers = chunk.subarray(0, headerEnd).toString("utf8");
      const content = chunk.subarray(headerEnd + 4);
      const name = /name="([^"]*)"/i.exec(headers);
      const filename = /filename="([^"]*)"/i.exec(headers);
      if (name) parts.push({ field: name[1], filename: filename ? filename[1] : "", content });
    }
    start = next;
  }
  return parts;
}

function streamCommand(res, command, timeoutMs) {
  res.writeHead(200, {
    "Content-Type": "application/x-ndjson",
    "Cache-Control": "no-cache, no-transform",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no", // stop reverse proxies from buffering the stream
  });

  let closed = false;
  let truncated = false;
  let timedOut = false;
  let sent = 0;

  const emit = (obj) => {
    if (closed) return;
    try {
      res.write(JSON.stringify(obj) + "\n");
    } catch {
      closed = true;
    }
  };

  const child = spawn("/bin/sh", ["-c", command], {
    cwd: BASE_DIR,
    env: process.env,
    detached: true,
    stdio: ["ignore", "pipe", "pipe"],
  });

  const pipe = (chunk, which) => {
    const room = MAX_OUTPUT - sent;
    if (room <= 0) {
      truncated = true;
      return;
    }
    const slice = chunk.length > room ? chunk.subarray(0, room) : chunk;
    sent += slice.length;
    emit({ stream: which, data: slice.toString("utf8") });
  };

  child.stdout.on("data", (c) => pipe(c, "stdout"));
  child.stderr.on("data", (c) => pipe(c, "stderr"));

  const kill = () => {
    try {
      process.kill(-child.pid, "SIGKILL");
    } catch {
      try {
        child.kill("SIGKILL");
      } catch {
        /* already gone */
      }
    }
  };

  const timer = setTimeout(() => {
    timedOut = true;
    kill();
  }, timeoutMs);

  // Caller hung up: stop burning tokens / CPU for nobody. Listen on the
  // response, not the request: req 'close' fires as soon as the body is fully
  // read, which would kill the command before it prints anything.
  res.on("close", () => {
    if (!res.writableEnded) {
      closed = true;
      clearTimeout(timer);
      kill();
    }
  });

  child.on("error", (e) => {
    clearTimeout(timer);
    emit({ stream: "stderr", data: `failed to start command: ${e.message}` });
    emit({ event: "exit", exit_code: 1, timed_out: false });
    if (!closed) res.end();
  });

  child.on("close", (code) => {
    clearTimeout(timer);
    if (closed) return;
    if (truncated) emit({ event: "truncated", limit_bytes: MAX_OUTPUT });
    emit({ event: "exit", exit_code: timedOut ? TIMEOUT_EXIT_CODE : code ?? 1, timed_out: timedOut });
    closed = true;
    res.end();
  });
}

const server = http.createServer(async (req, res) => {
  touch();
  const url = new URL(req.url, "http://localhost");
  const pathname = url.pathname;

  try {
    if (req.method === "GET" && (pathname === "/" || pathname === "/healthz")) {
      return send(res, 200, {
        status: "ok",
        message: "Claude Code sandbox runtime is active.",
        base_dir: BASE_DIR,
        build: BUILD,
      });
    }

    if (req.method === "POST" && pathname === "/execute") {
      const raw = await readBody(req);
      let payload = {};
      try {
        payload = raw.length ? JSON.parse(raw.toString("utf8")) : {};
      } catch {
        return send(res, 400, { message: "invalid JSON body" });
      }
      const command = String(payload.command || "");
      if (!command.trim()) return send(res, 400, { message: "command is required" });

      const limit = payload.timeout_seconds > 0 ? Math.min(EXEC_TIMEOUT_MS, payload.timeout_seconds * 1000) : EXEC_TIMEOUT_MS;
      const result = await runCommand(command, limit);
      console.error(`[exec] ${JSON.stringify(command.slice(0, 120))} -> exit=${result.exit_code} timed_out=${result.timed_out}`);
      return send(res, 200, result);
    }

    if (req.method === "POST" && pathname === "/execute_stream") {
      const raw = await readBody(req);
      let payload = {};
      try {
        payload = raw.length ? JSON.parse(raw.toString("utf8")) : {};
      } catch {
        return send(res, 400, { message: "invalid JSON body" });
      }
      const command = String(payload.command || "");
      if (!command.trim()) return send(res, 400, { message: "command is required" });

      const limit = payload.timeout_seconds > 0 ? Math.min(EXEC_TIMEOUT_MS, payload.timeout_seconds * 1000) : EXEC_TIMEOUT_MS;
      console.error(`[exec_stream] ${JSON.stringify(command.slice(0, 120))}`);
      return streamCommand(res, command, limit);
    }

    // Structured agent turn: JSON in, Canonical NDJSON out. This is the
    // session path; it never goes through a shell.
    if (req.method === "POST" && pathname === "/v1/turns") {
      const raw = await readBody(req);
      let payload = {};
      try {
        payload = raw.length ? JSON.parse(raw.toString("utf8")) : {};
      } catch {
        return send(res, 400, { message: "invalid JSON body" });
      }
      if (!payload.session_id || !payload.turn_id) {
        return send(res, 400, { message: "session_id and turn_id are required" });
      }
      if (activeTurn) {
        return send(res, 409, { message: "a turn is already running" });
      }

      const workspace = path.resolve(payload.workspace || BASE_DIR);
      const agentHome = path.resolve(payload.agent_home || process.env.HOME || "/home/node");
      try {
        fs.mkdirSync(workspace, { recursive: true });
        fs.mkdirSync(agentHome, { recursive: true });
      } catch (err) {
        return send(res, 500, { message: `prepare workspace: ${err.message}` });
      }

      const abortController = new AbortController();
      activeTurn = { turnId: payload.turn_id, abortController };

      res.writeHead(200, {
        "Content-Type": "application/x-ndjson",
        "Cache-Control": "no-cache, no-transform",
        "X-Accel-Buffering": "no",
      });

      const emit = (ev) => {
        if (res.writableEnded) return;
        try {
          res.write(JSON.stringify(ev) + "\n");
        } catch {
          /* client gone */
        }
      };
      res.on("close", () => {
        if (!res.writableEnded && activeTurn?.turnId === payload.turn_id) {
          abortController.abort();
        }
      });

      try {
        const harness = getHarness(payload.harness_type || "claude-agent-sdk");
        await harness.runTurn(
          { ...payload, workspace, agent_home: agentHome },
          emit,
          { abortController },
        );
      } catch (err) {
        emit({
          seq: 0,
          session_id: payload.session_id,
          turn_id: payload.turn_id,
          kind: "turn.failed",
          data: { message: String(err?.message || err) },
          at: new Date().toISOString(),
        });
      } finally {
        if (activeTurn?.turnId === payload.turn_id) activeTurn = null;
        if (!res.writableEnded) res.end();
      }
      return;
    }

    if (req.method === "POST" && pathname.startsWith("/v1/turns/") && pathname.endsWith("/interrupt")) {
      const turnId = decodeURIComponent(
        pathname.slice("/v1/turns/".length, -"/interrupt".length),
      ).replace(/\/$/, "");
      if (!activeTurn || activeTurn.turnId !== turnId) {
        return send(res, 409, { message: "no matching active turn" });
      }
      activeTurn.abortController.abort();
      return send(res, 202, { status: "interrupting", turn_id: turnId });
    }

    if (req.method === "GET" && pathname.startsWith("/exists/")) {
      const full = safePath(pathname.slice("/exists/".length));
      return send(res, 200, { path: pathname.slice("/exists/".length), exists: fs.existsSync(full) });
    }

    if (req.method === "GET" && pathname.startsWith("/list/")) {
      const full = safePath(pathname.slice("/list/".length));
      const stat = await fsp.stat(full).catch(() => null);
      if (!stat) return send(res, 404, { message: "File not found" });
      if (!stat.isDirectory()) return send(res, 404, { message: "Path is not a directory" });
      const entries = await fsp.readdir(full, { withFileTypes: true });
      const listed = await Promise.all(
        entries.map(async (e) => {
          const st = await fsp.stat(path.join(full, e.name)).catch(() => null);
          return {
            name: e.name,
            size: st ? st.size : 0,
            type: e.isDirectory() ? "directory" : "file",
            mod_time: st ? Math.floor(st.mtimeMs / 1000) : 0,
          };
        }),
      );
      return send(res, 200, listed);
    }

    if (req.method === "GET" && pathname.startsWith("/download/")) {
      const full = safePath(pathname.slice("/download/".length));
      const stat = await fsp.stat(full).catch(() => null);
      if (!stat || !stat.isFile()) return send(res, 404, { message: "File not found" });
      res.writeHead(200, {
        "Content-Type": "application/octet-stream",
        "Content-Length": stat.size,
        "Content-Disposition": `attachment; filename="${path.basename(full)}"`,
      });
      return fs.createReadStream(full).pipe(res);
    }

    if (req.method === "POST" && pathname === "/upload") {
      const body = await readBody(req);
      const parts = parseMultipart(body, req.headers["content-type"]);
      const file = parts.find((p) => p.filename);
      if (!file) return send(res, 400, { message: "no file part in upload" });
      const full = safePath(file.filename);
      await fsp.mkdir(path.dirname(full), { recursive: true });
      await fsp.writeFile(full, file.content);
      return send(res, 200, { message: `File '${file.filename}' uploaded successfully.` });
    }

    return send(res, 404, { message: `no route for ${req.method} ${pathname}` });
  } catch (err) {
    const denied = /Access denied/.test(err.message);
    return send(res, denied ? 403 : 500, { message: err.message });
  }
});

const cliArgs = process.argv.slice(2);
if (cliArgs[0] === "--once") {
  const prompt =
    cliArgs.slice(1).join(" ").trim() ||
    "List the files in the current workspace and summarize what this project is.";
  runOnce(prompt, { workspace: BASE_DIR })
    .then((code) => process.exit(code))
    .catch((err) => {
      console.error(`[fatal] ${err?.stack || err}`);
      process.exit(1);
    });
} else {
  server.listen(PORT, "0.0.0.0", () => {
    console.error(`[server] listening on 0.0.0.0:${PORT}, base_dir=${BASE_DIR}, exec_timeout=${EXEC_TIMEOUT_MS / 1000}s`);
  });

  // Optional self-reclaim: exit when nothing has called us for a while. Off by
  // default (0) because warm-pool members are idle by design.
  if (IDLE_TIMEOUT_MS > 0) {
    setInterval(() => {
      const idle = Date.now() - lastActivity;
      if (idle > IDLE_TIMEOUT_MS) {
        console.error(`[server] idle for ${Math.round(idle / 1000)}s, exiting for reclaim`);
        process.exit(0);
      }
    }, Math.min(IDLE_TIMEOUT_MS, 30_000)).unref();
  }
}
