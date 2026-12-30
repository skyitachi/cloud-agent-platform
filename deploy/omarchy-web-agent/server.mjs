// Web chat agent runtime for Agent Substrate actors.
//
// Runs inside the actor sandbox (gVisor worker), listens on :80 and serves:
//   GET  /                       static chat UI (public/)
//   GET  /healthz                wakeup probe
//   GET  /api/meta               model / actor info
//   GET  /api/sessions           session summaries
//   POST /api/sessions           create a session
//   GET  /api/sessions/:id       session with messages
//   DEL  /api/sessions/:id       delete a session
//   POST /api/sessions/:id/messages  {"content": "..."} -> claude --print
//
// Sessions live in memory and are mirrored to /data/sessions.json (durable
// volume), so they survive both memory-fidelity suspend/resume and cold boot.
import http from "node:http";
import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import crypto from "node:crypto";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC_DIR = path.join(__dirname, "public");
const PORT = Number(process.env.PORT || 80);
const DATA_DIR = process.env.DATA_DIR || "/data";
const STORE_FILE = path.join(DATA_DIR, "sessions.json");
const MODEL = process.env.ANTHROPIC_MODEL || "deepseek-flash";
const CLAUDE_TIMEOUT_MS = Math.max(10, Number(process.env.CLAUDE_TIMEOUT_SECONDS || 180)) * 1000;
const MAX_BODY = 1024 * 1024;

const MIME = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".svg": "image/svg+xml",
  ".json": "application/json; charset=utf-8",
  ".ico": "image/x-icon",
};

/** @type {Map<string, {id:string,title:string,created_at:number,updated_at:number,messages:{id:string,role:'user'|'assistant',content:string,created_at:number,duration_ms?:number}[]}>} */
const sessions = new Map();
let saveTimer = null;

function loadStore() {
  try {
    const raw = fs.readFileSync(STORE_FILE, "utf8");
    const data = JSON.parse(raw);
    for (const s of data.sessions || []) sessions.set(s.id, s);
  } catch {
    // First boot: no store yet.
  }
}

function saveStoreSoon() {
  if (saveTimer) return;
  saveTimer = setTimeout(async () => {
    saveTimer = null;
    try {
      await fsp.mkdir(DATA_DIR, { recursive: true });
      const tmp = STORE_FILE + ".tmp";
      await fsp.writeFile(tmp, JSON.stringify({ sessions: [...sessions.values()] }));
      await fsp.rename(tmp, STORE_FILE);
    } catch (err) {
      console.error("[web-agent] persist failed:", err?.message || err);
    }
  }, 200);
}

function summary(s) {
  return {
    id: s.id,
    title: s.title,
    created_at: s.created_at,
    updated_at: s.updated_at,
    message_count: s.messages.length,
  };
}

function json(res, status, body) {
  const data = JSON.stringify(body);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(data),
    "Cache-Control": "no-store",
  });
  res.end(data);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on("data", (c) => {
      size += c.length;
      if (size > MAX_BODY) {
        reject(new Error("request body too large"));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

// Serialize claude invocations: one actor owns one CPU, so requests queue up
// instead of thrashing the sandbox.
let queue = Promise.resolve();
function enqueue(fn) {
  const run = queue.then(fn, fn);
  queue = run.catch(() => {});
  return run;
}

function buildPrompt(session, content) {
  const prior = session.messages.slice(0, -1);
  if (prior.length === 0) return content;
  const transcript = prior
    .map((m) => `${m.role === "user" ? "用户" : "助手"}：${m.content}`)
    .join("\n");
  return (
    "以下是此前的对话记录：\n" +
    transcript +
    "\n\n用户最新消息：\n" +
    content +
    "\n\n请直接回复用户最新消息，不要复述对话记录。"
  );
}

function runClaude(prompt) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const child = spawn("claude", ["--print", "--output-format", "text", prompt], {
      env: {
        ...process.env,
        HOME: process.env.HOME || "/root",
        DISABLE_AUTOUPDATER: "1",
        DISABLE_TELEMETRY: "1",
        DISABLE_ERROR_REPORTING: "1",
        CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let out = "";
    let err = "";
    let killed = false;
    const timer = setTimeout(() => {
      killed = true;
      child.kill("SIGKILL");
    }, CLAUDE_TIMEOUT_MS);
    child.stdout.on("data", (d) => (out += d.toString()));
    child.stderr.on("data", (d) => (err += d.toString()));
    child.on("error", (e) => {
      clearTimeout(timer);
      reject(e);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      const duration_ms = Date.now() - started;
      if (killed) return reject(new Error(`claude timed out after ${CLAUDE_TIMEOUT_MS / 1000}s`));
      const reply = out.trim();
      if (code !== 0 && !reply) {
        return reject(new Error(`claude exited ${code}: ${err.trim().slice(0, 500)}`));
      }
      resolve({ reply, duration_ms });
    });
  });
}

async function serveStatic(res, urlPath) {
  const rel = urlPath === "/" ? "/index.html" : urlPath;
  const file = path.normalize(path.join(PUBLIC_DIR, rel));
  if (!file.startsWith(PUBLIC_DIR)) return json(res, 403, { error: "forbidden" });
  try {
    const data = await fsp.readFile(file);
    res.writeHead(200, {
      "Content-Type": MIME[path.extname(file)] || "application/octet-stream",
      "Content-Length": data.length,
      "Cache-Control": "no-cache",
    });
    res.end(data);
  } catch {
    json(res, 404, { error: "not found" });
  }
}

async function handleApi(req, res, url) {
  const parts = url.pathname.split("/").filter(Boolean); // ["api", ...]
  const method = req.method || "GET";

  if (url.pathname === "/api/meta" && method === "GET") {
    return json(res, 200, {
      ok: true,
      model: MODEL,
      actor: process.env.HOSTNAME || "actor",
      sessions: sessions.size,
      started_at: STARTED_AT,
    });
  }

  if (parts[1] === "sessions") {
    const id = parts[2];
    if (!id && method === "GET") {
      const list = [...sessions.values()].sort((a, b) => b.updated_at - a.updated_at).map(summary);
      return json(res, 200, { sessions: list });
    }
    if (!id && method === "POST") {
      const body = await readBody(req).catch(() => "{}");
      let parsed = {};
      try { parsed = JSON.parse(body || "{}"); } catch {}
      const now = Date.now();
      const s = {
        id: "s-" + now.toString(36) + "-" + crypto.randomBytes(3).toString("hex"),
        title: typeof parsed.title === "string" && parsed.title.trim() ? parsed.title.trim().slice(0, 60) : "新对话",
        created_at: now,
        updated_at: now,
        messages: [],
      };
      sessions.set(s.id, s);
      saveStoreSoon();
      return json(res, 201, { session: s });
    }
    if (id && !parts[3] && method === "GET") {
      const s = sessions.get(id);
      if (!s) return json(res, 404, { error: "session not found" });
      return json(res, 200, { session: s });
    }
    if (id && !parts[3] && method === "DELETE") {
      const existed = sessions.delete(id);
      saveStoreSoon();
      return json(res, existed ? 200 : 404, { ok: existed });
    }
    if (id && parts[3] === "messages" && method === "POST") {
      const s = sessions.get(id);
      if (!s) return json(res, 404, { error: "session not found" });
      const raw = await readBody(req);
      let parsed = {};
      try { parsed = JSON.parse(raw || "{}"); } catch {}
      const content = typeof parsed.content === "string" ? parsed.content.trim() : "";
      if (!content) return json(res, 400, { error: "content is required" });

      const userMsg = { id: "m-" + crypto.randomBytes(5).toString("hex"), role: "user", content, created_at: Date.now() };
      s.messages.push(userMsg);
      if (s.messages.length === 1) s.title = content.replace(/\s+/g, " ").slice(0, 28);
      s.updated_at = Date.now();
      saveStoreSoon();

      const prompt = buildPrompt(s, content);
      try {
        const { reply, duration_ms } = await enqueue(() => runClaude(prompt));
        const assistantMsg = {
          id: "m-" + crypto.randomBytes(5).toString("hex"),
          role: "assistant",
          content: reply || "(空回复)",
          created_at: Date.now(),
          duration_ms,
        };
        s.messages.push(assistantMsg);
        s.updated_at = Date.now();
        saveStoreSoon();
        return json(res, 200, { session: s, user_message: userMsg, assistant_message: assistantMsg });
      } catch (err) {
        const assistantMsg = {
          id: "m-" + crypto.randomBytes(5).toString("hex"),
          role: "assistant",
          content: "调用模型失败：" + (err?.message || String(err)),
          created_at: Date.now(),
          error: true,
        };
        s.messages.push(assistantMsg);
        s.updated_at = Date.now();
        saveStoreSoon();
        return json(res, 502, { error: err?.message || String(err), session: s, assistant_message: assistantMsg });
      }
    }
  }
  return json(res, 404, { error: "not found" });
}

const STARTED_AT = Date.now();

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", "http://actor.local");
    if (url.pathname === "/healthz") {
      return json(res, 200, { ok: true, model: MODEL, actor: process.env.HOSTNAME || "actor" });
    }
    if (url.pathname.startsWith("/api/")) {
      return await handleApi(req, res, url);
    }
    if (req.method === "GET" || req.method === "HEAD") {
      return await serveStatic(res, url.pathname);
    }
    json(res, 405, { error: "method not allowed" });
  } catch (err) {
    console.error("[web-agent] request failed:", err);
    if (!res.headersSent) json(res, 500, { error: err?.message || String(err) });
  }
});

loadStore();
server.listen(PORT, "0.0.0.0", () => {
  console.log(`[web-agent] listening on :${PORT} model=${MODEL} sessions=${sessions.size}`);
});
