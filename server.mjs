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
import crypto from "node:crypto";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { spawn, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { getHarness } from "./harness/index.mjs";
import { safePath as confinePath } from "./harness/path_confinement.mjs";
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

const STARTED_AT = Date.now();
let quiescing = false;
let harnessPreloaded = false;
let workspaceDirty = false;

let lastActivity = Date.now();
function touch() {
  lastActivity = Date.now();
}

// P0 single-writer runtime: at most one turn per Pod.
let activeTurn = null; // { turnId, abortController }

export function safePath(p, baseDir = BASE_DIR) {
  return confinePath(p, baseDir);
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


/* ---------------- workspace CAS sync ---------------- */

const WS_RESERVED_TOP = new Set([".workspace"]);

function cleanWorkspaceRel(p) {
  const raw = String(p || "").replace(/\\/g, "/");
  if (!raw || raw.startsWith("/") || raw.includes("\0")) {
    throw new Error(`invalid workspace path: ${p}`);
  }
  const clean = path.posix.normalize(raw);
  if (clean === "." || clean === ".." || clean.startsWith("../")) {
    throw new Error(`invalid workspace path: ${p}`);
  }
  return clean;
}

function workspaceFull(workspaceDir, rel) {
  const full = path.resolve(workspaceDir, rel);
  if (full !== workspaceDir && !full.startsWith(workspaceDir + path.sep)) {
    throw new Error(`workspace path escapes root: ${rel}`);
  }
  return full;
}

function isIgnoredWorkspacePath(rel) {
  if (!rel) return true;
  const top = rel.split("/")[0];
  if (top.startsWith(".ccs-")) return true;
  if (WS_RESERVED_TOP.has(top)) return true;
  return false;
}

function syncHeaders(token, extra = {}) {
  return { Authorization: `Bearer ${token}`, ...extra };
}

async function fetchWorkspaceManifest(payload) {
  const base = String(payload.base_url || "").replace(/\/+$/, "");
  const wsID = encodeURIComponent(payload.workspace_id || "");
  const res = await fetch(`${base}/internal/workspaces/${wsID}/manifest`, {
    headers: syncHeaders(payload.token),
  });
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`fetch manifest: HTTP ${res.status} ${text.slice(0, 200)}`);
  }
  const m = await res.json();
  if (!Array.isArray(m.entries)) m.entries = [];
  return m;
}

async function makeTreeWritable(target) {
  let st;
  try {
    st = await fsp.lstat(target);
  } catch {
    return;
  }
  if (st.isSymbolicLink()) return;
  if (st.isDirectory()) {
    await fsp.chmod(target, 0o755).catch(() => {});
    const kids = await fsp.readdir(target).catch(() => []);
    for (const k of kids) {
      await makeTreeWritable(path.join(target, k));
    }
  } else {
    await fsp.chmod(target, 0o644).catch(() => {});
  }
}

async function clearWorkspaceForHydrate(workspaceDir) {
  let entries = [];
  try {
    entries = await fsp.readdir(workspaceDir, { withFileTypes: true });
  } catch (err) {
    if (err.code === "ENOENT") return;
    throw err;
  }
  for (const e of entries) {
    if (e.name.startsWith(".ccs-")) continue; // control files written by the gateway
    const full = path.join(workspaceDir, e.name);
    if (WS_RESERVED_TOP.has(e.name)) {
      await makeTreeWritable(full);
    }
    await fsp.rm(full, { recursive: true, force: true });
  }
}

function payloadWorkspaceDir(payload) {
  const dir = path.resolve(payload.workspace || BASE_DIR);
  if (dir !== BASE_DIR) {
    throw new Error("workspace path must stay at " + BASE_DIR);
  }
  return dir;
}

const PRESIGN_BATCH_SIZE = 200;

async function presignGetBlobs(base, wsID, token, shas) {
  const unique = Array.from(new Set(shas.filter(Boolean)));
  if (unique.length === 0) return new Map();
  const urls = new Map();
  for (let i = 0; i < unique.length; i += PRESIGN_BATCH_SIZE) {
    const batch = unique.slice(i, i + PRESIGN_BATCH_SIZE);
    let res;
    try {
      res = await fetch(`${base}/internal/workspaces/${wsID}/blobs/presign-get`, {
        method: "POST",
        headers: syncHeaders(token, { "Content-Type": "application/json" }),
        body: JSON.stringify({ shas: batch }),
      });
    } catch {
      return null;
    }
    if (!res.ok) return null;
    const data = await res.json().catch(() => null);
    if (!data || !data.supported || !data.urls) return null;
    for (const [sha, u] of Object.entries(data.urls)) {
      urls.set(sha, u);
    }
  }
  return urls;
}

async function presignPutBlobs(base, wsID, token, items) {
  if (items.length === 0) return { urls: new Map(), existing: new Set() };
  const urls = new Map();
  const existing = new Set();
  for (let i = 0; i < items.length; i += PRESIGN_BATCH_SIZE) {
    const batch = items.slice(i, i + PRESIGN_BATCH_SIZE).map((it) => ({ sha: it.sha, size: it.size }));
    let res;
    try {
      res = await fetch(`${base}/internal/workspaces/${wsID}/blobs/presign-put`, {
        method: "POST",
        headers: syncHeaders(token, { "Content-Type": "application/json" }),
        body: JSON.stringify({ blobs: batch }),
      });
    } catch {
      return null;
    }
    if (res.status === 413) {
      const text = await res.text().catch(() => "");
      throw new Error(`workspace upload quota exceeded: HTTP 413 ${text.slice(0, 200)}`);
    }
    if (!res.ok) return null;
    const data = await res.json().catch(() => null);
    if (!data || !data.supported) return null;
    for (const sha of data.existing || []) existing.add(sha);
    for (const [sha, u] of Object.entries(data.urls || {})) urls.set(sha, u);
  }
  return { urls, existing };
}

async function fetchBlobStream(base, wsID, token, sha, presignedMap) {
  const directURL = presignedMap?.get(sha);
  if (directURL) {
    try {
      // Never forward the gateway bearer token to S3/RustFS presigned URLs.
      const res = await fetch(directURL);
      if (res.ok && res.body) return res;
      console.error(`[workspace-sync] direct GET ${sha.slice(0, 12)} returned HTTP ${res.status}; falling back to gateway`);
    } catch (err) {
      console.error(`[workspace-sync] direct GET ${sha.slice(0, 12)} failed (${err?.message || err}); falling back to gateway`);
    }
  }
  const res = await fetch(`${base}/internal/workspaces/${wsID}/blobs/${sha}`, {
    headers: syncHeaders(token),
  });
  if (!res.ok || !res.body) {
    throw new Error(`download blob ${String(sha).slice(0, 12)}: HTTP ${res.status}`);
  }
  return res;
}

async function hydrateWorkspace(payload) {
  const workspaceDir = payloadWorkspaceDir(payload);
  await fsp.mkdir(workspaceDir, { recursive: true });
  const manifest = await fetchWorkspaceManifest(payload);
  const entries = manifest.entries || [];
  await clearWorkspaceForHydrate(workspaceDir);

  // Create directories first, then files/symlinks; apply final modes at the end.
  const dirs = entries
    .filter((e) => e.type === "dir")
    .map((e) => ({ ...e, path: cleanWorkspaceRel(e.path) }))
    .sort((a, b) => a.path.localeCompare(b.path));
  const files = entries
    .filter((e) => e.type === "file")
    .map((e) => ({ ...e, path: cleanWorkspaceRel(e.path) }));
  const links = entries
    .filter((e) => e.type === "symlink")
    .map((e) => ({ ...e, path: cleanWorkspaceRel(e.path) }));

  for (const d of dirs) {
    await fsp.mkdir(workspaceFull(workspaceDir, d.path), { recursive: true, mode: 0o755 });
  }

  const base = String(payload.base_url || "").replace(/\/+$/, "");
  const wsID = encodeURIComponent(payload.workspace_id || "");
  const presignedMap = await presignGetBlobs(base, wsID, payload.token, files.map((f) => f.sha256));
  let totalBytes = 0;
  const download = async (e) => {
    const full = workspaceFull(workspaceDir, e.path);
    await fsp.mkdir(path.dirname(full), { recursive: true });
    const res = await fetchBlobStream(base, wsID, payload.token, e.sha256, presignedMap);
    const tmp = path.join(path.dirname(full), `.ccs-tmp-${crypto.randomBytes(6).toString("hex")}`);
    try {
      await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(tmp));
      const st = await fsp.stat(tmp);
      if (e.sha256) {
        const got = await hashFile(tmp);
        if (got !== e.sha256) throw new Error(`blob checksum mismatch: ${e.path}`);
      }
      totalBytes += st.size;
      const mode = e.path.startsWith(".workspace/") ? 0o444 : (e.mode ? e.mode & 0o777 : 0o644);
      await fsp.chmod(tmp, mode);
      await fsp.rename(tmp, full);
    } catch (err) {
      await fsp.rm(tmp, { force: true }).catch(() => {});
      throw err;
    }
  };

  // Higher concurrency when downloading directly from object storage.
  const concurrency = presignedMap ? 8 : 4;
  let next = 0;
  const worker = async () => {
    while (true) {
      const i = next++;
      if (i >= files.length) return;
      await download(files[i]);
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, files.length || 1) }, worker));

  for (const l of links) {
    const full = workspaceFull(workspaceDir, l.path);
    const target = String(l.target || "");
    const resolved = path.resolve(path.dirname(full), target);
    if (resolved !== workspaceDir && !resolved.startsWith(workspaceDir + path.sep)) {
      continue; // never create a symlink that escapes the workspace
    }
    await fsp.mkdir(path.dirname(full), { recursive: true });
    await fsp.rm(full, { recursive: true, force: true });
    await fsp.symlink(target, full).catch(() => {});
  }

  // Lock the reserved .workspace tree read-only after all writes are done.
  for (const d of dirs.filter((x) => x.path === ".workspace" || x.path.startsWith(".workspace/"))) {
    await fsp.chmod(workspaceFull(workspaceDir, d.path), 0o555).catch(() => {});
  }
  workspaceDirty = false;
  return { ok: true, entries: entries.length, bytes: totalBytes };
}

async function hydrateWorkspaceIncremental(payload) {
  const workspaceDir = payloadWorkspaceDir(payload);
  await fsp.mkdir(workspaceDir, { recursive: true });
  const manifest = await fetchWorkspaceManifest(payload);
  const entries = manifest.entries || [];
  const dirs = entries
    .filter((e) => e.type === "dir")
    .map((e) => ({ ...e, path: cleanWorkspaceRel(e.path) }))
    .sort((a, b) => a.path.localeCompare(b.path));
  const files = entries
    .filter((e) => e.type === "file")
    .map((e) => ({ ...e, path: cleanWorkspaceRel(e.path) }));
  const links = entries
    .filter((e) => e.type === "symlink")
    .map((e) => ({ ...e, path: cleanWorkspaceRel(e.path) }));
  const wanted = new Set();
  for (const e of dirs) wanted.add(e.path);
  for (const e of files) wanted.add(e.path);
  for (const e of links) wanted.add(e.path);

  // Remove obsolete paths bottom-up without disturbing kept files. Control
  // files (.ccs-*) owned by the gateway are always preserved.
  let removed = 0;
  const prune = async (dirFull, dirRel) => {
    if (dirRel === ".workspace" || dirRel.startsWith(".workspace/")) {
      // .workspace is locked read-only after hydrate; reopen while syncing.
      await fsp.chmod(dirFull, 0o755).catch(() => {});
    }
    let list;
    try {
      list = await fsp.readdir(dirFull, { withFileTypes: true });
    } catch {
      return;
    }
    for (const d of list) {
      const rel = dirRel ? `${dirRel}/${d.name}` : d.name;
      if (rel.split("/")[0].startsWith(".ccs-")) continue;
      const full = path.join(dirFull, d.name);
      if (d.isDirectory()) {
        await prune(full, rel);
        if (!wanted.has(rel)) {
          try {
            await fsp.rmdir(full);
            removed++;
          } catch {
            /* non-empty directory with wanted descendants */
          }
        }
      } else if (!wanted.has(rel)) {
        await fsp.rm(full, { force: true });
        removed++;
      }
    }
  };
  await prune(workspaceDir, "");

  for (const d of dirs) {
    await fsp.mkdir(workspaceFull(workspaceDir, d.path), { recursive: true, mode: 0o755 });
  }

  const base = String(payload.base_url || "").replace(/\/+$/, "");
  const wsID = encodeURIComponent(payload.workspace_id || "");
  let totalBytes = 0;
  let downloaded = 0;
  let skipped = 0;

  // Identify files that actually differ from the manifest before presigning.
  const toDownload = [];
  for (const e of files) {
    const full = workspaceFull(workspaceDir, e.path);
    const mode = e.path.startsWith(".workspace/") ? 0o444 : (e.mode ? e.mode & 0o777 : 0o644);
    const st = await fsp.lstat(full).catch(() => null);
    if (st && st.isFile() && st.size === e.size) {
      let same = true;
      if (e.sha256) same = (await hashFile(full)) === e.sha256;
      if (same) {
        if ((st.mode & 0o777) !== mode) await fsp.chmod(full, mode).catch(() => {});
        skipped++;
        continue;
      }
    }
    toDownload.push({ e, full, mode });
  }

  const presignedMap = await presignGetBlobs(base, wsID, payload.token, toDownload.map((x) => x.e.sha256));
  const download = async ({ e, full, mode }) => {
    await fsp.mkdir(path.dirname(full), { recursive: true });
    if (e.path.startsWith(".workspace/")) {
      await fsp.chmod(path.dirname(full), 0o755).catch(() => {});
    }
    const res = await fetchBlobStream(base, wsID, payload.token, e.sha256, presignedMap);
    const tmp = path.join(path.dirname(full), `.ccs-tmp-${crypto.randomBytes(6).toString("hex")}`);
    try {
      await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(tmp));
      const lst = await fsp.stat(tmp);
      if (e.sha256) {
        const got = await hashFile(tmp);
        if (got !== e.sha256) throw new Error(`blob checksum mismatch: ${e.path}`);
      }
      totalBytes += lst.size;
      await fsp.chmod(tmp, mode);
      await fsp.rename(tmp, full);
      downloaded++;
    } catch (err) {
      await fsp.rm(tmp, { force: true }).catch(() => {});
      throw err;
    }
  };

  const concurrency = presignedMap ? 8 : 4;
  let next = 0;
  const worker = async () => {
    while (true) {
      const i = next++;
      if (i >= toDownload.length) return;
      await download(toDownload[i]);
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, toDownload.length || 1) }, worker));

  for (const l of links) {
    const full = workspaceFull(workspaceDir, l.path);
    const target = String(l.target || "");
    const resolved = path.resolve(path.dirname(full), target);
    if (resolved !== workspaceDir && !resolved.startsWith(workspaceDir + path.sep)) {
      continue;
    }
    await fsp.mkdir(path.dirname(full), { recursive: true });
    const cur = await fsp.readlink(full).catch(() => null);
    if (cur === target) continue;
    await fsp.rm(full, { recursive: true, force: true });
    await fsp.symlink(target, full).catch(() => {});
  }

  for (const d of dirs.filter((x) => x.path === ".workspace" || x.path.startsWith(".workspace/"))) {
    await fsp.chmod(workspaceFull(workspaceDir, d.path), 0o555).catch(() => {});
  }
  workspaceDirty = false;
  return { ok: true, entries: entries.length, bytes: totalBytes, downloaded, skipped, removed };
}

async function hashFile(full) {
  return await new Promise((resolve, reject) => {
    const h = crypto.createHash("sha256");
    const rs = fs.createReadStream(full);
    rs.on("error", reject);
    rs.on("data", (c) => h.update(c));
    rs.on("end", () => resolve(h.digest("hex")));
  });
}

async function dehydrateWorkspace(payload) {
  const workspaceDir = payloadWorkspaceDir(payload);
  await fsp.mkdir(workspaceDir, { recursive: true });
  const manifest = await fetchWorkspaceManifest(payload);
  const baseByPath = new Map();
  const knownShas = new Set();
  for (const e of manifest.entries || []) {
    baseByPath.set(e.path, e);
    if (e.sha256) knownShas.add(e.sha256);
  }

  const base = String(payload.base_url || "").replace(/\/+$/, "");
  const wsID = encodeURIComponent(payload.workspace_id || "");
  let uploaded = 0;
  const entries = [];
  let sizeBytes = 0;
  let fileCount = 0;
  const pendingBySha = new Map();

  const uploadViaGateway = async (sha, full) => {
    const head = await fetch(`${base}/internal/workspaces/${wsID}/blobs/${sha}`, {
      method: "HEAD",
      headers: syncHeaders(payload.token),
    });
    if (head.status === 404) {
      const res = await fetch(`${base}/internal/workspaces/${wsID}/blobs/${sha}`, {
        method: "PUT",
        headers: syncHeaders(payload.token, { "Content-Type": "application/octet-stream" }),
        body: Readable.toWeb(fs.createReadStream(full)),
        duplex: "half",
      });
      if (!res.ok) {
        const text = await res.text().catch(() => "");
        throw new Error(`upload blob ${sha.slice(0, 12)}: HTTP ${res.status} ${text.slice(0, 200)}`);
      }
      uploaded++;
    } else if (!head.ok) {
      throw new Error(`check blob ${sha.slice(0, 12)}: HTTP ${head.status}`);
    }
  };

  const walk = async (dirFull, dirRel) => {
    const list = await fsp.readdir(dirFull, { withFileTypes: true });
    for (const d of list) {
      const rel = dirRel ? `${dirRel}/${d.name}` : d.name;
      if (isIgnoredWorkspacePath(rel)) continue;
      const full = path.join(dirFull, d.name);
      const lst = await fsp.lstat(full);
      if (lst.isSymbolicLink()) {
        const target = await fsp.readlink(full);
        entries.push({ path: rel, type: "symlink", mode: lst.mode & 0o777, target });
        continue;
      }
      if (lst.isDirectory()) {
        entries.push({ path: rel, type: "dir", mode: lst.mode & 0o777 });
        await walk(full, rel);
        continue;
      }
      if (!lst.isFile()) continue;
      const sha = await hashFile(full);
      const mode = lst.mode & 0o777;
      const entry = { path: rel, type: "file", size: lst.size, mode, sha256: sha };
      const prev = baseByPath.get(rel);
      if (!(prev && prev.type === "file" && prev.sha256 === sha && prev.size === lst.size && prev.mode === mode)) {
        if (!knownShas.has(sha) && !pendingBySha.has(sha)) {
          pendingBySha.set(sha, { sha, full, size: lst.size });
        }
      }
      entries.push(entry);
      sizeBytes += lst.size;
      fileCount++;
    }
  };
  await walk(workspaceDir, "");

  const pending = Array.from(pendingBySha.values());
  if (pending.length > 0) {
    const presign = await presignPutBlobs(base, wsID, payload.token, pending);
    const toUpload = presign
      ? pending.filter((it) => !presign.existing.has(it.sha))
      : pending;
    const concurrency = presign ? 6 : 4;
    let next = 0;
    const worker = async () => {
      while (true) {
        const i = next++;
        if (i >= toUpload.length) return;
        const { sha, full, size } = toUpload[i];
        const directURL = presign?.urls.get(sha);
        if (directURL) {
          try {
            // Direct PUT to object storage; omit gateway bearer token.
            const res = await fetch(directURL, {
              method: "PUT",
              headers: {
                "Content-Type": "application/octet-stream",
                "Content-Length": String(size),
              },
              body: Readable.toWeb(fs.createReadStream(full)),
              duplex: "half",
            });
            if (res.ok) {
              uploaded++;
              continue;
            }
            console.error(`[workspace-sync] direct PUT ${sha.slice(0, 12)} returned HTTP ${res.status}; falling back to gateway`);
          } catch (err) {
            console.error(`[workspace-sync] direct PUT ${sha.slice(0, 12)} failed (${err?.message || err}); falling back to gateway`);
          }
        }
        await uploadViaGateway(sha, full);
      }
    };
    await Promise.all(Array.from({ length: Math.min(concurrency, toUpload.length || 1) }, worker));
  }

  entries.sort((a, b) => a.path.localeCompare(b.path));
  return { ok: true, entries, size_bytes: sizeBytes, file_count: fileCount, uploaded };
}

async function handleWorkspaceSync(pathname, req, res) {
  const raw = await readBody(req);
  let payload = {};
  try {
    payload = raw.length ? JSON.parse(raw.toString("utf8")) : {};
  } catch {
    return send(res, 400, { message: "invalid JSON body" });
  }
  if (!payload.workspace_id || !payload.base_url || !payload.token) {
    return send(res, 400, { message: "workspace_id, base_url and token are required" });
  }
  try {
    if (pathname === "/v1/workspace/hydrate") {
      const out = payload.incremental === true
        ? await hydrateWorkspaceIncremental(payload)
        : await hydrateWorkspace(payload);
      return send(res, 200, out);
    }
    const out = await dehydrateWorkspace(payload);
    return send(res, 200, out);
  } catch (err) {
    console.error(`[workspace-sync] ${pathname}: ${err?.stack || err}`);
    return send(res, 500, { ok: false, message: String(err?.message || err) });
  }
}

const server = http.createServer(async (req, res) => {
  touch();
  const url = new URL(req.url, "http://localhost");
  const pathname = url.pathname;

  try {
    if (req.method === "GET" && (pathname === "/" || pathname === "/healthz")) {
      if (quiescing) quiescing = false;
      touch();
      return send(res, 200, {
        status: "ok",
        message: "Claude Code sandbox runtime is active.",
        base_dir: BASE_DIR,
        build: BUILD,
      });
    }

    if (req.method === "GET" && pathname === "/v1/runtime/info") {
      const mem = process.memoryUsage();
      return send(res, 200, {
        build: BUILD,
        pid: process.pid,
        uptime_ms: Date.now() - STARTED_AT,
        rss_bytes: mem.rss,
        active_turn: activeTurn ? activeTurn.turnId : null,
        workspace_dirty: workspaceDirty,
        harness_preloaded: harnessPreloaded,
        quiescing,
      });
    }

    if (req.method === "POST" && pathname === "/v1/runtime/warmup") {
      let payload = {};
      try {
        const raw = await readBody(req);
        if (raw.length) payload = JSON.parse(raw.toString("utf8"));
      } catch {
        /* empty/invalid body is tolerated for warmup */
      }
      const harness = getHarness(payload.harness_type || "claude-agent-sdk");
      if (harness && typeof harness.warmup === "function") {
        try {
          await harness.warmup();
        } catch (err) {
          console.error(`[runtime] warmup: ${err?.message || err}`);
        }
      }
      harnessPreloaded = true;
      touch();
      return send(res, 200, { ok: true, harness_preloaded: true, build: BUILD });
    }

    if (req.method === "POST" && pathname === "/v1/runtime/resume-ack") {
      quiescing = false;
      touch();
      return send(res, 200, { ok: true, quiescing: false, build: BUILD, pid: process.pid });
    }

    if (req.method === "POST" && pathname === "/v1/runtime/quiesce") {
      if (activeTurn !== null) {
        return send(res, 409, { message: "a turn is active", active_turn: activeTurn.turnId });
      }
      quiescing = true;
      touch();
      try {
        spawnSync("sync", { stdio: "ignore" });
      } catch {
        /* best-effort flush */
      }
      try {
        server.closeIdleConnections();
      } catch {
        /* ignore */
      }
      res.on("finish", () => {
        setTimeout(() => {
          try {
            server.closeIdleConnections();
          } catch {
            /* ignore */
          }
        }, 10).unref();
      });
      return send(res, 200, { ok: true, quiescing: true, active_turn: null }, { Connection: "close" });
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
      workspaceDirty = true;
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

    if (req.method === "POST" && (pathname === "/v1/workspace/hydrate" || pathname === "/v1/workspace/dehydrate")) {
      return handleWorkspaceSync(pathname, req, res);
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
      if (quiescing) {
        return send(res, 503, { message: "runtime is quiescing" });
      }

      const workspace = path.resolve(payload.workspace || BASE_DIR);
      if (workspace !== BASE_DIR) {
        return send(res, 400, { message: "workspace must stay at " + BASE_DIR });
      }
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
        workspaceDirty = true;
        touch();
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

    if (req.method === "PUT" && pathname === "/v1/files/stream") {
      const rel = url.searchParams.get("path") || "";
      if (!rel) return send(res, 400, { message: "path is required" });
      const full = safePath(rel);
      await fsp.mkdir(path.dirname(full), { recursive: true });
      const tmp = full + ".ccs-stream-" + crypto.randomBytes(6).toString("hex");
      let bytes = 0;
      try {
        await pipeline(
          req,
          new Transform({
            transform(chunk, _enc, cb) {
              bytes += chunk.length;
              cb(null, chunk);
            },
          }),
          fs.createWriteStream(tmp),
        );
        await fsp.rename(tmp, full);
      } catch (err) {
        await fsp.rm(tmp, { force: true }).catch(() => {});
        return send(res, 500, { message: err.message });
      }
      workspaceDirty = true;
      return send(res, 200, { ok: true, path: rel, bytes });
    }

    if (req.method === "POST" && pathname === "/upload") {
      const body = await readBody(req);
      const parts = parseMultipart(body, req.headers["content-type"]);
      const file = parts.find((p) => p.filename);
      if (!file) return send(res, 400, { message: "no file part in upload" });
      const full = safePath(file.filename);
      await fsp.mkdir(path.dirname(full), { recursive: true });
      const tmp = full + ".ccs-upload-" + crypto.randomBytes(6).toString("hex");
      try {
        await fsp.writeFile(tmp, file.content);
        await fsp.rename(tmp, full);
      } catch (err) {
        await fsp.rm(tmp, { force: true }).catch(() => {});
        return send(res, 500, { message: err.message });
      }
      workspaceDirty = true;
      return send(res, 200, { message: `File '${file.filename}' uploaded successfully.` });
    }

    return send(res, 404, { message: `no route for ${req.method} ${pathname}` });
  } catch (err) {
    const denied = /Access denied/.test(err.message);
    return send(res, denied ? 403 : 500, { message: err.message });
  }
});

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
const cliArgs = process.argv.slice(2);
if (isMain && cliArgs[0] === "--once") {
  const prompt =
    cliArgs.slice(1).join(" ").trim() ||
    "List the files in the current workspace and summarize what this project is.";
  runOnce(prompt, { workspace: BASE_DIR })
    .then((code) => process.exit(code))
    .catch((err) => {
      console.error(`[fatal] ${err?.stack || err}`);
      process.exit(1);
    });
} else if (isMain) {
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
