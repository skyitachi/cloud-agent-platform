import fs from "node:fs";
import path from "node:path";

function isInsideDir(target, root) {
  return target === root || target.startsWith(root + path.sep);
}

// Resolve a caller-supplied path to its canonical realpath and refuse anything
// outside baseDir, including lexical traversal, symlink escapes, and broken symlinks.
export function safePath(p, baseDir) {
  const root = path.resolve(baseDir || "/workspace");
  let decoded;
  try {
    decoded = decodeURIComponent(p || "");
  } catch {
    throw new Error("Access denied: malformed path encoding");
  }
  if (decoded.includes("\0")) {
    throw new Error("Access denied: null byte in path");
  }
  const rel = decoded.replace(/^\/+/, "");
  const full = path.resolve(root, rel);
  if (!isInsideDir(full, root)) {
    throw new Error("Access denied: path must stay inside " + root);
  }

  let baseReal = root;
  try {
    baseReal = fs.realpathSync(root);
  } catch {
    /* baseDir may not exist yet in dev; fall back to lexical root */
  }

  // Walk up until the deepest existing path (lstat detects symlinks even if broken).
  let cur = full;
  while (true) {
    try {
      fs.lstatSync(cur);
      break;
    } catch (err) {
      if (err.code !== "ENOENT") {
        throw new Error("Access denied: cannot inspect path");
      }
      const parent = path.dirname(cur);
      if (parent === cur) break;
      cur = parent;
    }
  }

  let realCur;
  try {
    realCur = fs.realpathSync(cur);
  } catch {
    throw new Error("Access denied: symlink target cannot be resolved inside " + root);
  }
  if (!isInsideDir(realCur, baseReal)) {
    throw new Error("Access denied: resolved path escapes " + root);
  }
  if (cur === full) {
    return realCur;
  }

  const tail = path.relative(cur, full);
  const resolved = path.resolve(realCur, tail);
  if (!isInsideDir(resolved, baseReal)) {
    throw new Error("Access denied: resolved path escapes " + root);
  }
  return resolved;
}
