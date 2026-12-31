import fs from "node:fs";
import path from "node:path";

function slugifySkillName(name, idx) {
  const base = String(name || "")
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, "-")
    .replace(/^-+|-+$/g, "");
  return `${String(idx + 1).padStart(2, "0")}-${base || "skill"}`;
}

function makeWritableSync(target) {
  let st;
  try {
    st = fs.lstatSync(target);
  } catch {
    return;
  }
  if (st.isSymbolicLink()) return;
  if (st.isDirectory()) {
    try {
      fs.chmodSync(target, 0o755);
    } catch {
      /* ignore */
    }
    for (const child of fs.readdirSync(target)) {
      makeWritableSync(path.join(target, child));
    }
  } else {
    try {
      fs.chmodSync(target, 0o644);
    } catch {
      /* ignore */
    }
  }
}

// Materialize full skill instructions into a read-only directory under
// workspace/.ccs-skills (ignored by Workspace CAS dehydrate/hydrate, and
// inside the working directory so blockReadsOutsideWorkingDirectories allows
// the model to read SKILL.md on demand).
export function materializeSkills(req) {
  const skills = req.skills || [];
  const baseDir = req.workspace || req.agent_home || "";
  const root = baseDir ? path.join(baseDir, ".ccs-skills") : "";
  if (root) {
    try {
      makeWritableSync(root);
      fs.rmSync(root, { recursive: true, force: true });
      if (skills.length > 0) {
        fs.mkdirSync(root, { recursive: true, mode: 0o755 });
      }
    } catch (err) {
      console.error(`[harness] prepare skills dir ${root}: ${err.message}`);
    }
  }
  if (skills.length === 0) return [];
  const index = [];
  for (let i = 0; i < skills.length; i++) {
    const s = skills[i] || {};
    const entry = {
      name: s.name || `skill-${i + 1}`,
      version: s.version || "",
      description: (s.description || "").trim(),
      path: "",
    };
    const body = (s.instructions_md || "").trim();
    if (root && body) {
      const dir = path.join(root, slugifySkillName(entry.name, i));
      const mdPath = path.join(dir, "SKILL.md");
      try {
        fs.mkdirSync(dir, { recursive: true, mode: 0o755 });
        const header = `# ${entry.name}${entry.version ? ` (v${entry.version})` : ""}\n\n`;
        fs.writeFileSync(mdPath, header + body + "\n", { mode: 0o444 });
        fs.chmodSync(mdPath, 0o444);
        fs.chmodSync(dir, 0o555);
        entry.path = mdPath;
      } catch (err) {
        console.error(`[harness] write skill ${entry.name}: ${err.message}`);
      }
    }
    index.push(entry);
  }
  if (root) {
    try {
      fs.chmodSync(root, 0o555);
    } catch {
      /* ignore */
    }
  }
  return index;
}

export function skillPrompt(skillIndex) {
  if (!Array.isArray(skillIndex) || skillIndex.length === 0) return "";
  const lines = skillIndex.map((s) => {
    const ver = s.version ? ` (v${s.version})` : "";
    const desc = s.description || "No description provided";
    const loc = s.path ? ` -> read \`${s.path}\`` : "";
    return `- **${s.name}**${ver}: ${desc}${loc}`;
  });
  return (
    "\n\nThe following user skills are available. Only read a skill's full instructions file when its description matches the current task:\n" +
    lines.join("\n")
  );
}
