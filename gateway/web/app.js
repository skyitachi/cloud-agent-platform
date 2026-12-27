// Cloud Agent web client.
//
// All requests go to /api/*; the gateway injects the server-side API key. The
// selected tenant is sent as X-Tenant-ID (and as tenant_id on SSE URLs, since
// EventSource cannot set headers).
const state = {
  me: null,
  tenants: [],
  tenantId: null,
  workspaces: [],
  workspaceId: null,
  workspaceFiles: [],
  agents: [],
  agentId: null,
  sessions: [],
  sessionId: null,
  sessionTitle: "新对话",
  sessionRole: "editor",
  sessionMembers: [],
  skills: [],
  editingSkillId: null,
  editingAgentId: null,
  usage: null,
  audit: [],
  members: [],
  membersOpen: false,
  source: null,
  busy: false,
  composing: false,
  pinnedToBottom: true,
  currentTurnId: null,
  assistantText: "",
  assistantReasoning: "",
  sawText: false,
  assistantBubble: null,
  reasoningEl: null,
  activityEl: null,
  toolNames: new Map(),
};

const $ = (id) => document.getElementById(id);
const messagesEl = $("messages");
const emptyEl = $("empty");
const inputEl = $("input");
const sendEl = $("send");
const statusEl = $("status");
const statusTextEl = $("status-text");
const tenantSelect = $("tenant-select");
const workspaceSelect = $("workspace-select");
const workspaceModal = $("workspace-modal");
const sessionMembersModal = $("session-members-modal");
const loginModal = $("login-modal");
const skillsModal = $("skills-modal");
const agentsModal = $("agents-modal");
const usageModal = $("usage-modal");
const auditModal = $("audit-modal");
const agentSelect = $("agent-select");
const sessionListEl = $("session-list");
const sessionCountEl = $("session-count");
const sessionTitleEl = $("session-title");
const sessionSubEl = $("session-sub");
const sidebarEl = $("sidebar");
const backdropEl = $("backdrop");
const membersModal = $("members-modal");
const membersListEl = $("members-list");
const membersSubEl = $("members-sub");
const memberForm = $("member-form");
const toastEl = $("toast");

const uuid = () =>
  globalThis.crypto && crypto.randomUUID
    ? crypto.randomUUID()
    : "cm_" + Date.now().toString(36) + Math.random().toString(36).slice(2);

function escapeHTML(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  })[c]);
}

/* ---------------- markdown ---------------- */

// Small, self-contained Markdown renderer for agent replies. Everything from
// the model is escaped; only the tags emitted here can reach innerHTML.
function safeUrl(raw) {
  const url = String(raw || "").trim();
  if (!url || /[\u0000-\u001f\s]/.test(url)) return "";
  if (/^(https?:\/\/|mailto:|\/(?!\/)|#)/i.test(url)) return url;
  return "";
}

function formatInline(s) {
  s = s.replace(/\*\*\*([^*\n]+)\*\*\*/g, "<strong><em>$1</em></strong>");
  s = s.replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>");
  s = s.replace(/(^|[^*])\*([^*\n]+)\*(?!\*)/g, "$1<em>$2</em>");
  s = s.replace(/(^|[^\w])__([^_\n]+)__(?!\w)/g, "$1<strong>$2</strong>");
  s = s.replace(/(^|[^\w])_([^_\n]+)_(?!\w)/g, "$1<em>$2</em>");
  s = s.replace(/~~([^~\n]+)~~/g, "<del>$1</del>");
  return s;
}

function renderInline(text) {
  const tokens = [];
  const stash = (html) => {
    tokens.push(html);
    return "\u0000" + (tokens.length - 1) + "\u0000";
  };
  const restore = (s) => s.replace(/\u0000(\d+)\u0000/g, (_, n) => tokens[Number(n)] ?? "");

  let s = String(text || "").replace(/\u0000/g, "");

  // Inline code spans are stashed first so emphasis/link rules leave them alone.
  s = s.replace(/(`+)([^\n]*?)\1/g, (_, ticks, code) => {
    let c = code;
    if (c.length >= 2 && c.startsWith(" ") && c.endsWith(" ") && c.trim() !== "") {
      c = c.slice(1, -1);
    }
    return stash("<code>" + escapeHTML(c) + "</code>");
  });

  s = s.replace(/!\[([^\]]*)\]\(([^)\s]+)(?:\s+"([^"]*)")?\)/g, (m, alt, url, title) => {
    const src = safeUrl(url);
    if (!src) return m;
    const titleAttr = title ? ' title="' + escapeHTML(title) + '"' : "";
    return stash(
      '<img src="' + escapeHTML(src) + '" alt="' + escapeHTML(alt) + '"' + titleAttr + ' loading="lazy">',
    );
  });

  s = s.replace(/\[([^\]]+)\]\(([^)\s]+)(?:\s+"([^"]*)")?\)/g, (m, label, url, title) => {
    const href = safeUrl(url);
    if (!href) return m;
    const titleAttr = title ? ' title="' + escapeHTML(title) + '"' : "";
    const labelHtml = restore(formatInline(escapeHTML(label)));
    return stash(
      '<a href="' + escapeHTML(href) + '"' + titleAttr + ' target="_blank" rel="noreferrer">' +
        labelHtml + "</a>",
    );
  });

  s = s.replace(/https?:\/\/[^\s<>"'`]+/g, (url) => {
    let clean = url;
    let suffix = "";
    while (/[.,;:!?]$/.test(clean)) {
      suffix = clean.slice(-1) + suffix;
      clean = clean.slice(0, -1);
    }
    while (clean.endsWith(")")) {
      const opens = (clean.match(/\(/g) || []).length;
      const closes = (clean.match(/\)/g) || []).length;
      if (closes <= opens) break;
      suffix = ")" + suffix;
      clean = clean.slice(0, -1);
    }
    if (!clean) return url;
    return stash(
      '<a href="' + escapeHTML(clean) + '" target="_blank" rel="noreferrer">' +
        escapeHTML(clean) + "</a>",
    ) + suffix;
  });

  s = formatInline(escapeHTML(s));
  s = s.replace(/\n/g, "<br>");
  return restore(s);
}

function splitTableRow(line) {
  let s = line.trim();
  if (s.startsWith("|")) s = s.slice(1);
  if (s.endsWith("|") && !s.endsWith("\\|")) s = s.slice(0, -1);
  const cells = [];
  let cur = "";
  let inCode = false;
  for (let j = 0; j < s.length; j++) {
    const ch = s[j];
    if (ch === "\\" && s[j + 1] === "|") {
      cur += "|";
      j++;
      continue;
    }
    if (ch === "`") {
      inCode = !inCode;
      cur += ch;
      continue;
    }
    if (ch === "|" && !inCode) {
      cells.push(cur.trim());
      cur = "";
      continue;
    }
    cur += ch;
  }
  cells.push(cur.trim());
  return cells;
}

function isTableDelimiter(line) {
  if (!line || !line.includes("-")) return false;
  const cells = splitTableRow(line);
  return cells.length > 0 && cells.every((c) => /^:?-{1,}:?$/.test(c.trim()));
}

function tableAlign(cell) {
  const t = cell.trim();
  const left = t.startsWith(":");
  const right = t.endsWith(":");
  if (left && right) return "center";
  if (right) return "right";
  if (left) return "left";
  return "";
}

const listItemRe = /^(\s*)([-*+]|\d+[.)])\s+(.*)$/;

function parseList(lines, start, baseIndent) {
  const first = lines[start].match(listItemRe);
  const ordered = /^\d/.test(first[2]);
  const items = [];
  let i = start;

  while (i < lines.length) {
    const line = lines[i];
    if (/^\s*$/.test(line)) {
      let k = i + 1;
      while (k < lines.length && /^\s*$/.test(lines[k])) k++;
      const nextItem = k < lines.length ? lines[k].match(listItemRe) : null;
      if (nextItem && nextItem[1].length >= baseIndent) {
        i = k;
        continue;
      }
      break;
    }
    const m = line.match(listItemRe);
    if (!m) {
      if (items.length && /^\s+/.test(line)) {
        items[items.length - 1].html += "<br>" + renderInline(line.trim());
        i++;
        continue;
      }
      break;
    }
    const indent = m[1].length;
    if (indent < baseIndent) break;
    if (indent > baseIndent) {
      if (!items.length) break;
      const [nested, next] = parseList(lines, i, indent);
      items[items.length - 1].html += nested;
      i = next;
      continue;
    }
    if (/^\d/.test(m[2]) !== ordered) break;
    let body = m[3];
    let cls = "";
    let prefix = "";
    const task = body.match(/^\[([ xX])\]\s+(.*)$/);
    if (task) {
      const checked = task[1].toLowerCase() === "x";
      prefix = '<input type="checkbox" disabled' + (checked ? " checked" : "") + "> ";
      body = task[2];
      cls = ' class="task-item"';
    }
    items.push({ html: prefix + renderInline(body), cls });
    i++;
  }

  const tag = ordered ? "ol" : "ul";
  let html = "<" + tag + ">";
  for (const item of items) {
    html += "<li" + item.cls + ">" + item.html + "</li>";
  }
  html += "</" + tag + ">";
  return [html, i];
}

function isBlockStart(lines, i) {
  const line = lines[i];
  if (/^\s*$/.test(line)) return true;
  if (/^\s{0,3}(`{3,}|~{3,})/.test(line)) return true;
  if (/^\s{0,3}#{1,6}\s+/.test(line)) return true;
  if (/^\s{0,3}([-*_])(?:[ \t]*\1){2,}[ \t]*$/.test(line)) return true;
  if (/^\s{0,3}>/.test(line)) return true;
  if (listItemRe.test(line)) return true;
  if (line.includes("|") && i + 1 < lines.length && isTableDelimiter(lines[i + 1])) return true;
  return false;
}

function renderMarkdown(text) {
  const lines = String(text || "").replace(/\r\n?/g, "\n").split("\n");
  let html = "";
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];

    if (/^\s*$/.test(line)) {
      i++;
      continue;
    }

    const fence = line.match(/^\s{0,3}(`{3,}|~{3,})\s*([^\s`]*)/);
    if (fence) {
      const marker = fence[1][0];
      const minLen = fence[1].length;
      const lang = fence[2] || "";
      const closer = new RegExp("^\\s{0,3}" + marker + "{" + minLen + ",}\\s*$");
      const code = [];
      i++;
      while (i < lines.length && !closer.test(lines[i])) {
        code.push(lines[i]);
        i++;
      }
      if (i < lines.length) i++;
      const cls = lang ? ' class="language-' + escapeHTML(lang) + '"' : "";
      html += "<pre><code" + cls + ">" + escapeHTML(code.join("\n")) + "</code></pre>";
      continue;
    }

    const heading = line.match(/^\s{0,3}(#{1,6})\s+(.*)$/);
    if (heading) {
      const level = heading[1].length;
      const headingText = heading[2].replace(/\s+#+\s*$/, "").trim();
      html += "<h" + level + ">" + renderInline(headingText) + "</h" + level + ">";
      i++;
      continue;
    }

    if (/^\s{0,3}([-*_])(?:[ \t]*\1){2,}[ \t]*$/.test(line)) {
      html += "<hr>";
      i++;
      continue;
    }

    if (/^\s{0,3}>/.test(line)) {
      const quoted = [];
      while (i < lines.length && /^\s{0,3}>/.test(lines[i])) {
        quoted.push(lines[i].replace(/^\s{0,3}>\s?/, ""));
        i++;
      }
      html += "<blockquote>" + renderMarkdown(quoted.join("\n")) + "</blockquote>";
      continue;
    }

    if (line.includes("|") && i + 1 < lines.length && isTableDelimiter(lines[i + 1])) {
      const headCells = splitTableRow(line);
      const aligns = splitTableRow(lines[i + 1]).map(tableAlign);
      i += 2;
      const alignAttr = (idx) => (aligns[idx] ? ' style="text-align:' + aligns[idx] + '"' : "");
      let table = '<div class="table-wrap"><table><thead><tr>';
      headCells.forEach((cell, idx) => {
        table += "<th" + alignAttr(idx) + ">" + renderInline(cell) + "</th>";
      });
      table += "</tr></thead><tbody>";
      while (i < lines.length && lines[i].trim() !== "" && lines[i].includes("|")) {
        const cells = splitTableRow(lines[i]);
        table += "<tr>";
        for (let c = 0; c < headCells.length; c++) {
          table += "<td" + alignAttr(c) + ">" + renderInline(cells[c] || "") + "</td>";
        }
        table += "</tr>";
        i++;
      }
      html += table + "</tbody></table></div>";
      continue;
    }

    if (listItemRe.test(line)) {
      const [listHtml, next] = parseList(lines, i, line.match(listItemRe)[1].length);
      html += listHtml;
      i = next;
      continue;
    }

    const para = [];
    while (i < lines.length && !isBlockStart(lines, i)) {
      para.push(lines[i]);
      i++;
    }
    if (!para.length) {
      i++;
      continue;
    }
    html += "<p>" + renderInline(para.join("\n")) + "</p>";
  }

  return html;
}

function initials(name, email) {
  const source = (name || email || "?").trim();
  const bits = source.split(/\s+/).filter(Boolean);
  if (bits.length >= 2) return (bits[0][0] + bits[1][0]).toUpperCase();
  return source.slice(0, 2).toUpperCase();
}

function roleLabel(role) {
  return {
    owner: "所有者", admin: "管理员", member: "成员", viewer: "只读",
    editor: "编辑者",
  }[role] || role || "";
}

function isReadOnlyUser() {
  return state.me?.role === "viewer" || state.sessionRole === "viewer";
}

function updateSendButton() {
  const readOnly = isReadOnlyUser();
  if (state.busy) {
    sendEl.classList.add("stop");
    sendEl.disabled = false;
    sendEl.title = "停止生成";
    sendEl.setAttribute("aria-label", "停止生成");
    return;
  }
  sendEl.classList.remove("stop");
  sendEl.title = "发送";
  sendEl.setAttribute("aria-label", "发送");
  sendEl.disabled = readOnly || inputEl.value.trim().length === 0;
}

function updateComposerState() {
  const readOnly = isReadOnlyUser();
  inputEl.disabled = readOnly;
  inputEl.placeholder = readOnly ? "只读成员无法发言" : "给 Agent 发消息…";
  updateSendButton();
}

function formatTime(iso) {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  const diff = (Date.now() - d.getTime()) / 1000;
  if (diff < 60) return "刚刚";
  if (diff < 3600) return Math.floor(diff / 60) + " 分钟前";
  if (diff < 86400) return Math.floor(diff / 3600) + " 小时前";
  return d.toLocaleDateString();
}

function tenantName() {
  const t = state.tenants.find((x) => x.tenant_id === state.tenantId);
  return t ? t.name : "";
}

function agentName(id) {
  const a = state.agents.find((x) => x.agent_id === (id || state.agentId));
  return a ? a.name : "Agent";
}

function canManage() {
  return !!state.me && (state.me.role === "owner" || state.me.role === "admin");
}

function workspaceName(id) {
  const w = state.workspaces.find((x) => x.workspace_id === (id || state.workspaceId));
  return w ? w.name : "默认工作区";
}

function setStatus(text, kind = "") {
  statusTextEl.textContent = text;
  statusEl.className = "status" + (kind ? " " + kind : "");
}

let toastTimer = null;
function toast(text) {
  toastEl.textContent = text;
  toastEl.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    toastEl.hidden = true;
  }, 2600);
}

async function api(path, options = {}) {
  const headers = { ...(options.headers || {}) };
  if (options.body && !headers["Content-Type"]) headers["Content-Type"] = "application/json";
  if (state.tenantId) headers["X-Tenant-ID"] = state.tenantId;
  const res = await fetch(path, { ...options, headers });
  const raw = await res.text();
  let body = {};
  try {
    body = raw ? JSON.parse(raw) : {};
  } catch {
    body = { error: raw };
  }
  if (!res.ok) {
    const err = new Error(body.error || "HTTP " + res.status);
    err.status = res.status;
    throw err;
  }
  return body;
}

/* ---------------- loading ---------------- */

async function loadMe() {
  state.me = await api("/api/v1/me");
  renderUser();
  updateComposerState();
}

async function loadTenants() {
  const data = await api("/api/v1/tenants");
  state.tenants = data.tenants || [];
  const stored = localStorage.getItem("ccs_tenant_id");
  const pick = state.tenants.find((t) => t.tenant_id === stored) || state.tenants[0] || null;
  state.tenantId = pick ? pick.tenant_id : null;
  if (state.tenantId) localStorage.setItem("ccs_tenant_id", state.tenantId);
  else localStorage.removeItem("ccs_tenant_id");
  renderTenants();
}

async function loadAgents() {
  const data = await api("/api/v1/agents");
  state.agents = data.agents || [];
  const stored = localStorage.getItem("ccs_agent_id");
  const pick = state.agents.find((a) => a.agent_id === stored) || state.agents[0] || null;
  state.agentId = pick ? pick.agent_id : null;
  if (state.agentId) localStorage.setItem("ccs_agent_id", state.agentId);
  renderAgents();
}

async function loadWorkspaces() {
  const data = await api("/api/v1/workspaces");
  state.workspaces = data.workspaces || [];
  const stored = localStorage.getItem("ccs_workspace_id");
  const pick =
    state.workspaces.find((w) => w.workspace_id === stored) ||
    state.workspaces.find((w) => w.slug === "default") ||
    state.workspaces[0] ||
    null;
  state.workspaceId = pick ? pick.workspace_id : null;
  if (state.workspaceId) localStorage.setItem("ccs_workspace_id", state.workspaceId);
  else localStorage.removeItem("ccs_workspace_id");
  renderWorkspaces();
}

async function loadSessions() {
  const qs = state.workspaceId
    ? "?workspace_id=" + encodeURIComponent(state.workspaceId)
    : "";
  const data = await api("/api/v1/sessions" + qs);
  state.sessions = data.sessions || [];
  if (state.sessionId && !state.sessions.some((s) => s.session_id === state.sessionId)) {
    state.sessionId = null;
    localStorage.removeItem("ccs_session_id");
  }
  renderSessions();
}

async function loadMembers() {
  const data = await api(
    "/api/v1/tenants/" + encodeURIComponent(state.tenantId) + "/members",
  );
  state.members = data.members || [];
  renderMembers();
}

/* ---------------- rendering ---------------- */

function renderUser() {
  const user = state.me?.user || {};
  const tenant = state.me?.tenant || {};
  $("user-avatar").textContent = initials(user.display_name, user.email);
  $("user-name").textContent = user.display_name || user.email || user.user_id || "用户";
  $("user-role").textContent = roleLabel(state.me?.role) + " · " + (tenant.name || "");
}

function renderTenants() {
  tenantSelect.replaceChildren();
  for (const t of state.tenants) {
    const opt = document.createElement("option");
    opt.value = t.tenant_id;
    opt.textContent = t.name;
    tenantSelect.appendChild(opt);
  }
  if (state.tenantId) tenantSelect.value = state.tenantId;
  tenantSelect.disabled = state.tenants.length === 0;
}

function renderWorkspaces() {
  workspaceSelect.replaceChildren();
  for (const w of state.workspaces) {
    const opt = document.createElement("option");
    opt.value = w.workspace_id;
    opt.textContent = w.name + (w.slug && w.slug !== "default" ? " · " + w.slug : "");
    workspaceSelect.appendChild(opt);
  }
  if (state.workspaceId) workspaceSelect.value = state.workspaceId;
  workspaceSelect.disabled = state.workspaces.length === 0;
}

function renderAgents() {
  agentSelect.replaceChildren();
  for (const a of state.agents) {
    const opt = document.createElement("option");
    opt.value = a.agent_id;
    opt.textContent = a.model ? a.name + " · " + a.model : a.name;
    agentSelect.appendChild(opt);
  }
  if (state.agentId) agentSelect.value = state.agentId;
  agentSelect.disabled = state.agents.length === 0;
}

function renderSessions() {
  sessionListEl.replaceChildren();
  sessionCountEl.textContent = state.sessions.length ? String(state.sessions.length) : "";
  if (state.sessions.length === 0) {
    const empty = document.createElement("div");
    empty.className = "session-empty";
    empty.textContent = state.tenantId ? "还没有会话" : "没有可用的工作区";
    sessionListEl.appendChild(empty);
    return;
  }
  for (const s of state.sessions) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "session-item" + (s.session_id === state.sessionId ? " active" : "");
    btn.dataset.id = s.session_id;
    const title = document.createElement("span");
    title.className = "session-title";
    title.textContent = s.title || "未命名会话";
    const time = document.createElement("span");
    time.className = "session-time";
    time.textContent = formatTime(s.updated_at);
    btn.append(title, time);
    btn.addEventListener("click", () => selectSession(s.session_id));
    sessionListEl.appendChild(btn);
  }
}

function markActiveSession() {
  for (const item of sessionListEl.querySelectorAll(".session-item")) {
    item.classList.toggle("active", item.dataset.id === state.sessionId);
  }
}

function showEmpty() {
  emptyEl.hidden = false;
}

function hideEmpty() {
  emptyEl.hidden = true;
}

function clearMessages() {
  for (const node of messagesEl.querySelectorAll(".msg, .system")) node.remove();
  state.pinnedToBottom = true;
  showEmpty();
}

function scrollToBottom(force = false) {
  if (force || state.pinnedToBottom) {
    messagesEl.scrollTop = messagesEl.scrollHeight;
  }
}

messagesEl.addEventListener("scroll", () => {
  const gap = messagesEl.scrollHeight - messagesEl.scrollTop - messagesEl.clientHeight;
  state.pinnedToBottom = gap < 120;
});

function addSystem(text, kind = "") {
  hideEmpty();
  const div = document.createElement("div");
  div.className = "system" + (kind ? " " + kind : "");
  div.textContent = text;
  messagesEl.appendChild(div);
  scrollToBottom();
}

function addMessage(role, text, markdown = false) {
  hideEmpty();
  const row = document.createElement("div");
  row.className = "msg " + role;
  const avatar = document.createElement("div");
  avatar.className = "avatar";
  avatar.textContent = role === "user"
    ? initials(state.me?.user?.display_name, state.me?.user?.email)
    : "✦";
  const bubble = document.createElement("div");
  bubble.className = "bubble " + role;
  const content = document.createElement("div");
  content.className = "text";
  if (markdown && role === "assistant") content.innerHTML = renderMarkdown(text);
  else content.textContent = text;
  bubble.appendChild(content);
  row.append(avatar, bubble);
  messagesEl.appendChild(row);
  scrollToBottom(role === "user");
  return bubble;
}

function ensureAssistant() {
  if (state.assistantBubble) return state.assistantBubble;
  hideEmpty();
  const row = document.createElement("div");
  row.className = "msg assistant";
  const avatar = document.createElement("div");
  avatar.className = "avatar";
  avatar.textContent = "✦";
  const bubble = document.createElement("div");
  bubble.className = "bubble assistant";

  const reasoning = document.createElement("details");
  reasoning.className = "reasoning";
  reasoning.hidden = true;
  const summary = document.createElement("summary");
  summary.textContent = "思考过程";
  const pre = document.createElement("pre");
  reasoning.append(summary, pre);

  const activity = document.createElement("div");
  activity.className = "activity";
  activity.hidden = true;

  const text = document.createElement("div");
  text.className = "text";

  bubble.append(reasoning, activity, text);
  row.append(avatar, bubble);
  messagesEl.appendChild(row);

  state.assistantBubble = bubble;
  state.reasoningEl = reasoning;
  state.activityEl = activity;
  scrollToBottom();
  return bubble;
}

function appendText(text) {
  if (!text) return;
  state.sawText = true;
  state.assistantText += text;
  const bubble = ensureAssistant();
  bubble.querySelector(".text").innerHTML = renderMarkdown(state.assistantText);
  scrollToBottom();
}

function appendReasoning(text) {
  if (!text) return;
  state.assistantReasoning += text;
  ensureAssistant();
  state.reasoningEl.hidden = false;
  state.reasoningEl.querySelector("pre").textContent = state.assistantReasoning;
}

function addActivity(text) {
  ensureAssistant();
  state.activityEl.hidden = false;
  const line = document.createElement("div");
  line.className = "activity-line";
  line.textContent = text;
  state.activityEl.appendChild(line);
  scrollToBottom();
}

/* ---------------- chat ---------------- */

function closeSource() {
  if (state.source) {
    state.source.close();
    state.source = null;
  }
}

function resetTurn() {
  state.assistantBubble = null;
  state.reasoningEl = null;
  state.activityEl = null;
  state.assistantText = "";
  state.assistantReasoning = "";
  state.sawText = false;
  state.toolNames.clear();
}

function finishTurn(errorText) {
  if (errorText) {
    addSystem(errorText, "error");
    setStatus("出错", "error");
  } else {
    setStatus("就绪", "ok");
  }
  closeSource();
  state.busy = false;
  state.currentTurnId = null;
  updateComposerState();
  if (!inputEl.disabled) inputEl.focus();
  setTimeout(() => loadSessions().catch(() => {}), 250);
}

function resetStreamingState() {
  closeSource();
  state.busy = false;
  state.currentTurnId = null;
  resetTurn();
  updateComposerState();
}

async function interruptTurn() {
  if (!state.sessionId || !state.currentTurnId) return;
  try {
    await api(
      "/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/interrupt",
      { method: "POST", body: "{}" },
    );
    setStatus("正在停止…", "busy");
  } catch (err) {
    toast("停止失败：" + err.message);
  }
}

function handleEvent(kind, ev) {
  if (!ev) return;
  if (state.currentTurnId && ev.turn_id && ev.turn_id !== state.currentTurnId) return;
  const data = ev.data || {};
  switch (kind) {
    case "turn.queued":
      setStatus("排队中…", "busy");
      break;
    case "turn.started":
      setStatus("思考中…", "busy");
      break;
    case "assistant.text.delta":
      appendText(data.text || "");
      break;
    case "assistant.reasoning.delta":
      appendReasoning(data.text || "");
      break;
    case "tool.started":
      if (data.call_id && data.name) state.toolNames.set(data.call_id, data.name);
      addActivity("🔧 " + (data.name || "tool") + " 开始");
      break;
    case "tool.completed": {
      const name = state.toolNames.get(data.call_id) || "tool";
      addActivity((data.status === "error" ? "❌ " : "✅ ") + name + " 完成");
      break;
    }
    case "turn.completed":
      if (!state.sawText && data.result) appendText(data.result);
      finishTurn();
      break;
    case "turn.failed":
      finishTurn(data.message || "turn failed");
      break;
    case "turn.canceled":
      finishTurn("已取消");
      break;
  }
}

const EVENT_KINDS = [
  "turn.queued",
  "turn.started",
  "assistant.text.delta",
  "assistant.reasoning.delta",
  "tool.started",
  "tool.completed",
  "turn.completed",
  "turn.failed",
  "turn.canceled",
];

function subscribe() {
  closeSource();
  const params = new URLSearchParams({ last_event_id: "0" });
  if (state.tenantId) params.set("tenant_id", state.tenantId);
  const es = new EventSource(
    "/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/events?" + params,
  );
  state.source = es;
  for (const kind of EVENT_KINDS) {
    es.addEventListener(kind, (e) => {
      try {
        handleEvent(kind, JSON.parse(e.data));
      } catch {
        /* ignore malformed events */
      }
    });
  }
  es.onopen = () => {
    if (state.busy) setStatus("思考中…", "busy");
  };
  es.onerror = () => {
    if (state.busy) setStatus("连接中断，重连中…", "error");
  };
}

function makeTitle(text) {
  const line = String(text).split("\n")[0].trim();
  return line.length > 42 ? line.slice(0, 41) + "…" : line || "新对话";
}

async function send() {
  const rawDraft = inputEl.value;
  const text = rawDraft.trim();
  if (!text) return;
  if (state.busy) {
    toast("Agent 正在回复中，请稍候");
    return;
  }
  if (isReadOnlyUser()) {
    toast("当前会话为只读权限");
    return;
  }
  if (!state.tenantId) {
    toast("请先选择工作区");
    return;
  }
  if (!state.agentId) {
    toast("当前工作区没有可用 Agent");
    return;
  }

  state.busy = true;
  state.currentTurnId = null;
  inputEl.value = "";
  autosize();
  updateComposerState();
  resetTurn();
  addMessage("user", text);
  state.pinnedToBottom = true;
  setStatus("提交中…", "busy");

  try {
    if (!state.sessionId) {
      const title = makeTitle(text);
      const created = await api("/api/v1/sessions", {
        method: "POST",
        body: JSON.stringify({
          agent_id: state.agentId,
          title,
          workspace_id: state.workspaceId || undefined,
        }),
      });
      state.sessionId = created.session_id;
      state.sessionTitle = title;
      localStorage.setItem("ccs_session_id", state.sessionId);
      sessionTitleEl.textContent = title;
      sessionSubEl.textContent = agentName() + " · " + workspaceName() + " · " + tenantName();
      await loadSessions();
      markActiveSession();
    }
    const data = await api(
      "/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/turns",
      {
        method: "POST",
        body: JSON.stringify({
          client_msg_id: uuid(),
          message: { parts: [{ type: "text", text }] },
        }),
      },
    );
    state.currentTurnId = data.turn_id;
    subscribe();
  } catch (err) {
    // Restore the draft so a transient network/API error never loses text.
    if (!inputEl.value.trim()) {
      inputEl.value = rawDraft;
      autosize();
    }
    updateComposerState();
    finishTurn("发送失败：" + err.message);
  }
}

async function forkSession() {
  if (!state.sessionId) {
    toast("请先选择或创建会话");
    return;
  }
  try {
    const data = await api(
      "/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/fork",
      { method: "POST", body: "{}" },
    );
    if (data.workspace_id && data.workspace_id !== state.workspaceId) {
      await loadWorkspaces();
      state.workspaceId = data.workspace_id;
      localStorage.setItem("ccs_workspace_id", data.workspace_id);
      renderWorkspaces();
    }
    await loadSessions();
    if (data.session_id) {
      await selectSession(data.session_id);
    }
    toast("已复制会话");
  } catch (err) {
    toast("复制会话失败：" + err.message);
  }
}

async function selectSession(id, opts = {}) {
  resetStreamingState();
  state.sessionId = id;
  localStorage.setItem("ccs_session_id", id);
  markActiveSession();
  try {
    const data = await api("/api/v1/sessions/" + encodeURIComponent(id));
    const session = data.session || {};
    state.sessionRole = data.role || (state.me?.role === "viewer" ? "viewer" : "editor");
    updateComposerState();
    state.sessionTitle = session.title || "未命名会话";
    sessionTitleEl.textContent = state.sessionTitle;
    if (session.agent_id && state.agents.some((a) => a.agent_id === session.agent_id)) {
      state.agentId = session.agent_id;
      renderAgents();
    }
    sessionSubEl.textContent =
      agentName(session.agent_id) + " · " + workspaceName(session.workspace_id) + " · " + tenantName() +
      (state.sessionRole === "viewer" ? " · 只读" : "");
    clearMessages();
    const messages = data.messages || [];
    for (const m of messages) {
      const text = (m.parts || [])
        .filter((p) => p.type === "text")
        .map((p) => p.text || "")
        .join("");
      if (!text) continue;
      addMessage(m.role === "assistant" ? "assistant" : "user", text, m.role === "assistant");
    }
    if (messages.length === 0) showEmpty();
    markActiveSession();
    if (!opts.silent) closeSidebar();
    inputEl.focus();
  } catch (err) {
    if (err.status === 404 || err.status === 403) {
      state.sessionId = null;
      localStorage.removeItem("ccs_session_id");
      newChat();
      toast(err.status === 403 ? "没有权限访问该会话" : "会话不存在或不属于当前工作区");
    } else {
      toast("加载会话失败：" + err.message);
    }
  }
}

function newChat(opts = {}) {
  resetStreamingState();
  state.sessionId = null;
  state.currentTurnId = null;
  state.sessionRole = state.me?.role === "viewer" ? "viewer" : "editor";
  updateComposerState();
  state.sessionTitle = "新对话";
  localStorage.removeItem("ccs_session_id");
  clearMessages();
  sessionTitleEl.textContent = "新对话";
  sessionSubEl.textContent = state.tenantId
    ? agentName() + " · " + workspaceName() + " · " + tenantName()
    : "与你的 Agent 开始协作";
  markActiveSession();
  if (opts.focus !== false) inputEl.focus();
  if (opts.closeSidebar !== false) closeSidebar();
}

/* ---------------- tenant / agent / members ---------------- */

async function switchTenant(id) {
  if (!id || id === state.tenantId) return;
  state.tenantId = id;
  localStorage.setItem("ccs_tenant_id", id);
  closeSource();
  state.sessionId = null;
  localStorage.removeItem("ccs_session_id");
  clearMessages();
  sessionTitleEl.textContent = "新对话";
  state.workspaceId = null;
  try {
    await loadMe();
    await loadAgents();
    await loadWorkspaces();
    await loadSessions();
    newChat({ focus: false });
    setStatus("就绪", "ok");
    toast("已切换到 " + tenantName());
  } catch (err) {
    toast("切换工作区失败：" + err.message);
  }
  closeSidebar();
}

function switchAgent(id) {
  state.agentId = id;
  localStorage.setItem("ccs_agent_id", id);
  sessionSubEl.textContent = agentName() + " · " + workspaceName() + " · " + tenantName();
  if (state.sessionId) toast("Agent 选择将用于新会话");
}

async function switchWorkspace(id) {
  if (!id || id === state.workspaceId) return;
  state.workspaceId = id;
  localStorage.setItem("ccs_workspace_id", id);
  closeSource();
  state.sessionId = null;
  localStorage.removeItem("ccs_session_id");
  clearMessages();
  try {
    await loadSessions();
    newChat({ focus: false });
    if (!workspaceModal.hidden) {
      openWorkspaceModal();
    }
    toast("已切换到工作区 " + workspaceName());
  } catch (err) {
    toast("切换工作区失败：" + err.message);
  }
  closeSidebar();
}

async function createWorkspace() {
  const name = (prompt("新工作区名称") || "").trim();
  if (!name) return;
  try {
    const data = await api("/api/v1/workspaces", {
      method: "POST",
      body: JSON.stringify({ name }),
    });
    await loadWorkspaces();
    const id = data.workspace?.workspace_id;
    if (id) {
      state.workspaceId = id;
      localStorage.setItem("ccs_workspace_id", id);
      renderWorkspaces();
      closeSource();
      state.sessionId = null;
      localStorage.removeItem("ccs_session_id");
      clearMessages();
      await loadSessions();
      newChat({ focus: false });
      toast("已创建并切换到工作区 " + name);
    }
  } catch (err) {
    toast("创建工作区失败：" + err.message);
  }
}

function fileURL(rel) {
  const encoded = String(rel)
    .split("/")
    .map(encodeURIComponent)
    .join("/");
  let url =
    "/api/v1/workspaces/" +
    encodeURIComponent(state.workspaceId) +
    "/files/" +
    encoded;
  if (state.tenantId) url += "?tenant_id=" + encodeURIComponent(state.tenantId);
  return url;
}

function formatBytes(n) {
  const v = Number(n || 0);
  if (v < 1024) return v + " B";
  if (v < 1024 * 1024) return (v / 1024).toFixed(1) + " KB";
  return (v / 1024 / 1024).toFixed(1) + " MB";
}

function isTextFile(name) {
  return /\.(md|txt|json|jsonl|ya?ml|toml|csv|log|go|m?js|ts|py|sh|html|css|xml|ini|conf)$/i.test(name);
}

async function openWorkspaceModal() {
  if (!state.workspaceId) {
    toast("请先选择工作区");
    return;
  }
  workspaceModal.hidden = false;
  const ws = state.workspaces.find((w) => w.workspace_id === state.workspaceId);
  $("ws-modal-title").textContent = "工作区文件";
  $("ws-modal-sub").textContent =
    (ws ? ws.name + " (" + ws.slug + ")" : "") +
    (ws ? " · v" + ws.current_version : "");
  $("ws-archive-link").href =
    "/api/v1/workspaces/" +
    encodeURIComponent(state.workspaceId) +
    "/archive" +
    (state.tenantId ? "?tenant_id=" + encodeURIComponent(state.tenantId) : "");
  $("ws-feishu-code").hidden = true;
  $("ws-preview").hidden = true;
  await loadWorkspaceFiles();
}

function closeWorkspaceModal() {
  workspaceModal.hidden = true;
  $("ws-preview").hidden = true;
}

async function loadWorkspaceFiles() {
  const listEl = $("ws-file-list");
  listEl.replaceChildren();
  try {
    const data = await api(
      "/api/v1/workspaces/" + encodeURIComponent(state.workspaceId) + "/files",
    );
    state.workspaceFiles = data.entries || [];
    if (state.workspaceFiles.length === 0) {
      const empty = document.createElement("div");
      empty.className = "session-empty";
      empty.textContent = "工作区还没有文件";
      listEl.appendChild(empty);
      return;
    }
    for (const e of state.workspaceFiles) {
      const row = document.createElement("div");
      row.className = "file-row";
      const name = document.createElement("span");
      name.className = "file-name";
      name.textContent = e.type === "dir" ? e.path + "/" : e.path;
      const meta = document.createElement("span");
      meta.className = "file-meta muted";
      meta.textContent = e.type === "file" ? formatBytes(e.size) : e.type;
      row.append(name, meta);
      if (e.type === "file") {
        const actions = document.createElement("span");
        actions.className = "file-actions";
        if (isTextFile(e.path)) {
          const view = document.createElement("button");
          view.type = "button";
          view.textContent = "查看";
          view.addEventListener("click", () => previewWorkspaceFile(e.path));
          actions.appendChild(view);
        }
        const dl = document.createElement("a");
        dl.href = fileURL(e.path);
        dl.textContent = "下载";
        dl.setAttribute("download", e.path.split("/").pop());
        actions.appendChild(dl);
        row.appendChild(actions);
      }
      listEl.appendChild(row);
    }
  } catch (err) {
    const errEl = document.createElement("div");
    errEl.className = "session-empty";
    errEl.textContent = "加载文件失败：" + err.message;
    listEl.appendChild(errEl);
  }
}

async function previewWorkspaceFile(rel) {
  const preview = $("ws-preview");
  preview.hidden = false;
  preview.textContent = "加载中…";
  try {
    const headers = {};
    if (state.tenantId) headers["X-Tenant-ID"] = state.tenantId;
    const res = await fetch(fileURL(rel), { headers });
    const text = await res.text();
    if (!res.ok) throw new Error(text || "HTTP " + res.status);
    preview.textContent = text.length > 200000 ? text.slice(0, 200000) + "\n…" : text;
  } catch (err) {
    preview.textContent = "预览失败：" + err.message;
  }
}

async function uploadWorkspaceFile(event) {
  const file = event.target.files && event.target.files[0];
  if (!file || !state.workspaceId) return;
  try {
    const headers = { "Content-Type": "application/octet-stream" };
    if (state.tenantId) headers["X-Tenant-ID"] = state.tenantId;
    const res = await fetch(fileURL(file.name), {
      method: "POST",
      headers,
      body: file,
    });
    const raw = await res.text();
    if (!res.ok) {
      let msg = raw || "HTTP " + res.status;
      try {
        msg = JSON.parse(raw).error || msg;
      } catch {}
      throw new Error(msg);
    }
    toast("已上传 " + file.name);
    await loadWorkspaces();
    await openWorkspaceModal();
  } catch (err) {
    toast("上传失败：" + err.message);
  } finally {
    event.target.value = "";
  }
}

async function forkWorkspace() {
  if (!state.workspaceId) return;
  const name = (prompt("复制工作区的新名称", workspaceName() + " copy") || "").trim();
  if (!name) return;
  try {
    const data = await api(
      "/api/v1/workspaces/" + encodeURIComponent(state.workspaceId) + "/fork",
      { method: "POST", body: JSON.stringify({ name }) },
    );
    const id = data.workspace?.workspace_id;
    toast("已复制工作区");
    await loadWorkspaces();
    if (id) {
      state.workspaceId = id;
      localStorage.setItem("ccs_workspace_id", id);
      renderWorkspaces();
      closeSource();
      state.sessionId = null;
      localStorage.removeItem("ccs_session_id");
      clearMessages();
      await loadSessions();
      newChat({ focus: false });
      await openWorkspaceModal();
    }
  } catch (err) {
    toast("复制工作区失败：" + err.message);
  }
}

async function bindWorkspaceFeishu() {
  if (!state.workspaceId) return;
  try {
    const data = await api(
      "/api/v1/workspaces/" + encodeURIComponent(state.workspaceId) + "/feishu/code",
      { method: "POST", body: "{}" },
    );
    const box = $("ws-feishu-code");
    box.hidden = false;
    box.innerHTML =
      "<span>发送给飞书 Bot：</span><code>" + escapeHTML(data.code) + "</code>";
    try {
      await navigator.clipboard.writeText(data.code);
      toast("工作区绑定码已复制");
    } catch {
      toast("工作区绑定码已生成");
    }
  } catch (err) {
    toast("生成失败：" + err.message);
  }
}

function openSessionShare() {
  if (!state.sessionId) {
    toast("请先选择或创建会话");
    return;
  }
  sessionMembersModal.hidden = false;
  $("session-members-sub").textContent =
    (state.sessionTitle || "未命名会话") + " · 我的角色：" + roleLabel(state.sessionRole);
  $("session-member-form").hidden = state.sessionRole !== "owner";
  loadSessionMembers().catch((err) => toast("加载成员失败：" + err.message));
}

function closeSessionShare() {
  sessionMembersModal.hidden = true;
}

async function loadSessionMembers() {
  const data = await api(
    "/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/members",
  );
  state.sessionMembers = data.members || [];
  renderSessionMembers();
}

function renderSessionMembers() {
  const list = $("session-members-list");
  list.replaceChildren();
  const meId = state.me?.user?.user_id;
  if (state.sessionMembers.length === 0) {
    const empty = document.createElement("div");
    empty.className = "session-empty";
    empty.textContent = "还没有共享成员";
    list.appendChild(empty);
    return;
  }
  for (const m of state.sessionMembers) {
    const row = document.createElement("div");
    row.className = "member-row";
    const avatar = document.createElement("div");
    avatar.className = "avatar";
    avatar.style.width = "30px";
    avatar.style.height = "30px";
    avatar.style.fontSize = "11px";
    avatar.textContent = initials(m.display_name, m.email);
    const meta = document.createElement("div");
    meta.className = "member-meta";
    const name = document.createElement("strong");
    name.textContent = m.display_name || m.email || m.user_id;
    const email = document.createElement("span");
    email.textContent = m.email || m.user_id;
    meta.append(name, email);
    row.append(avatar, meta);

    if (state.sessionRole === "owner") {
      const select = document.createElement("select");
      for (const role of ["owner", "editor", "viewer"]) {
        const opt = document.createElement("option");
        opt.value = role;
        opt.textContent = roleLabel(role);
        if (role === m.role) opt.selected = true;
        select.appendChild(opt);
      }
      select.addEventListener("change", () => updateSessionMemberRole(m, select.value));
      row.appendChild(select);
      if (m.user_id !== meId) {
        const remove = document.createElement("button");
        remove.type = "button";
        remove.className = "member-remove";
        remove.textContent = "移除";
        remove.addEventListener("click", () => removeSessionMember(m));
        row.appendChild(remove);
      }
    } else {
      const badge = document.createElement("span");
      badge.className = "role-badge role-" + m.role;
      badge.textContent = roleLabel(m.role);
      row.appendChild(badge);
    }
    list.appendChild(row);
  }
}

async function addSessionMember(event) {
  event.preventDefault();
  const email = $("session-member-email").value.trim();
  const role = $("session-member-role").value;
  if (!email) return;
  try {
    await api("/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/members", {
      method: "POST",
      body: JSON.stringify({ email, role }),
    });
    $("session-member-email").value = "";
    toast("已添加会话成员");
    await loadSessionMembers();
  } catch (err) {
    toast("添加失败：" + err.message);
  }
}

async function updateSessionMemberRole(member, role) {
  try {
    await api("/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/members", {
      method: "POST",
      body: JSON.stringify({ user_id: member.user_id, role }),
    });
    toast("会话角色已更新");
    await loadSessionMembers();
  } catch (err) {
    toast("更新失败：" + err.message);
    await loadSessionMembers().catch(() => {});
  }
}

async function removeSessionMember(member) {
  if (!confirm("确定移除 " + (member.display_name || member.email || member.user_id) + "？")) return;
  try {
    await api(
      "/api/v1/sessions/" + encodeURIComponent(state.sessionId) + "/members/" +
        encodeURIComponent(member.user_id),
      { method: "DELETE" },
    );
    toast("已移除会话成员");
    await loadSessionMembers();
  } catch (err) {
    toast("移除失败：" + err.message);
  }
}

function openMembers() {
  if (!state.tenantId) return;
  membersModal.hidden = false;
  state.membersOpen = true;
  membersSubEl.textContent = tenantName() || state.tenantId;
  memberForm.hidden = !canManage();
  loadMembers().catch((err) => toast("加载成员失败：" + err.message));
}

function closeMembers() {
  membersModal.hidden = true;
  state.membersOpen = false;
}

function renderMembers() {
  membersListEl.replaceChildren();
  const meId = state.me?.user?.user_id;
  if (state.members.length === 0) {
    const empty = document.createElement("div");
    empty.className = "session-empty";
    empty.textContent = "还没有成员";
    membersListEl.appendChild(empty);
    return;
  }
  for (const m of state.members) {
    const row = document.createElement("div");
    row.className = "member-row";
    const avatar = document.createElement("div");
    avatar.className = "avatar";
    avatar.style.width = "30px";
    avatar.style.height = "30px";
    avatar.style.fontSize = "11px";
    avatar.textContent = initials(m.display_name, m.email);
    const meta = document.createElement("div");
    meta.className = "member-meta";
    const name = document.createElement("strong");
    name.textContent = m.display_name || m.email || m.user_id;
    const email = document.createElement("span");
    email.textContent = m.email || "";
    meta.append(name, email);
    row.append(avatar, meta);

    if (canManage() && m.user_id !== meId) {
      const select = document.createElement("select");
      for (const role of ["owner", "admin", "member", "viewer"]) {
        const opt = document.createElement("option");
        opt.value = role;
        opt.textContent = roleLabel(role);
        if (role === m.role) opt.selected = true;
        select.appendChild(opt);
      }
      select.addEventListener("change", () => updateRole(m, select.value));
      const makeKey = document.createElement("button");
      makeKey.type = "button";
      makeKey.className = "member-key-btn";
      makeKey.textContent = "Key";
      makeKey.title = "为该成员生成个人 API Key";
      makeKey.addEventListener("click", () => createMemberKey(m));
      const remove = document.createElement("button");
      remove.type = "button";
      remove.className = "member-remove";
      remove.textContent = "移除";
      remove.addEventListener("click", () => removeMember(m));
      row.append(select, makeKey, remove);
    } else {
      const badge = document.createElement("span");
      badge.className = "role-badge role-" + m.role;
      badge.textContent = roleLabel(m.role);
      row.appendChild(badge);
    }
    membersListEl.appendChild(row);
  }
}

async function addMember(event) {
  event.preventDefault();
  const email = $("member-email").value.trim();
  const role = $("member-role").value;
  if (!email) return;
  try {
    await api("/api/v1/tenants/" + encodeURIComponent(state.tenantId) + "/members", {
      method: "POST",
      body: JSON.stringify({ email, role }),
    });
    $("member-email").value = "";
    toast("已添加成员");
    await loadMembers();
  } catch (err) {
    toast("添加失败：" + err.message);
  }
}

async function updateRole(member, role) {
  try {
    await api(
      "/api/v1/tenants/" + encodeURIComponent(state.tenantId) + "/members/" +
        encodeURIComponent(member.user_id),
      { method: "PATCH", body: JSON.stringify({ role }) },
    );
    toast("角色已更新");
    await loadMembers();
  } catch (err) {
    toast("更新失败：" + err.message);
    await loadMembers().catch(() => {});
  }
}

async function removeMember(member) {
  if (!confirm("确定移除 " + (member.display_name || member.email || member.user_id) + "？")) return;
  try {
    await api(
      "/api/v1/tenants/" + encodeURIComponent(state.tenantId) + "/members/" +
        encodeURIComponent(member.user_id),
      { method: "DELETE" },
    );
    toast("已移除成员");
    await loadMembers();
  } catch (err) {
    toast("移除失败：" + err.message);
  }
}

async function bindFeishu() {
  try {
    const data = await api("/api/v1/identity/feishu/code", {
      method: "POST",
      body: "{}",
    });
    const box = $("feishu-code");
    box.hidden = false;
    box.innerHTML =
      "<span>发送给飞书 Bot：</span><code>" + escapeHTML(data.code) + "</code>";
    try {
      await navigator.clipboard.writeText(data.code);
      toast("绑定码已复制");
    } catch {
      toast("绑定码已生成");
    }
  } catch (err) {
    toast("生成失败：" + err.message);
  }
}

async function createMemberKey(member) {
  try {
    const data = await api(
      "/api/v1/tenants/" + encodeURIComponent(state.tenantId) + "/members/" +
        encodeURIComponent(member.user_id) + "/keys",
      { method: "POST", body: JSON.stringify({ name: "web" }) },
    );
    const box = $("member-key");
    box.hidden = false;
    box.innerHTML =
      "<span>" + escapeHTML(member.display_name || member.email || member.user_id) +
      " 的 API Key：</span><code>" + escapeHTML(data.api_key) + "</code>";
    try {
      await navigator.clipboard.writeText(data.api_key);
      toast("成员 API Key 已复制");
    } catch {
      toast("成员 API Key 已生成");
    }
  } catch (err) {
    toast("生成失败：" + err.message);
  }
}

function openLoginModal() {
  loginModal.hidden = false;
  $("login-key").focus();
}

function closeLoginModal() {
  loginModal.hidden = true;
}

function submitLogin(event) {
  event.preventDefault();
  const key = $("login-key").value.trim();
  if (!key) return;
  document.cookie =
    "ccs_api_key=" + encodeURIComponent(key) + "; path=/; max-age=2592000; SameSite=Lax";
  location.reload();
}

function logoutKey() {
  document.cookie = "ccs_api_key=; path=/; max-age=0; SameSite=Lax";
  location.reload();
}

function openSkillsModal() {
  skillsModal.hidden = false;
  resetSkillForm();
  loadSkills().catch((err) => toast("加载 Skills 失败：" + err.message));
}

function closeSkillsModal() {
  skillsModal.hidden = true;
}

function resetSkillForm() {
  state.editingSkillId = null;
  $("skill-form").reset();
  $("skill-save-btn").textContent = "创建 Skill";
  $("skill-cancel-btn").hidden = true;
}

function renderSkills() {
  const list = $("skills-list");
  list.replaceChildren();
  if (state.skills.length === 0) {
    const empty = document.createElement("div");
    empty.className = "session-empty";
    empty.textContent = "还没有 Skill";
    list.appendChild(empty);
    return;
  }
  for (const sk of state.skills) {
    const row = document.createElement("div");
    row.className = "member-row skill-row";
    const meta = document.createElement("div");
    meta.className = "member-meta";
    const name = document.createElement("strong");
    name.textContent = sk.name + " · v" + sk.current_version;
    const desc = document.createElement("span");
    desc.textContent = sk.description || "（无简介）";
    meta.append(name, desc);
    row.appendChild(meta);

    const edit = document.createElement("button");
    edit.type = "button";
    edit.className = "member-key-btn";
    edit.textContent = "编辑";
    edit.addEventListener("click", async () => {
      try {
        const data = await api("/api/v1/skills/" + encodeURIComponent(sk.skill_id));
        state.editingSkillId = sk.skill_id;
        $("skill-name").value = sk.name;
        $("skill-name").disabled = true;
        $("skill-desc").value = sk.description || "";
        $("skill-instructions").value = data.version?.instructions_md || "";
        $("skill-save-btn").textContent = "保存新版本";
        $("skill-cancel-btn").hidden = false;
      } catch (err) {
        toast("加载失败：" + err.message);
      }
    });
    const del = document.createElement("button");
    del.type = "button";
    del.className = "member-remove";
    del.textContent = "删除";
    del.addEventListener("click", () => deleteSkill(sk));
    row.append(edit, del);
    list.appendChild(row);
  }
}

async function loadSkills() {
  const data = await api("/api/v1/skills");
  state.skills = data.skills || [];
  renderSkills();
}

async function submitSkill(event) {
  event.preventDefault();
  const name = $("skill-name").value.trim();
  const description = $("skill-desc").value.trim();
  const instructions_md = $("skill-instructions").value;
  if (!name) return;
  try {
    if (state.editingSkillId) {
      await api("/api/v1/skills/" + encodeURIComponent(state.editingSkillId), {
        method: "PUT",
        body: JSON.stringify({ description, instructions_md }),
      });
      toast("已保存新版本");
    } else {
      await api("/api/v1/skills", {
        method: "POST",
        body: JSON.stringify({ name, description, instructions_md }),
      });
      toast("Skill 已创建");
    }
    resetSkillForm();
    await loadSkills();
  } catch (err) {
    toast("保存失败：" + err.message);
  }
}

async function deleteSkill(skill) {
  if (!confirm("确定删除 Skill " + skill.name + "？")) return;
  try {
    await api("/api/v1/skills/" + encodeURIComponent(skill.skill_id), { method: "DELETE" });
    toast("已删除");
    await loadSkills();
  } catch (err) {
    toast("删除失败：" + err.message);
  }
}

function renderAgentsList() {
  const list = $("agents-list");
  list.replaceChildren();
  if (state.agents.length === 0) {
    const empty = document.createElement("div");
    empty.className = "session-empty";
    empty.textContent = "还没有 Agent";
    list.appendChild(empty);
    return;
  }
  for (const a of state.agents) {
    const row = document.createElement("div");
    row.className = "member-row";
    const meta = document.createElement("div");
    meta.className = "member-meta";
    const name = document.createElement("strong");
    name.textContent = a.name || a.agent_id;
    const detail = document.createElement("span");
    detail.textContent =
      (a.harness_type || "claude-agent-sdk") +
      (a.model ? " · " + a.model : "") +
      (a.policy?.allowed_tools?.length ? " · tools: " + a.policy.allowed_tools.join(",") : "");
    meta.append(name, detail);
    row.appendChild(meta);
    if (canManage()) {
      const edit = document.createElement("button");
      edit.type = "button";
      edit.className = "member-key-btn";
      edit.textContent = "编辑";
      edit.addEventListener("click", () => editAgent(a));
      const del = document.createElement("button");
      del.type = "button";
      del.className = "member-remove";
      del.textContent = "删除";
      del.addEventListener("click", () => removeAgent(a));
      row.append(edit, del);
    }
    list.appendChild(row);
  }
}

function openAgentsModal() {
  agentsModal.hidden = false;
  resetAgentForm();
  renderAgentsList();
}

function closeAgentsModal() {
  agentsModal.hidden = true;
}

function resetAgentForm() {
  state.editingAgentId = null;
  $("agent-form").reset();
  $("agent-save-btn").textContent = "创建 Agent";
  $("agent-cancel-btn").hidden = true;
}

function editAgent(agent) {
  state.editingAgentId = agent.agent_id;
  $("agent-name").value = agent.name || "";
  $("agent-harness").value = agent.harness_type || "";
  $("agent-model").value = agent.model || "";
  $("agent-prompt").value = agent.system_prompt || "";
  $("agent-tools").value = (agent.policy?.allowed_tools || []).join(", ");
  $("agent-save-btn").textContent = "保存修改";
  $("agent-cancel-btn").hidden = false;
}

async function submitAgent(event) {
  event.preventDefault();
  const name = $("agent-name").value.trim();
  if (!name) return;
  const harness_type = $("agent-harness").value.trim() || "claude-agent-sdk";
  const model = $("agent-model").value.trim();
  const system_prompt = $("agent-prompt").value;
  const tools = $("agent-tools").value
    .split(",")
    .map((x) => x.trim())
    .filter(Boolean);
  const payload = {
    name,
    harness_type,
    model,
    system_prompt,
    policy: { allowed_tools: tools },
  };
  try {
    if (state.editingAgentId) {
      await api("/api/v1/agents/" + encodeURIComponent(state.editingAgentId), {
        method: "PATCH",
        body: JSON.stringify(payload),
      });
      toast("Agent 已更新");
    } else {
      await api("/api/v1/agents", { method: "POST", body: JSON.stringify(payload) });
      toast("Agent 已创建");
    }
    resetAgentForm();
    await loadAgents();
    renderAgentsList();
  } catch (err) {
    toast("保存失败：" + err.message);
  }
}

async function removeAgent(agent) {
  if (!confirm("确定删除 Agent " + (agent.name || agent.agent_id) + "？")) return;
  try {
    await api("/api/v1/agents/" + encodeURIComponent(agent.agent_id), { method: "DELETE" });
    toast("已删除");
    await loadAgents();
    renderAgentsList();
  } catch (err) {
    toast("删除失败：" + err.message);
  }
}

function formatNumber(n) {
  return Number(n || 0).toLocaleString();
}

function openUsageModal() {
  usageModal.hidden = false;
  $("usage-totals").textContent = "加载中…";
  $("usage-list").replaceChildren();
  api("/api/v1/usage?limit=100")
    .then((data) => {
      state.usage = data;
      const t = data.totals || {};
      const totals = $("usage-totals");
      totals.replaceChildren();
      const cards = [
        ["请求数", formatNumber(t.records)],
        ["输入 Tokens", formatNumber(t.input_tokens)],
        ["输出 Tokens", formatNumber(t.output_tokens)],
        ["缓存读取", formatNumber(t.cache_read_tokens)],
      ];
      for (const [label, value] of cards) {
        const card = document.createElement("div");
        card.className = "usage-card";
        const strong = document.createElement("strong");
        strong.textContent = value;
        const span = document.createElement("span");
        span.textContent = label;
        card.append(strong, span);
        totals.appendChild(card);
      }
      const list = $("usage-list");
      for (const r of data.records || []) {
        const row = document.createElement("div");
        row.className = "member-row";
        const meta = document.createElement("div");
        meta.className = "member-meta";
        const title = document.createElement("strong");
        title.textContent =
          (r.model || "default") + " · in " + formatNumber(r.input_tokens) +
          " / out " + formatNumber(r.output_tokens);
        const sub = document.createElement("span");
        sub.textContent =
          (r.session_id || "") + (r.agent_id ? " · " + r.agent_id : "") +
          " · " + formatTime(r.created_at);
        meta.append(title, sub);
        row.appendChild(meta);
        list.appendChild(row);
      }
    })
    .catch((err) => {
      $("usage-totals").textContent = "加载失败：" + err.message;
    });
}

function closeUsageModal() {
  usageModal.hidden = true;
}

function openAuditModal() {
  auditModal.hidden = false;
  const list = $("audit-list");
  list.replaceChildren();
  api("/api/v1/audit?limit=100")
    .then((data) => {
      state.audit = data.entries || [];
      if (state.audit.length === 0) {
        const empty = document.createElement("div");
        empty.className = "session-empty";
        empty.textContent = "还没有审计记录";
        list.appendChild(empty);
        return;
      }
      for (const e of state.audit) {
        const row = document.createElement("div");
        row.className = "member-row";
        const meta = document.createElement("div");
        meta.className = "member-meta";
        const title = document.createElement("strong");
        title.textContent = e.action + (e.target ? " · " + e.target : "");
        const sub = document.createElement("span");
        sub.textContent =
          (e.actor_id || "-") + " · " + formatTime(e.created_at) +
          (e.detail ? " · " + e.detail.slice(0, 160) : "");
        meta.append(title, sub);
        row.appendChild(meta);
        list.appendChild(row);
      }
    })
    .catch((err) => {
      const empty = document.createElement("div");
      empty.className = "session-empty";
      empty.textContent = "加载失败：" + err.message;
      list.appendChild(empty);
    });
}

function closeAuditModal() {
  auditModal.hidden = true;
}

/* ---------------- theme / layout ---------------- */

function effectiveTheme() {
  return (
    document.documentElement.dataset.theme ||
    (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light")
  );
}

function applyTheme(theme) {
  if (theme === "light" || theme === "dark") {
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("ccs_theme", theme);
  } else {
    delete document.documentElement.dataset.theme;
    localStorage.removeItem("ccs_theme");
  }
}

function toggleTheme() {
  applyTheme(effectiveTheme() === "dark" ? "light" : "dark");
}

function openSidebar() {
  sidebarEl.classList.add("open");
  backdropEl.hidden = false;
}

function closeSidebar() {
  sidebarEl.classList.remove("open");
  backdropEl.hidden = true;
}

function autosize() {
  inputEl.style.height = "auto";
  inputEl.style.height = Math.min(inputEl.scrollHeight, 180) + "px";
}

/* ---------------- bind / init ---------------- */

function bind() {
  $("composer").addEventListener("submit", (e) => {
    e.preventDefault();
    if (state.busy) {
      interruptTurn();
    } else {
      send();
    }
  });
  inputEl.addEventListener("input", () => {
    autosize();
    updateSendButton();
  });
  // IME (Chinese/Japanese/Korean input methods) must be able to use Enter to
  // confirm candidate words without triggering send. Safari reports keyCode
  // 229 for the confirming keydown even after compositionend, so check both.
  inputEl.addEventListener("compositionstart", () => {
    state.composing = true;
  });
  inputEl.addEventListener("compositionend", () => {
    state.composing = false;
    autosize();
    updateSendButton();
  });
  inputEl.addEventListener("keydown", (e) => {
    if (e.key !== "Enter" || e.shiftKey) return;
    if (e.isComposing || e.keyCode === 229 || state.composing) return;
    // On touch keyboards Enter should insert a newline; users tap send.
    const coarse = globalThis.matchMedia && matchMedia("(pointer: coarse)").matches;
    if (coarse && !e.metaKey && !e.ctrlKey) return;
    e.preventDefault();
    if (e.repeat) return;
    if (state.busy) {
      toast("Agent 正在回复中，请稍候");
      return;
    }
    send();
  });
  $("new-chat").addEventListener("click", () => newChat());
  tenantSelect.addEventListener("change", () => switchTenant(tenantSelect.value));
  workspaceSelect.addEventListener("change", () => switchWorkspace(workspaceSelect.value));
  $("new-workspace-btn").addEventListener("click", createWorkspace);
  $("workspace-files-btn").addEventListener("click", openWorkspaceModal);
  $("session-fork-btn").addEventListener("click", forkSession);
  $("session-share-btn").addEventListener("click", openSessionShare);
  $("session-members-close").addEventListener("click", closeSessionShare);
  sessionMembersModal.addEventListener("click", (e) => {
    if (e.target === sessionMembersModal) closeSessionShare();
  });
  $("session-member-form").addEventListener("submit", addSessionMember);
  $("workspace-modal-close").addEventListener("click", closeWorkspaceModal);
  workspaceModal.addEventListener("click", (e) => {
    if (e.target === workspaceModal) closeWorkspaceModal();
  });
  $("ws-feishu-bind").addEventListener("click", bindWorkspaceFeishu);
  $("ws-fork-btn").addEventListener("click", forkWorkspace);
  $("agents-btn").addEventListener("click", openAgentsModal);
  $("agents-close").addEventListener("click", closeAgentsModal);
  agentsModal.addEventListener("click", (e) => {
    if (e.target === agentsModal) closeAgentsModal();
  });
  $("agent-form").addEventListener("submit", submitAgent);
  $("agent-cancel-btn").addEventListener("click", resetAgentForm);
  $("usage-btn").addEventListener("click", openUsageModal);
  $("usage-close").addEventListener("click", closeUsageModal);
  usageModal.addEventListener("click", (e) => {
    if (e.target === usageModal) closeUsageModal();
  });
  $("audit-btn").addEventListener("click", openAuditModal);
  $("audit-close").addEventListener("click", closeAuditModal);
  auditModal.addEventListener("click", (e) => {
    if (e.target === auditModal) closeAuditModal();
  });
  $("skills-btn").addEventListener("click", openSkillsModal);
  $("skills-close").addEventListener("click", closeSkillsModal);
  skillsModal.addEventListener("click", (e) => {
    if (e.target === skillsModal) closeSkillsModal();
  });
  $("skill-form").addEventListener("submit", submitSkill);
  $("skill-cancel-btn").addEventListener("click", () => {
    $("skill-name").disabled = false;
    resetSkillForm();
  });
  $("ws-upload").addEventListener("change", uploadWorkspaceFile);
  agentSelect.addEventListener("change", () => switchAgent(agentSelect.value));
  $("login-btn").addEventListener("click", openLoginModal);
  $("login-close").addEventListener("click", closeLoginModal);
  loginModal.addEventListener("click", (e) => {
    if (e.target === loginModal) closeLoginModal();
  });
  $("login-form").addEventListener("submit", submitLogin);
  $("logout-btn").addEventListener("click", logoutKey);
  $("members-btn").addEventListener("click", openMembers);
  $("members-close").addEventListener("click", closeMembers);
  membersModal.addEventListener("click", (e) => {
    if (e.target === membersModal) closeMembers();
  });
  memberForm.addEventListener("submit", addMember);
  $("feishu-bind").addEventListener("click", bindFeishu);
  $("theme-btn").addEventListener("click", toggleTheme);
  $("menu-btn").addEventListener("click", openSidebar);
  backdropEl.addEventListener("click", closeSidebar);
  for (const btn of document.querySelectorAll("#suggestions button")) {
    btn.addEventListener("click", () => {
      inputEl.value = btn.dataset.prompt || "";
      autosize();
      send();
    });
  }
}

async function init() {
  bind();
  if (globalThis.matchMedia && matchMedia("(pointer: coarse)").matches) {
    $("composer-hint").textContent = "Enter 换行 · 点击按钮发送";
  }
  updateSendButton();
  autosize();
  try {
    await loadTenants();
    await loadMe();
    await loadAgents();
    await loadWorkspaces();
    await loadSessions();
    const stored = localStorage.getItem("ccs_session_id");
    if (stored && state.sessions.some((s) => s.session_id === stored)) {
      await selectSession(stored, { silent: true });
    } else {
      newChat({ focus: false });
    }
    setStatus("就绪", "ok");
  } catch (err) {
    addSystem("初始化失败：" + err.message, "error");
    setStatus("错误", "error");
    if (/unauthorized|401/i.test(err.message)) {
      openLoginModal();
    }
  }
  inputEl.focus();
}

init();
