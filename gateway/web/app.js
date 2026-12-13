// Minimal chat client for the Session API.
//
// Two details make this work without exposing credentials:
//   - all requests go to /api/* on the same origin (the gateway proxies them
//     and injects the API key server-side);
//   - EventSource can stream SSE without custom headers, which is why the
//     same-origin proxy is used instead of calling the NodePort API directly.
const AGENT_ID = "agent_dev";
const SESSION_KEY = "ccs_session_id";

const messagesEl = document.getElementById("messages");
const inputEl = document.getElementById("input");
const sendEl = document.getElementById("send");
const statusEl = document.getElementById("status");
const newSessionEl = document.getElementById("new-session");

let sessionId = null;
let currentTurnId = null;
let source = null;
let busy = false;
let assistantBubble = null;
let reasoningEl = null;
let activityEl = null;
let sawText = false;
const toolNames = new Map();

const uuid = () =>
  globalThis.crypto && crypto.randomUUID
    ? crypto.randomUUID()
    : "cm_" + Date.now().toString(36) + Math.random().toString(36).slice(2);

function setStatus(text, kind = "") {
  statusEl.textContent = text;
  statusEl.className = "status" + (kind ? " " + kind : "");
}

function scrollToBottom() {
  messagesEl.scrollTop = messagesEl.scrollHeight;
}

function removeEmpty() {
  const empty = document.getElementById("empty");
  if (empty) empty.remove();
}

function addSystem(text, kind = "") {
  removeEmpty();
  const row = document.createElement("div");
  row.className = "system" + (kind ? " " + kind : "");
  row.textContent = text;
  messagesEl.appendChild(row);
  scrollToBottom();
}

function addMessage(role, text) {
  removeEmpty();
  const row = document.createElement("div");
  row.className = "row " + role;
  const bubble = document.createElement("div");
  bubble.className = "bubble " + role;
  const content = document.createElement("div");
  content.className = "text";
  content.textContent = text;
  bubble.appendChild(content);
  row.appendChild(bubble);
  messagesEl.appendChild(row);
  scrollToBottom();
  return bubble;
}

function ensureAssistant() {
  if (assistantBubble) return assistantBubble;
  removeEmpty();
  const row = document.createElement("div");
  row.className = "row assistant";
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
  row.appendChild(bubble);
  messagesEl.appendChild(row);

  assistantBubble = bubble;
  reasoningEl = reasoning;
  activityEl = activity;
  scrollToBottom();
  return bubble;
}

function appendText(text) {
  if (!text) return;
  sawText = true;
  const bubble = ensureAssistant();
  bubble.querySelector(".text").textContent += text;
  scrollToBottom();
}

function appendReasoning(text) {
  if (!text) return;
  ensureAssistant();
  reasoningEl.hidden = false;
  reasoningEl.querySelector("pre").textContent += text;
}

function addActivity(text) {
  ensureAssistant();
  activityEl.hidden = false;
  const line = document.createElement("div");
  line.className = "activity-line";
  line.textContent = text;
  activityEl.appendChild(line);
  scrollToBottom();
}

async function api(path, options = {}) {
  const res = await fetch(path, {
    ...options,
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
  });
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

async function createSession() {
  const data = await api("/api/v1/sessions", {
    method: "POST",
    body: JSON.stringify({ agent_id: AGENT_ID, title: "Web chat" }),
  });
  sessionId = data.session_id;
  localStorage.setItem(SESSION_KEY, sessionId);
  return sessionId;
}

async function loadHistory() {
  const stored = localStorage.getItem(SESSION_KEY);
  if (!stored) return false;
  try {
    const data = await api("/api/v1/sessions/" + encodeURIComponent(stored));
    sessionId = stored;
    for (const m of data.messages || []) {
      const text = (m.parts || [])
        .filter((p) => p.type === "text")
        .map((p) => p.text || "")
        .join("");
      if (text) addMessage(m.role === "assistant" ? "assistant" : "user", text);
    }
    return true;
  } catch (err) {
    if (err.status === 404) {
      localStorage.removeItem(SESSION_KEY);
      return false;
    }
    throw err;
  }
}

function closeSource() {
  if (source) {
    source.close();
    source = null;
  }
}

function resetTurn() {
  assistantBubble = null;
  reasoningEl = null;
  activityEl = null;
  sawText = false;
  toolNames.clear();
}

function finishTurn(errorText) {
  if (errorText) {
    addSystem(errorText, "error");
    setStatus("出错", "error");
  } else {
    setStatus("就绪", "ok");
  }
  closeSource();
  busy = false;
  sendEl.disabled = false;
  inputEl.focus();
}

function handleEvent(kind, ev) {
  if (!ev || ev.turn_id !== currentTurnId) return;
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
      if (data.call_id && data.name) toolNames.set(data.call_id, data.name);
      addActivity("🔧 " + (data.name || "tool") + " 开始");
      break;
    case "tool.completed": {
      const name = toolNames.get(data.call_id) || "tool";
      addActivity((data.status === "error" ? "❌ " : "✅ ") + name + " 完成");
      break;
    }
    case "turn.completed":
      if (!sawText && data.result) appendText(data.result);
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

function subscribe(turnId) {
  closeSource();
  const es = new EventSource(
    "/api/v1/sessions/" + encodeURIComponent(sessionId) + "/events?last_event_id=0",
  );
  source = es;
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
    if (busy) setStatus("思考中…", "busy");
  };
  es.onerror = () => {
    if (busy) setStatus("连接中断，重连中…", "error");
  };
}

function autosize() {
  inputEl.style.height = "auto";
  inputEl.style.height = Math.min(inputEl.scrollHeight, 160) + "px";
}

async function send() {
  const text = inputEl.value.trim();
  if (!text || busy) return;

  busy = true;
  sendEl.disabled = true;
  inputEl.value = "";
  autosize();
  resetTurn();
  addMessage("user", text);
  setStatus("提交中…", "busy");

  try {
    if (!sessionId) await createSession();
    const data = await api(
      "/api/v1/sessions/" + encodeURIComponent(sessionId) + "/turns",
      {
        method: "POST",
        body: JSON.stringify({
          client_msg_id: uuid(),
          message: { parts: [{ type: "text", text }] },
        }),
      },
    );
    currentTurnId = data.turn_id;
    subscribe(currentTurnId);
  } catch (err) {
    finishTurn("发送失败：" + err.message);
  }
}

async function startNewSession() {
  closeSource();
  busy = false;
  sendEl.disabled = false;
  resetTurn();
  sessionId = null;
  currentTurnId = null;
  localStorage.removeItem(SESSION_KEY);
  messagesEl.replaceChildren();
  addSystem("正在创建新会话…");
  setStatus("连接中…");
  try {
    await createSession();
    messagesEl.replaceChildren();
    addSystem("新会话已就绪，输入消息开始对话。");
    setStatus("就绪", "ok");
  } catch (err) {
    addSystem("创建会话失败：" + err.message, "error");
    setStatus("错误", "error");
  }
  inputEl.focus();
}

document.getElementById("composer").addEventListener("submit", (e) => {
  e.preventDefault();
  send();
});

inputEl.addEventListener("input", autosize);
inputEl.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) {
    e.preventDefault();
    send();
  }
});

newSessionEl.addEventListener("click", startNewSession);

(async function init() {
  inputEl.focus();
  try {
    const hasHistory = await loadHistory();
    if (!hasHistory) {
      await createSession();
      addSystem("已连接。输入消息开始对话。");
    }
    setStatus("就绪", "ok");
  } catch (err) {
    addSystem("初始化失败：" + err.message, "error");
    setStatus("错误", "error");
  }
})();
