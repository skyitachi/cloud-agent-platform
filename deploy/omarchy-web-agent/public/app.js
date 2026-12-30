(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const el = {
    app: $("app"),
    sidebar: $("sidebar"),
    backdrop: $("backdrop"),
    menuBtn: $("menu-btn"),
    newChat: $("new-chat"),
    sessionList: $("session-list"),
    sessionCount: $("session-count"),
    sessionTitle: $("session-title"),
    sessionSub: $("session-sub"),
    messages: $("messages"),
    input: $("input"),
    sendBtn: $("send-btn"),
    composerHint: $("composer-hint"),
    status: $("status"),
    statusText: $("status-text"),
    themeBtn: $("theme-btn"),
    modelSelect: $("model-select"),
    modelOption: $("model-option"),
    actorName: $("actor-name"),
    actorRole: $("actor-role"),
    actorAvatar: $("actor-avatar"),
  };

  let state = {
    sessions: [],
    currentId: null,
    current: null,
    sending: false,
    meta: null,
  };

  // ---------- API ----------
  async function api(path, opts = {}) {
    const res = await fetch(path, {
      headers: { "Content-Type": "application/json", ...(opts.headers || {}) },
      ...opts,
    });
    let data = null;
    try { data = await res.json(); } catch {}
    if (!res.ok) {
      const err = new Error((data && data.error) || `HTTP ${res.status}`);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  // ---------- Rendering helpers ----------
  function escapeHtml(s) {
    return s.replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  function inlineMd(s) {
    return s
      .replace(/`([^`\n]+)`/g, "<code>$1</code>")
      .replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>")
      .replace(/\*([^*\n]+)\*/g, "<em>$1</em>");
  }

  function renderMarkdown(src) {
    const text = String(src ?? "");
    const blocks = [];
    const withPlaceholders = text.replace(/```[^\n]*\n([\s\S]*?)```/g, (_m, code) => {
      blocks.push(code.replace(/\n$/, ""));
      return `\u0000BLOCK${blocks.length - 1}\u0000`;
    });
    const parts = withPlaceholders.split(/\n{2,}/);
    let html = "";
    for (const part of parts) {
      const p = part.trim();
      if (!p) continue;
      const blockMatch = p.match(/^\u0000BLOCK(\d+)\u0000$/);
      if (blockMatch) {
        html += `<pre><code>${escapeHtml(blocks[Number(blockMatch[1])])}</code></pre>`;
        continue;
      }
      const lines = p.split("\n");
      if (lines.every((l) => /^\s*[-*]\s+/.test(l))) {
        html += "<ul>" + lines.map((l) => `<li>${inlineMd(escapeHtml(l.replace(/^\s*[-*]\s+/, "")))}</li>`).join("") + "</ul>";
        continue;
      }
      if (lines.every((l) => /^\s*\d+[.)]\s+/.test(l))) {
        html += "<ol>" + lines.map((l) => `<li>${inlineMd(escapeHtml(l.replace(/^\s*\d+[.)]\s+/, "")))}</li>`).join("") + "</ol>";
        continue;
      }
      html += `<p>${inlineMd(escapeHtml(p)).replace(/\n/g, "<br>")}</p>`;
    }
    return html || "<p></p>";
  }

  function relTime(ts) {
    const diff = Date.now() - ts;
    if (diff < 60_000) return "刚刚";
    if (diff < 3_600_000) return `${Math.floor(diff / 60_000)} 分钟前`;
    if (diff < 86_400_000) return `${Math.floor(diff / 3_600_000)} 小时前`;
    const d = new Date(ts);
    return `${d.getMonth() + 1}/${d.getDate()}`;
  }

  function setStatus(kind, text) {
    el.status.classList.toggle("busy", kind === "busy");
    el.status.classList.toggle("error", kind === "error");
    el.statusText.textContent = text;
  }

  function closeSidebar() {
    el.app.classList.remove("sidebar-open");
    el.backdrop.hidden = true;
  }

  // ---------- Sessions ----------
  async function refreshSessions() {
    try {
      const data = await api("/api/sessions");
      state.sessions = data.sessions || [];
      renderSessionList();
    } catch (err) {
      setStatus("error", "连接失败");
      console.error(err);
    }
  }

  function renderSessionList() {
    el.sessionCount.textContent = state.sessions.length ? String(state.sessions.length) : "";
    if (!state.sessions.length) {
      el.sessionList.innerHTML = `<div class="session-empty">还没有会话</div>`;
      return;
    }
    el.sessionList.innerHTML = "";
    for (const s of state.sessions) {
      const item = document.createElement("div");
      item.className = "session-item" + (s.id === state.currentId ? " active" : "");
      item.innerHTML = `
        <span class="s-title"></span>
        <span class="s-time"></span>
        <button class="s-del" type="button" title="删除会话" aria-label="删除会话">✕</button>`;
      item.querySelector(".s-title").textContent = s.title || "新对话";
      item.querySelector(".s-time").textContent = relTime(s.updated_at);
      item.addEventListener("click", (e) => {
        if (e.target.closest(".s-del")) return;
        openSession(s.id);
        closeSidebar();
      });
      item.querySelector(".s-del").addEventListener("click", async (e) => {
        e.stopPropagation();
        await deleteSession(s.id);
      });
      el.sessionList.appendChild(item);
    }
  }

  async function createSession() {
    const data = await api("/api/sessions", { method: "POST", body: "{}" });
    state.currentId = data.session.id;
    state.current = data.session;
    localStorage.setItem("webagent_session", state.currentId);
    await refreshSessions();
    renderSession();
    el.input.focus();
  }

  async function openSession(id) {
    try {
      const data = await api(`/api/sessions/${encodeURIComponent(id)}`);
      state.currentId = id;
      state.current = data.session;
      localStorage.setItem("webagent_session", id);
      renderSessionList();
      renderSession();
    } catch (err) {
      if (err.status === 404) {
        localStorage.removeItem("webagent_session");
        state.currentId = null;
        state.current = null;
        renderSession();
      }
    }
  }

  async function deleteSession(id) {
    try {
      await api(`/api/sessions/${encodeURIComponent(id)}`, { method: "DELETE" });
    } catch {}
    if (state.currentId === id) {
      state.currentId = null;
      state.current = null;
      localStorage.removeItem("webagent_session");
      renderSession();
    }
    await refreshSessions();
  }

  // ---------- Messages ----------
  function renderSession() {
    const s = state.current;
    el.sessionTitle.textContent = (s && s.title) || "新对话";
    el.sessionSub.textContent = s && s.messages.length
      ? `${s.messages.length} 条消息 · 运行在 Agent Substrate 上`
      : "与运行在 Agent Substrate 上的 Agent 协作";
    el.messages.innerHTML = "";
    if (!s || !s.messages.length) {
      const empty = document.createElement("div");
      empty.className = "empty";
      empty.innerHTML = `
        <div class="empty-mark">✦</div>
        <h2>有什么可以帮你？</h2>
        <p>这是一个运行在 Agent Substrate gVisor 沙箱中的 Web Agent。Actor 挂起时会保存内存快照，再次访问自动恢复，会话不会丢失。</p>
        <div class="chips">
          <button class="chip" type="button">用三句话解释 Agent Substrate 是什么</button>
          <button class="chip" type="button">写一个 Python 快速排序并加注释</button>
          <button class="chip" type="button">帮我列一个本周的工作计划</button>
        </div>`;
      empty.querySelectorAll(".chip").forEach((chip) => {
        chip.addEventListener("click", () => {
          el.input.value = chip.textContent;
          autoResize();
          sendMessage();
        });
      });
      el.messages.appendChild(empty);
      return;
    }
    for (const m of s.messages) appendMessageEl(m);
    scrollToBottom();
  }

  function appendMessageEl(m, { thinking = false } = {}) {
    const wrap = document.createElement("div");
    wrap.className = `msg ${m.role}`;
    wrap.dataset.id = m.id || "";
    const avatar = document.createElement("div");
    avatar.className = "avatar";
    avatar.textContent = m.role === "user" ? "我" : "✦";
    const bubble = document.createElement("div");
    bubble.className = "bubble" + (m.error ? " error" : "");
    const text = document.createElement("div");
    text.className = "text";
    if (thinking) {
      text.innerHTML = `<span class="typing"><i></i><i></i><i></i></span>`;
    } else if (m.role === "user") {
      text.textContent = m.content;
      text.style.whiteSpace = "pre-wrap";
    } else {
      text.innerHTML = renderMarkdown(m.content);
    }
    bubble.appendChild(text);
    if (!thinking && m.role === "assistant" && typeof m.duration_ms === "number") {
      const meta = document.createElement("div");
      meta.className = "meta";
      meta.textContent = `${(m.duration_ms / 1000).toFixed(1)}s`;
      bubble.appendChild(meta);
    }
    wrap.appendChild(avatar);
    wrap.appendChild(bubble);
    el.messages.appendChild(wrap);
    return wrap;
  }

  function scrollToBottom() {
    el.messages.scrollTop = el.messages.scrollHeight;
  }

  async function sendMessage() {
    const content = el.input.value.trim();
    if (!content || state.sending) return;
    if (!state.currentId) {
      try { await createSession(); } catch (err) { setStatus("error", "创建会话失败"); return; }
    }
    state.sending = true;
    el.sendBtn.disabled = true;
    setStatus("busy", "思考中…");

    const emptyEl = el.messages.querySelector(".empty");
    if (emptyEl) emptyEl.remove();

    const userMsg = { id: "tmp-" + Date.now(), role: "user", content };
    appendMessageEl(userMsg);
    const thinkingEl = appendMessageEl({ id: "thinking", role: "assistant", content: "" }, { thinking: true });
    el.input.value = "";
    autoResize();
    scrollToBottom();

    try {
      const data = await api(`/api/sessions/${encodeURIComponent(state.currentId)}/messages`, {
        method: "POST",
        body: JSON.stringify({ content }),
      });
      state.current = data.session;
      thinkingEl.remove();
      const last = state.current.messages[state.current.messages.length - 1];
      appendMessageEl(last);
      el.sessionTitle.textContent = state.current.title;
      el.sessionSub.textContent = `${state.current.messages.length} 条消息 · 运行在 Agent Substrate 上`;
      setStatus("ok", "就绪");
      refreshSessions();
    } catch (err) {
      thinkingEl.remove();
      const fallback = err.data && err.data.assistant_message;
      if (fallback) {
        appendMessageEl(fallback);
        if (err.data.session) state.current = err.data.session;
      } else {
        appendMessageEl({ id: "err-" + Date.now(), role: "assistant", content: "请求失败：" + err.message, error: true });
      }
      setStatus("error", "请求失败");
      refreshSessions();
    } finally {
      state.sending = false;
      el.sendBtn.disabled = false;
      scrollToBottom();
      el.input.focus();
    }
  }

  function autoResize() {
    el.input.style.height = "auto";
    el.input.style.height = Math.min(el.input.scrollHeight, 180) + "px";
  }

  // ---------- Theme ----------
  function currentTheme() {
    const attr = document.documentElement.dataset.theme;
    if (attr === "light" || attr === "dark") return attr;
    return window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
  }
  function applyTheme(t) {
    document.documentElement.dataset.theme = t;
    try { localStorage.setItem("ccs_theme", t); } catch {}
  }

  // ---------- Events ----------
  el.newChat.addEventListener("click", async () => {
    try { await createSession(); closeSidebar(); } catch { setStatus("error", "创建会话失败"); }
  });
  el.sendBtn.addEventListener("click", sendMessage);
  el.input.addEventListener("input", autoResize);
  el.input.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey && !e.isComposing) {
      e.preventDefault();
      sendMessage();
    }
  });
  el.themeBtn.addEventListener("click", () => applyTheme(currentTheme() === "dark" ? "light" : "dark"));
  el.menuBtn.addEventListener("click", () => {
    const open = el.app.classList.toggle("sidebar-open");
    el.backdrop.hidden = !open;
  });
  el.backdrop.addEventListener("click", closeSidebar);

  // ---------- Boot ----------
  async function boot() {
    try {
      const meta = await api("/api/meta");
      state.meta = meta;
      if (meta.model) {
        el.modelOption.textContent = meta.model;
        el.modelOption.value = meta.model;
      }
      el.actorName.textContent = meta.actor || "actor";
      el.actorRole.textContent = "substrate actor";
      el.actorAvatar.textContent = (meta.actor || "A").slice(0, 1).toUpperCase();
      el.composerHint.textContent = `运行在 gVisor 沙箱中的 Actor · 模型 ${meta.model} · 挂起后自动恢复`;
    } catch {
      el.composerHint.textContent = "无法连接 Agent";
    }
    await refreshSessions();
    const saved = localStorage.getItem("webagent_session");
    if (saved && state.sessions.some((s) => s.id === saved)) {
      await openSession(saved);
    } else if (state.sessions.length) {
      await openSession(state.sessions[0].id);
    } else {
      renderSession();
    }
    setStatus("ok", "就绪");
    el.input.focus();
  }

  boot();
})();
