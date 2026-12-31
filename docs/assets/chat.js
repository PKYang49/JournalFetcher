// Article discussion panel. Mounts on <div id="jf-discuss">, whose data-*
// attributes (or, on read.html, the page's query string) name the article.
// When the article's context is cached in private R2, the Cloudflare Worker
// streams Gemini answers directly over SSE (even while the Mac is asleep);
// otherwise questions queue in D1 for weekly.chat_worker on the Mac.
(() => {
  "use strict";
  const host = document.getElementById("jf-discuss");
  if (!host) return;

  const source = host.dataset.week
    ? host.dataset
    : Object.fromEntries(new URLSearchParams(window.location.search));
  const article = Object.fromEntries(
    ["week", "pmid", "doi", "journal", "title"].map((key) => [key, source[key] || ""]),
  );
  const OPEN = new Set(["pending", "processing", "deferred"]);
  const POLL_MS = 2000;
  const WIDTH_KEY = "jf_chat_width";
  const ERRORS = {
    "previous question still open": "上一個問題還在處理，請等它回答完。",
    "daily write limit exceeded": "今天的送出次數已達上限，明天再試。",
    "question cannot be retried": "這一題已經在處理了。",
  };

  function translateError(code, status) {
    return ERRORS[code] || `伺服器錯誤（${code || status}）`;
  }

  async function call(query, init = {}) {
    let response;
    try {
      response = await fetch(`/api${query}`, {
        credentials: "same-origin", cache: "no-store", redirect: "manual", ...init,
      });
    } catch {
      throw new Error("連不上伺服器，請稍後再試。");
    }
    // An expired Cloudflare Access session answers with a login redirect.
    if (response.type === "opaqueredirect") {
      throw new Error("登入已過期，請重新整理頁面。");
    }
    const payload = await response.json().catch(() => null);
    if (!response.ok || !payload?.ok) {
      throw new Error(translateError(payload?.error, response.status));
    }
    return payload;
  }
  const view = (name) => call(`?${new URLSearchParams({ view: name, pmid: article.pmid, doi: article.doi })}`);
  const post = (payload) => call("", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  window.jfDiscuss = { article, view, post };

  // ── Safe streaming Markdown renderer ───────────────────────────────────
  // Used only while tokens are streaming; replaced by the Worker's markdown-it
  // HTML as soon as the stream finishes. Escapes all raw HTML first.
  const escapeHtml = (value) => String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");

  function renderInline(raw) {
    const tokens = [];
    const stash = (html) => {
      const idx = tokens.push(html) - 1;
      return `\u0000${idx}\u0000`;
    };
    let text = escapeHtml(raw);
    text = text.replace(/`([^`\n]+)`/g, (_m, code) => stash(`<code>${code}</code>`));
    text = text.replace(/&lt;br\s*\/?&gt;/gi, () => stash("<br>"));
    text = text.replace(/\[([^\]\n]+)\]\((https?:\/\/[^\s)]+)\)/g, (_m, label, href) => (
      stash(`<a href="${href}" target="_blank" rel="noopener noreferrer">${label}</a>`)
    ));
    text = text.replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>");
    text = text.replace(/__([^_\n]+)__/g, "<strong>$1</strong>");
    text = text.replace(/(^|[^*])\*([^*\n]+)\*(?!\*)/g, "$1<em>$2</em>");
    return text.replace(/\u0000(\d+)\u0000/g, (_m, idx) => tokens[Number(idx)] || "");
  }

  function splitTableRow(line) {
    return line.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map((cell) => cell.trim());
  }

  function renderStreamMarkdown(markdown) {
    const lines = String(markdown || "").replace(/\r\n?/g, "\n").split("\n");
    const out = [];
    let i = 0;

    while (i < lines.length) {
      const line = lines[i];
      if (!line.trim()) {
        i += 1;
        continue;
      }
      if (/^```/.test(line.trim())) {
        const codeLines = [];
        i += 1;
        while (i < lines.length && !/^```/.test(lines[i].trim())) {
          codeLines.push(lines[i]);
          i += 1;
        }
        if (i < lines.length) i += 1;
        out.push(`<pre><code>${escapeHtml(codeLines.join("\n"))}</code></pre>`);
        continue;
      }
      const heading = /^(#{1,4})\s+(.+)$/.exec(line.trim());
      if (heading) {
        const level = heading[1].length;
        out.push(`<h${level}>${renderInline(heading[2])}</h${level}>`);
        i += 1;
        continue;
      }
      if (/^(?:[-*_]\s*){3,}$/.test(line.trim())) {
        out.push("<hr>");
        i += 1;
        continue;
      }
      if (/^>\s?/.test(line.trim())) {
        const quoteLines = [];
        while (i < lines.length && /^>\s?/.test(lines[i].trim())) {
          quoteLines.push(lines[i].trim().replace(/^>\s?/, ""));
          i += 1;
        }
        out.push(`<blockquote><p>${quoteLines.map(renderInline).join("<br>")}</p></blockquote>`);
        continue;
      }
      if (
        line.includes("|")
        && i + 1 < lines.length
        && /^\s*\|?\s*:?-{2,}:?\s*(?:\|\s*:?-{2,}:?\s*)+\|?\s*$/.test(lines[i + 1])
      ) {
        const header = splitTableRow(line);
        i += 2;
        const bodyRows = [];
        while (i < lines.length && lines[i].includes("|") && lines[i].trim()) {
          bodyRows.push(splitTableRow(lines[i]));
          i += 1;
        }
        const thead = `<thead><tr>${header.map((c) => `<th>${renderInline(c)}</th>`).join("")}</tr></thead>`;
        const tbody = bodyRows.length
          ? `<tbody>${bodyRows.map((r) => `<tr>${r.map((c) => `<td>${renderInline(c)}</td>`).join("")}</tr>`).join("")}</tbody>`
          : "";
        out.push(`<table>${thead}${tbody}</table>`);
        continue;
      }
      if (/^\s*[-*+]\s+/.test(line)) {
        const items = [];
        while (i < lines.length && /^\s*[-*+]\s+/.test(lines[i])) {
          items.push(`<li>${renderInline(lines[i].replace(/^\s*[-*+]\s+/, ""))}</li>`);
          i += 1;
        }
        out.push(`<ul>${items.join("")}</ul>`);
        continue;
      }
      if (/^\s*\d+\.\s+/.test(line)) {
        const items = [];
        while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
          items.push(`<li>${renderInline(lines[i].replace(/^\s*\d+\.\s+/, ""))}</li>`);
          i += 1;
        }
        out.push(`<ol>${items.join("")}</ol>`);
        continue;
      }
      const para = [];
      while (
        i < lines.length
        && lines[i].trim()
        && !/^(?:```|#{1,4}\s+|>\s?|\s*[-*+]\s+|\s*\d+\.\s+|(?:[-*_]\s*){3,}$)/.test(lines[i].trim())
      ) {
        if (
          lines[i].includes("|")
          && i + 1 < lines.length
          && /^\s*\|?\s*:?-{2,}:?\s*(?:\|\s*:?-{2,}:?\s*)+\|?\s*$/.test(lines[i + 1])
        ) {
          break;
        }
        para.push(renderInline(lines[i]));
        i += 1;
      }
      if (para.length) out.push(`<p>${para.join("<br>")}</p>`);
    }
    return out.join("\n");
  }

  const element = (tag, className, text) => {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text) node.textContent = text;
    return node;
  };
  const button = (className, label, onClick) => {
    const node = element("button", className, label);
    node.type = "button";
    node.addEventListener("click", onClick);
    return node;
  };

  // ── Layout ─────────────────────────────────────────────────────────────
  const panel = element("aside", "jf-chat");
  panel.setAttribute("aria-label", "文章討論");
  const head = element("div", "jf-chat-head");
  const clearButton = button("jf-chat-quiet", "清除對話", clearThread);
  const closeButton = button("jf-chat-quiet jf-chat-close", "返回文章", () => setOpen(false));
  head.append(element("h2", "", "討論這篇文章"), clearButton, closeButton);
  const log = element("div", "jf-chat-log");
  log.setAttribute("aria-live", "polite");
  const form = element("form", "jf-chat-form");
  const input = element("textarea");
  input.maxLength = 4000;
  input.rows = 1;
  input.placeholder = "問這篇文章的問題…";
  input.setAttribute("aria-label", "問題");
  const sendButton = element("button", "", "送出");
  form.append(input, sendButton);
  const resizer = element("div", "jf-chat-resize");
  resizer.tabIndex = 0;
  resizer.setAttribute("role", "separator");
  resizer.setAttribute("aria-orientation", "vertical");
  resizer.setAttribute("aria-label", "調整討論欄寬度");
  panel.append(resizer, head, log, form);
  const openButton = button("jf-chat-fab", "討論", () => setOpen(true));
  host.append(panel, openButton);
  document.body.classList.add("jf-split");

  function setOpen(open) {
    document.body.classList.toggle("jf-chat-open", open);
    (open ? input : openButton).focus();
  }

  function setWidth(pixels) {
    const width = Math.round(Math.min(Math.max(pixels, 320), window.innerWidth - 360));
    document.documentElement.style.setProperty("--jf-chat-w", `${width}px`);
    localStorage.setItem(WIDTH_KEY, String(width));
  }
  const savedWidth = Number(localStorage.getItem(WIDTH_KEY));
  if (savedWidth && window.innerWidth >= 900) setWidth(savedWidth);
  resizer.addEventListener("pointerdown", (event) => {
    event.preventDefault();
    resizer.setPointerCapture(event.pointerId);
    // An embedded PDF would swallow the pointer once it crosses the iframe.
    document.body.classList.add("jf-resizing");
    const move = (moved) => setWidth(window.innerWidth - moved.clientX);
    resizer.addEventListener("pointermove", move);
    resizer.addEventListener("lostpointercapture", () => {
      resizer.removeEventListener("pointermove", move);
      document.body.classList.remove("jf-resizing");
    }, { once: true });
  });
  resizer.addEventListener("keydown", (event) => {
    const step = { ArrowLeft: 24, ArrowRight: -24 }[event.key];
    if (step) setWidth(panel.offsetWidth + step);
  });

  // ── Conversation ───────────────────────────────────────────────────────
  let rows = null;
  let workerOnline = false;
  let directActive = false;  // Gemini is answering, e.g. since before a reload.
  let stalled = false;       // Waiting for a Mac that is away; Gemini could answer.
  let handoff = "";          // Why the open question went from Gemini to claude.
  let error = "";
  let sending = false;
  let waitingSince = 0;
  let painted = "";
  let timer = 0;

  // Active SSE stream state (null when idle or polling queued worker).
  let stream = null;
  let streamFrame = 0;
  let streamNodes = null;

  const openQuestion = () => (rows || []).find((row) => row.role === "user" && OPEN.has(row.status));
  const isNearBottom = () => log.scrollHeight - log.scrollTop - log.clientHeight < 96;

  function waitText(question) {
    const seconds = Math.floor((Date.now() - waitingSince) / 1000);
    if (directActive) return `Gemini 正在回答…（${seconds} 秒）`;
    if (question.status === "deferred") return question.note || "稍後自動重試。";
    if (!workerOnline) {
      // Until the Mac takes it, the note is the reason Gemini did not answer.
      const reason = question.status === "pending" ? question.note : "";
      return `${reason}Mac 目前離線，問題已排隊，上線後會自動回答。`;
    }
    const note = question.note || "已送出，等待處理…";
    return `${note.startsWith(handoff) ? "" : handoff}${note}（${seconds} 秒）`;
  }

  function answerNode(row) {
    const node = element("div", "jf-chat-answer");
    // Rendered by Worker markdown-it or weekly.article_chat.render_answer:
    // raw HTML escaped, no images.
    node.innerHTML = row.html;
    node.querySelectorAll("a[href]").forEach((link) => {
      link.target = "_blank";
      link.rel = "noopener noreferrer";
    });
    if (row.note) node.append(element("p", "jf-chat-note", row.note));
    return node;
  }

  function updateLiveStreamDom() {
    streamFrame = 0;
    if (!stream || !streamNodes) return;
    const stick = isNearBottom();
    if (stream.text) {
      streamNodes.wait.hidden = true;
      streamNodes.answer.hidden = false;
      streamNodes.answer.innerHTML = renderStreamMarkdown(stream.text);
    } else {
      streamNodes.wait.hidden = false;
      streamNodes.answer.hidden = true;
      const seconds = Math.floor((Date.now() - stream.startedAt) / 1000);
      streamNodes.wait.textContent = seconds > 0
        ? `${stream.status}（${seconds} 秒）`
        : stream.status;
    }
    if (stick) log.scrollTop = log.scrollHeight;
  }

  function scheduleStreamRender() {
    if (!streamFrame) {
      streamFrame = window.requestAnimationFrame(updateLiveStreamDom);
    }
  }

  function paint() {
    const question = openQuestion();
    if (!question) {
      waitingSince = 0;
      handoff = "";
    } else if (!waitingSince) {
      waitingSince = Date.now();
    }
    sendButton.disabled = sending || Boolean(stream) || Boolean(question) || rows === null;
    clearButton.disabled = sending || Boolean(stream);
    clearButton.hidden = !rows?.length && !stream;

    // During an active SSE stream, update only the live bubble so text doesn't flicker.
    if (stream && streamNodes) {
      updateLiveStreamDom();
      return;
    }

    // Rebuild only when something changed, so selected text and the scroll
    // position survive the polling.
    const state = JSON.stringify([
      rows, workerOnline, directActive, stalled, handoff, error, Boolean(stream),
    ]);
    if (state === painted) {
      const wait = log.querySelector(".jf-chat-wait");
      if (wait && question) wait.textContent = waitText(question);
      return;
    }
    painted = state;
    const answersBefore = log.querySelectorAll(".jf-chat-answer").length;
    const hadContent = log.childElementCount > 0;
    const nodes = (rows || []).map((row) => (
      row.role === "user" ? element("div", "jf-chat-user", row.content) : answerNode(row)
    ));
    const last = rows?.at(-1);
    if (rows && !rows.length && !stream) {
      nodes.push(element("p", "jf-chat-empty", "可以問方法、數字、限制，或怎麼用在病人身上。回答會標明依據。"));
    }
    if (stream) {
      if (stream.userContent) {
        nodes.push(element("div", "jf-chat-user", stream.userContent));
      }
      const wait = element("p", "jf-chat-wait", stream.status);
      wait.setAttribute("aria-live", "off");
      const answer = element("div", "jf-chat-answer jf-chat-streaming");
      answer.hidden = true;
      streamNodes = { wait, answer };
      nodes.push(wait, answer);
    } else {
      streamNodes = null;
      if (question) {
        const wait = element("p", "jf-chat-wait", waitText(question));
        wait.setAttribute("aria-live", "off");
        nodes.push(wait);
        if (stalled) {
          nodes.push(button("jf-chat-quiet", "改問 Gemini", () => streamQuestion({ retryId: question.id })));
        }
      }
      if (last?.role === "user" && last.status === "failed") {
        const failed = element("p", "jf-chat-error", `${last.note || "回答失敗。"} `);
        failed.append(button("jf-chat-quiet", "重試", () => streamQuestion({ retryId: last.id })));
        nodes.push(failed);
      }
    }
    if (error) nodes.push(element("p", "jf-chat-error", error));
    log.replaceChildren(...nodes);

    const answers = log.querySelectorAll(".jf-chat-answer").length;
    if (stream) {
      [...log.querySelectorAll(".jf-chat-user")].at(-1)?.scrollIntoView({ block: "start" });
      updateLiveStreamDom();
    } else if (hadContent && answers > answersBefore && last?.role === "assistant") {
      // Show a new answer from its start, with the question above it.
      [...log.querySelectorAll(".jf-chat-user")].at(-1)?.scrollIntoView({ block: "start" });
    } else if (question || error || !hadContent) {
      log.scrollTop = log.scrollHeight;
    }
  }

  async function refresh() {
    window.clearTimeout(timer);
    if (stream) return;
    try {
      const payload = await view("chat");
      if (!Array.isArray(payload.rows)) throw new Error("討論功能尚未啟用。");
      rows = payload.rows;
      workerOnline = payload.worker_online;
      directActive = Boolean(payload.direct_active);
      stalled = Boolean(payload.stalled);
      error = "";
    } catch (failure) {
      error = failure.message;
    }
    paint();
    if (openQuestion() && !document.hidden) timer = window.setTimeout(refresh, POLL_MS);
  }

  async function submit(payload) {
    if (sending) return false;
    sending = true;
    paint();
    let failure = "";
    try {
      await post(payload);
    } catch (caught) {
      failure = caught.message;
    }
    sending = false;
    await refresh();
    if (failure) {
      error = failure;
      paint();
    }
    return !failure;
  }

  async function readSse(response, onEvent) {
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let eventName = "message";
    let dataLines = [];

    const flush = () => {
      if (!dataLines.length) {
        eventName = "message";
        return;
      }
      const raw = dataLines.join("\n");
      const name = eventName;
      eventName = "message";
      dataLines = [];
      try {
        onEvent(name, JSON.parse(raw));
      } catch {
        // Ignore malformed frames.
      }
    };

    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split(/\r?\n/);
        buffer = lines.pop() ?? "";
        for (const line of lines) {
          if (line === "") {
            flush();
          } else if (line.startsWith("event:")) {
            eventName = line.slice(6).trim();
          } else if (line.startsWith("data:")) {
            dataLines.push(line.slice(5).trim());
          }
        }
      }
      buffer += decoder.decode();
      if (buffer) {
        for (const line of buffer.split(/\r?\n/)) {
          if (line.startsWith("event:")) eventName = line.slice(6).trim();
          else if (line.startsWith("data:")) dataLines.push(line.slice(5).trim());
        }
      }
      flush();
    } finally {
      reader.releaseLock();
    }
  }

  async function streamQuestion({ content = "", retryId = 0 }) {
    if (sending || stream) return false;
    window.clearTimeout(timer);
    sending = true;
    error = "";
    handoff = "";
    stream = {
      userContent: retryId ? "" : content,
      status: "正在連線…",
      text: "",
      startedAt: Date.now(),
    };
    streamNodes = null;
    painted = "";
    paint();

    const body = retryId
      ? { action: "chat_stream", retry_id: retryId }
      : { action: "chat_stream", ...article, content };

    let accepted = false;
    let failure = "";
    try {
      let response;
      try {
        response = await fetch("/api", {
          method: "POST",
          credentials: "same-origin",
          cache: "no-store",
          redirect: "manual",
          headers: {
            "Content-Type": "application/json",
            Accept: "text/event-stream, application/json",
          },
          body: JSON.stringify(body),
        });
      } catch {
        throw new Error("連不上伺服器，請稍後再試。");
      }
      if (response.type === "opaqueredirect") {
        throw new Error("登入已過期，請重新整理頁面。");
      }

      const contentType = (response.headers.get("Content-Type") || "").toLowerCase();
      if (contentType.includes("text/event-stream") && response.body) {
        accepted = true;
        if (!retryId) input.value = "";
        await readSse(response, (eventName, data) => {
          if (!stream) return;
          if (eventName === "start") {
            stream.status = "正在閱讀並回答…";
            scheduleStreamRender();
          } else if (eventName === "status" && data?.note) {
            stream.status = data.note;
            scheduleStreamRender();
          } else if (eventName === "delta" && data?.text) {
            stream.text += data.text;
            scheduleStreamRender();
          } else if (eventName === "done") {
            if (streamNodes && data?.html) {
              streamNodes.wait.hidden = true;
              streamNodes.answer.hidden = false;
              streamNodes.answer.classList.remove("jf-chat-streaming");
              streamNodes.answer.innerHTML = data.html;
              if (data.note) streamNodes.answer.append(element("p", "jf-chat-note", data.note));
            }
          } else if (eventName === "handoff" && data?.note) {
            handoff = data.note;
          } else if (eventName === "error" && data?.error) {
            failure = data.error;
          }
        });
      } else {
        const payload = await response.json().catch(() => null);
        if (!response.ok || !payload?.ok) {
          throw new Error(translateError(payload?.error, response.status));
        }
        accepted = true;
        if (!retryId) input.value = "";
      }
    } catch (caught) {
      failure = caught.message;
    }

    if (streamFrame) {
      window.cancelAnimationFrame(streamFrame);
      streamFrame = 0;
    }
    stream = null;
    streamNodes = null;
    sending = false;
    painted = "";
    await refresh();
    if (failure && !(rows?.at(-1)?.role === "user" && rows.at(-1).status === "failed")) {
      error = failure;
      paint();
    }
    return accepted && !failure;
  }

  async function clearThread() {
    if (stream || sending) return;
    if (!window.confirm("清除這篇文章的所有對話？清除後無法復原。")) return;
    await submit({ action: "chat_clear", pmid: article.pmid, doi: article.doi });
  }

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const content = input.value.trim();
    if (!content || sendButton.disabled) return;
    await streamQuestion({ content });
  });
  input.addEventListener("keydown", (event) => {
    // Enter also confirms a candidate in Chinese input methods; keyCode 229
    // covers Safari, which ends the composition before this event.
    const composing = event.isComposing || event.keyCode === 229;
    if (event.key !== "Enter" || event.shiftKey || composing) return;
    if (window.matchMedia("(pointer: coarse)").matches) return;
    event.preventDefault();
    form.requestSubmit();
  });
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && document.body.classList.contains("jf-chat-open")) setOpen(false);
  });
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && !stream) refresh();
  });
  window.setInterval(() => {
    if (stream) updateLiveStreamDom();
    else if (openQuestion()) paint();
  }, 1000);

  refresh();
})();
