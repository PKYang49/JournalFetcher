// Article discussion panel. Mounts on <div id="jf-discuss">, whose data-*
// attributes (or, on read.html, the page's query string) name the article.
// Questions go to the relay's D1 queue; weekly.chat_worker on the Mac answers.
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
  };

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
      throw new Error(ERRORS[payload?.error] || `伺服器錯誤（${payload?.error || response.status}）`);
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
  let error = "";
  let sending = false;
  let waitingSince = 0;
  let painted = "";
  let timer = 0;

  const openQuestion = () => (rows || []).find((row) => row.role === "user" && OPEN.has(row.status));

  function waitText(question) {
    if (question.status === "deferred") return question.note || "稍後自動重試。";
    if (!workerOnline) return "Mac 目前離線，問題已排隊，上線後會自動回答。";
    const seconds = Math.floor((Date.now() - waitingSince) / 1000);
    return `${question.note || "已送出，等待處理…"}（${seconds} 秒）`;
  }

  function answerNode(row) {
    const node = element("div", "jf-chat-answer");
    // Rendered by weekly.article_chat.render_answer: raw HTML escaped, no images.
    node.innerHTML = row.html;
    node.querySelectorAll("a[href]").forEach((link) => {
      link.target = "_blank";
      link.rel = "noopener noreferrer";
    });
    if (row.note) node.append(element("p", "jf-chat-note", row.note));
    return node;
  }

  function paint() {
    const question = openQuestion();
    if (!question) waitingSince = 0;
    else if (!waitingSince) waitingSince = Date.now();
    sendButton.disabled = sending || Boolean(question) || rows === null;
    clearButton.hidden = !rows?.length;

    // Rebuild only when something changed, so selected text and the scroll
    // position survive the polling.
    const state = JSON.stringify([rows, workerOnline, error]);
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
    if (rows && !rows.length) {
      nodes.push(element("p", "jf-chat-empty", "可以問方法、數字、限制，或怎麼用在病人身上。回答會標明依據。"));
    }
    if (question) {
      const wait = element("p", "jf-chat-wait", waitText(question));
      wait.setAttribute("aria-live", "off");
      nodes.push(wait);
    }
    if (last?.role === "user" && last.status === "failed") {
      const failed = element("p", "jf-chat-error", `${last.note || "回答失敗。"} `);
      failed.append(button("jf-chat-quiet", "重試", () => submit({ action: "chat_retry", id: last.id })));
      nodes.push(failed);
    }
    if (error) nodes.push(element("p", "jf-chat-error", error));
    log.replaceChildren(...nodes);

    const answers = log.querySelectorAll(".jf-chat-answer").length;
    if (hadContent && answers > answersBefore && last?.role === "assistant") {
      // Show a new answer from its start, with the question above it.
      [...log.querySelectorAll(".jf-chat-user")].at(-1)?.scrollIntoView({ block: "start" });
    } else if (question || error || !hadContent) {
      log.scrollTop = log.scrollHeight;
    }
  }

  async function refresh() {
    window.clearTimeout(timer);
    try {
      const payload = await view("chat");
      if (!Array.isArray(payload.rows)) throw new Error("討論功能尚未啟用。");
      rows = payload.rows;
      workerOnline = payload.worker_online;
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

  async function clearThread() {
    if (!window.confirm("清除這篇文章的所有對話？清除後無法復原。")) return;
    await submit({ action: "chat_clear", pmid: article.pmid, doi: article.doi });
  }

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const content = input.value.trim();
    if (!content || sendButton.disabled) return;
    // Keep the text until the relay has it, so a failed send loses nothing.
    if (await submit({ action: "chat_send", ...article, content })) input.value = "";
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
    if (!document.hidden) refresh();
  });
  window.setInterval(() => {
    if (openQuestion()) paint();
  }, 1000);

  refresh();
})();
