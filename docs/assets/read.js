// Left pane of read.html: the original PDF, fetched on first open by
// weekly.chat_worker and kept in the relay's private R2 bucket.
(() => {
  "use strict";
  const { article, view, post } = window.jfDiscuss;
  const POLL_MS = 2000;
  const pick = (id) => document.getElementById(id);
  const pdfUrl = `/api?${new URLSearchParams({ view: "fulltext", pmid: article.pmid, doi: article.doi })}`;

  document.title = article.title || "讀原文";
  pick("title").textContent = article.title || article.doi || article.pmid;
  pick("journal").textContent = article.journal;
  if (/^20\d{2}-W\d{2}$/.test(article.week)) pick("back").href = `${article.week}.html`;
  if (article.doi) {
    pick("publisher").href = `https://doi.org/${article.doi}`;
    pick("publisher").hidden = false;
  }

  let requested = false;

  function showPdf() {
    pick("status").hidden = true;
    pick("open-pdf").href = pdfUrl;
    pick("open-pdf").hidden = false;
    // Phones cannot page through an embedded PDF; they get the button only.
    pick("pdf").src = `${pdfUrl}#view=FitH&navpanes=0`;
    document.body.classList.add("has-pdf");
  }

  function showUnavailable(file) {
    pick("message").textContent = file.note || "無法取得全文。";
    pick("retry").hidden = false;
    pick("abstract").textContent = file.abstract || "沒有摘要可以顯示，請用上方連結開啟原文。";
    pick("abstract-block").hidden = false;
  }

  async function load() {
    try {
      let { file, worker_online: online } = await view("fulltext_status");
      if (file === undefined) throw new Error("閱讀頁尚未啟用。");
      if (!file || (file.status === "unavailable" && requested === "retry")) {
        requested = true;
        await post({ action: "fulltext_request", ...article });
        file = { status: "pending", note: "" };
      }
      if (file.status === "ready") return showPdf();
      if (file.status === "unavailable") return showUnavailable(file);
      pick("message").textContent = !online
        ? "Mac 目前離線，上線後會自動取得原文。"
        : `${file.note || "正在取得原文…"}第一次開啟約需 10 秒到 1 分鐘。`;
    } catch (failure) {
      pick("message").textContent = failure.message;
      pick("retry").hidden = false;
      return undefined;
    }
    window.setTimeout(load, POLL_MS);
    return undefined;
  }

  pick("retry").addEventListener("click", () => {
    requested = "retry";
    pick("retry").hidden = true;
    pick("abstract-block").hidden = true;
    pick("message").textContent = "正在取得原文…";
    load();
  });
  load();
})();
