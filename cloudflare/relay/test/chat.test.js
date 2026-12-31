import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { _test } from "../src/index.js";
import { plainFormulas, withDirectSources } from "../src/answer.js";
import { buildContents, buildSystemInstruction } from "../src/gemini.js";
import { renderMarkdown } from "../src/markdown.js";

const ORIGIN = "https://relay.example";
const ARTICLE = { week: "2026-W53", pmid: "41249034", doi: "10.1000/abc", title: "Example" };
const migrations = new URL("../migrations/", import.meta.url);

// Minimal D1 binding over an in-memory SQLite, so the real SQL runs.
function fakeD1() {
  const db = new DatabaseSync(":memory:");
  for (const file of readdirSync(migrations).sort()) {
    db.exec(readFileSync(new URL(file, migrations), "utf8"));
  }
  const prepare = (sql, params = []) => ({
    bind: (...values) => prepare(sql, values),
    all: async () => execute(sql, params),
    run: async () => execute(sql, params),
    first: async () => execute(sql, params).results[0] ?? null,
  });
  const execute = (sql, params) => {
    const statement = db.prepare(sql);
    if (statement.columns().length) {
      return { success: true, results: statement.all(...params).map((row) => ({ ...row })) };
    }
    return { success: true, results: [], meta: { changes: Number(statement.run(...params).changes) } };
  };
  const batch = async (statements) => {
    db.exec("BEGIN");
    try {
      const results = [];
      for (const statement of statements) results.push(await statement.all());
      db.exec("COMMIT");
      return results;
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
  };
  return { db, prepare, batch };
}

function fakeR2() {
  const objects = new Map();
  return {
    put: async (key, body, options = {}) => {
      const buf = await new Response(body).arrayBuffer();
      objects.set(key, {
        body: buf,
        size: buf.byteLength,
        customMetadata: options.customMetadata || {},
      });
    },
    get: async (key) => {
      const item = objects.get(key);
      if (!item) return null;
      return {
        body: item.body,
        text: async () => new TextDecoder().decode(item.body),
        customMetadata: item.customMetadata,
      };
    },
    head: async (key) => {
      const item = objects.get(key);
      return item ? { size: item.size, customMetadata: item.customMetadata } : null;
    },
    list: async ({ prefix = "" } = {}) => ({
      objects: [...objects.entries()]
        .filter(([key]) => key.startsWith(prefix))
        .map(([key, item]) => ({
          key,
          size: item.size,
          customMetadata: item.customMetadata,
        })),
      truncated: false,
    }),
  };
}

function relay(extraEnv = {}) {
  const DB = fakeD1();
  const env = {
    DB,
    FILES: fakeR2(),
    SYNC_TOKEN: "test-token",
    MAX_DAILY_WRITES: "300",
    ...extraEnv,
  };
  const pending = [];
  const ctx = { waitUntil: (promise) => pending.push(promise) };
  const routeCall = (request) => _test.route(request, env, new URL(request.url), ctx);
  const call = async (request) => (await routeCall(request)).json();
  return {
    db: DB.db,
    env,
    drain: () => Promise.all(pending.splice(0)),
    post: (payload, headers = { Origin: ORIGIN }) => call(new Request(`${ORIGIN}/api`, {
      method: "POST", headers, body: JSON.stringify(payload),
    })),
    postRaw: (payload, headers = { Origin: ORIGIN }) => routeCall(new Request(`${ORIGIN}/api`, {
      method: "POST", headers, body: JSON.stringify(payload),
    })),
    worker: (payload) => call(new Request(`${ORIGIN}/api`, {
      method: "POST", body: JSON.stringify({ token: "test-token", ...payload }),
    })),
    fetch: (query, init) => {
      const request = new Request(`${ORIGIN}/api?${query}&pmid=${ARTICLE.pmid}`, init);
      return routeCall(request);
    },
    rawFetch: (query, init) => {
      const request = new Request(`${ORIGIN}/api?${query}`, init);
      return routeCall(request);
    },
    thread: () => call(new Request(`${ORIGIN}/api?view=chat&pmid=${ARTICLE.pmid}`)),
  };
}

function sseResponse(frames) {
  const encoder = new TextEncoder();
  const stream = new ReadableStream({
    start(controller) {
      for (const frame of frames) {
        controller.enqueue(encoder.encode(`data: ${JSON.stringify(frame)}\n\n`));
      }
      controller.close();
    },
  });
  return new Response(stream, {
    status: 200,
    headers: { "Content-Type": "text/event-stream" },
  });
}

function parseSseEvents(rawText) {
  const events = [];
  for (const block of rawText.trim().split(/\n\n+/)) {
    let event = "message";
    let data = "";
    for (const line of block.split("\n")) {
      if (line.startsWith("event:")) event = line.slice(6).trim();
      if (line.startsWith("data:")) data += line.slice(5).trim();
    }
    if (data) events.push({ event, data: JSON.parse(data) });
  }
  return events;
}

test("question → poll → reply, then the next question carries history", async () => {
  const { post, worker, thread } = relay();
  assert.equal((await thread()).worker_online, false);

  await post({ action: "chat_send", ...ARTICLE, content: " 主要終點是什麼？ " });
  const { questions: [question] } = await worker({ action: "chat_poll" });
  assert.equal(question.content, "主要終點是什麼？");
  assert.deepEqual(question.history, []);

  await worker({ action: "chat_update", id: question.id, status: "processing", attempts: 1, note: "閱讀中" });
  assert.equal((await thread()).rows[0].note, "閱讀中");
  await worker({ action: "chat_reply", id: question.id, content: "死亡", html: "<p>死亡</p>", note: "全文" });

  const answered = await thread();
  assert.equal(answered.worker_online, true);
  assert.deepEqual(answered.rows.map((row) => [row.role, row.status]), [["user", "done"], ["assistant", "done"]]);
  assert.equal(answered.rows[1].reply_to, question.id);
  assert.deepEqual((await worker({ action: "chat_poll" })).questions, []);

  await post({ action: "chat_send", ...ARTICLE, content: "NNT？" });
  const { questions: [next] } = await worker({ action: "chat_poll" });
  assert.deepEqual(next.history, [
    { role: "user", content: "主要終點是什麼？" },
    { role: "assistant", content: "死亡" },
  ]);
});

test("allows one open question per article", async () => {
  const { post, worker } = relay();
  await post({ action: "chat_send", ...ARTICLE, content: "一" });
  await assert.rejects(post({ action: "chat_send", ...ARTICLE, content: "二" }), /still open/);
  await post({ action: "chat_send", week: "2026-W53", pmid: "41249099", content: "別篇" });
  assert.equal((await worker({ action: "chat_poll" })).questions.length, 2);
});

test("deferred questions wait for retry_after; failed ones need a manual retry", async () => {
  const { post, worker } = relay();
  await post({ action: "chat_send", ...ARTICLE, content: "一" });
  const { questions: [{ id }] } = await worker({ action: "chat_poll" });

  const later = Math.floor(Date.now() / 1000) + 3600;
  await worker({ action: "chat_update", id, status: "deferred", retry_after: later });
  assert.equal((await worker({ action: "chat_poll" })).questions.length, 0);
  await assert.rejects(post({ action: "chat_retry", id }), /cannot be retried/);

  await worker({ action: "chat_update", id, status: "failed", attempts: 3, note: "錯誤" });
  assert.equal((await worker({ action: "chat_poll" })).questions.length, 0);
  await post({ action: "chat_retry", id });
  const { questions: [retried] } = await worker({ action: "chat_poll" });
  assert.equal(retried.id, id);
  assert.equal(retried.attempts, 0);
});

test("a question orphaned in processing is offered again", async () => {
  const { post, worker } = relay();
  await post({ action: "chat_send", ...ARTICLE, content: "一" });
  const { questions: [{ id }] } = await worker({ action: "chat_poll" });
  await worker({ action: "chat_update", id, status: "processing", attempts: 1 });
  const { questions: [again] } = await worker({ action: "chat_poll" });
  assert.equal(again.attempts, 1);
});

test("clearing a thread drops it, and a late reply is rejected", async () => {
  const { post, worker, thread } = relay();
  await post({ action: "chat_send", ...ARTICLE, content: "一" });
  const { questions: [{ id }] } = await worker({ action: "chat_poll" });
  await post({ action: "chat_clear", pmid: ARTICLE.pmid });
  assert.deepEqual((await thread()).rows, []);
  await assert.rejects(worker({ action: "chat_reply", id, content: "晚到" }), /not found/);
});

test("a second reply to the same question is rejected", async () => {
  const { post, worker, thread } = relay();
  await post({ action: "chat_send", ...ARTICLE, content: "一" });
  const { questions: [{ id }] } = await worker({ action: "chat_poll" });
  await worker({ action: "chat_reply", id, content: "答" });
  await assert.rejects(worker({ action: "chat_reply", id, content: "再答" }), /not found/);
  assert.equal((await thread()).rows.length, 2);
});

test("rejects bad chat input, foreign origins and a wrong token", async () => {
  const { post, worker } = relay();
  await assert.rejects(post({ action: "chat_send", ...ARTICLE, content: "  " }), /empty question/);
  await assert.rejects(post({ action: "chat_send", ...ARTICLE, content: "x".repeat(4001) }), /over 4000/);
  await assert.rejects(
    post({ action: "chat_send", ...ARTICLE, content: "一" }, { Origin: "https://evil.example" }),
    /cross-origin/,
  );
  await assert.rejects(worker({ action: "chat_poll", token: "nope" }), /unauthorized/);
  await assert.rejects(worker({ action: "chat_update", id: 1, status: "done" }), /bad chat status/);
});

test("the worker poll uses the status index", () => {
  const { db } = relay();
  const plan = db.prepare(
    `EXPLAIN QUERY PLAN SELECT id FROM chat_messages
     WHERE status IN ('pending', 'processing', 'deferred') AND retry_after <= 1
     ORDER BY id LIMIT 5`,
  ).all();
  assert.match(plan.map((row) => row.detail).join(), /chat_messages_status_idx/);
});

test("full text: request → fetch → upload → served to the reading page", async () => {
  const { post, worker, fetch } = relay();
  const status = async () => (await (await fetch("view=fulltext_status")).json()).file;
  const upload = (token) => fetch("view=fulltext", {
    method: "PUT",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/pdf" },
    body: "%PDF-1.7 test",
  });

  assert.equal(await status(), null);
  await assert.rejects(fetch("view=fulltext"), /not stored/);
  await post({ action: "fulltext_request", ...ARTICLE });
  const { files: [file] } = await worker({ action: "chat_poll" });
  assert.equal(file.doi, ARTICLE.doi);

  await assert.rejects(upload("nope"), /unauthorized/);
  await upload("test-token");
  assert.equal((await status()).status, "ready");
  assert.deepEqual((await worker({ action: "chat_poll" })).files, []);

  const served = await fetch("view=fulltext");
  assert.equal(served.headers.get("Content-Type"), "application/pdf");
  assert.equal(await served.text(), "%PDF-1.7 test");
  // Opening the page again must not restart a finished fetch.
  await post({ action: "fulltext_request", ...ARTICLE });
  assert.equal((await status()).status, "ready");
});

test("full text: a failed fetch keeps the abstract and can be requested again", async () => {
  const { post, worker, fetch } = relay();
  await post({ action: "fulltext_request", ...ARTICLE });
  await worker({
    action: "fulltext_update", pmid: ARTICLE.pmid, status: "unavailable", note: "下載失敗", abstract: "摘要",
  });
  assert.deepEqual((await worker({ action: "chat_poll" })).files, []);
  const { file } = await (await fetch("view=fulltext_status")).json();
  assert.deepEqual(file, { status: "unavailable", note: "下載失敗", abstract: "摘要" });
  await post({ action: "fulltext_request", ...ARTICLE });
  assert.equal((await worker({ action: "chat_poll" })).files.length, 1);
});

test("markdown renderer blocks XSS/images and keeps safe links and table breaks", () => {
  const html = renderMarkdown(
    "<script>x</script> ![p](https://e.example/p.png) [bad](javascript:alert(1)) [ok](https://example.org)\n\n|a|\n|-|\n|b<br>c<BR/>d|\n\n`<br>`",
  );
  assert.doesNotMatch(html, /<script/i);
  assert.doesNotMatch(html, /<img/i);
  assert.doesNotMatch(html, /href="javascript/i);
  assert.match(html, /href="https:\/\/example\.org"/);
  assert.match(html, /target="_blank"/);
  assert.match(html, /<table>/);
  assert.equal((html.match(/<br\s*\/?>/g) || []).length, 2);
  assert.match(html, /<code>&lt;br&gt;<\/code>/);
});

test("context upload, key listing, and direct Gemini SSE streaming", async () => {
  const requests = [];
  const geminiFetch = async (url, init) => {
    requests.push({ url, headers: init.headers, body: JSON.parse(init.body) });
    return sseResponse([
      { candidates: [{ content: { parts: [{ thought: true, text: "secret chain of thought" }] } }] },
      { candidates: [{ groundingMetadata: { webSearchQueries: ["ACC 2026"] } }] },
      { candidates: [{ content: { parts: [{ text: "主要終點是 " }] } }] },
      {
        candidates: [{
          finishReason: "STOP",
          content: { parts: [{ text: "**心血管死亡**。" }] },
          groundingMetadata: {
            groundingChunks: [
              { web: { title: "NEJM Trial", uri: "https://nejm.org/doi/full/10.1056/test" } },
            ],
          },
        }],
      },
    ]);
  };
  const { postRaw, worker, fetch, rawFetch, thread, drain } = relay({
    GEMINI_API_KEY: "test-gemini-key",
    GEMINI_CHAT_MODEL: "gemini-4-neon",
    GEMINI_CHAT_THINKING: "medium",
    _geminiFetch: geminiFetch,
  });

  // Before context upload, chat_stream falls back to D1 queue.
  assert.equal((await thread()).direct_chat, false);
  const queued = await postRaw({ action: "chat_stream", ...ARTICLE, content: "沒快取先排隊" });
  assert.equal(queued.headers.get("Content-Type"), "application/json");
  assert.deepEqual(await queued.json(), { ok: true, mode: "queued" });
  await postRaw({ action: "chat_clear", pmid: ARTICLE.pmid });

  // Upload context bundle to private R2.
  const putRes = await fetch("view=context", {
    method: "PUT",
    headers: { Authorization: "Bearer test-token", "Content-Type": "application/json" },
    body: JSON.stringify({
      version: 1,
      identifier: `pmid:${ARTICLE.pmid}`,
      article: { title: ARTICLE.title, journal: "NEJM", pmid: ARTICLE.pmid, doi: ARTICLE.doi },
      fulltext: "Methods: randomized trial of drug X vs placebo.",
      appraisal: "評讀重點：樣本數充足。",
      supplements: [{ name: "appendix.md", text: "eTable 1: sensitivity analysis." }],
      basis: "依據：全文＋評讀報告＋supplement",
      updated_at: "2026-12-31T10:00:00Z",
    }),
  });
  assert.equal(putRes.status, 200);
  assert.equal((await thread()).direct_chat, true);

  const keysRes = await rawFetch("view=context_keys", {
    headers: { Authorization: "Bearer test-token" },
  });
  const keysJson = await keysRes.json();
  assert.equal(keysJson.keys.length, 1);
  assert.equal(keysJson.keys[0].identifier, `pmid:${ARTICLE.pmid}`);

  // Direct SSE streaming answer.
  const streamRes = await postRaw({ action: "chat_stream", ...ARTICLE, content: "主要終點？" });
  assert.match(streamRes.headers.get("Content-Type"), /^text\/event-stream/);
  const events = parseSseEvents(await streamRes.text());
  await drain();

  assert.equal(events[0].event, "start");
  assert.ok(events.some((e) => e.event === "status" && e.data.note === "正在思考…"));
  assert.ok(events.some((e) => e.event === "status" && e.data.note === "正在查證外部資料…"));
  const deltas = events.filter((e) => e.event === "delta").map((e) => e.data.text).join("");
  assert.equal(deltas, "主要終點是 **心血管死亡**。");
  assert.doesNotMatch(deltas, /secret chain/);

  const doneEvent = events.at(-1);
  assert.equal(doneEvent.event, "done");
  assert.match(doneEvent.data.html, /<strong>心血管死亡<\/strong>/);
  assert.match(doneEvent.data.html, /href="https:\/\/nejm\.org\/doi\/full\/10\.1056\/test"/);
  assert.equal(doneEvent.data.note, "依據：全文＋評讀報告＋supplement · gemini-4-neon");

  // Saved in D1; local worker sees no open questions.
  const after = await thread();
  assert.deepEqual(after.rows.map((r) => [r.role, r.status]), [["user", "done"], ["assistant", "done"]]);
  assert.deepEqual((await worker({ action: "chat_poll" })).questions, []);

  // Follow-up carries multi-turn history and identical system instruction (for implicit caching).
  const followRes = await postRaw({ action: "chat_stream", ...ARTICLE, content: "副作用呢？" });
  await followRes.text();
  await drain();
  assert.equal(requests.length, 2);
  assert.equal(requests[1].headers["x-goog-api-key"], "test-gemini-key");
  assert.equal(
    requests[0].body.systemInstruction.parts[0].text,
    requests[1].body.systemInstruction.parts[0].text,
  );
  assert.deepEqual(
    requests[1].body.contents.map((c) => c.role),
    ["user", "model", "user"],
  );
});

const answer = (text, finishReason = "STOP") => (
  { candidates: [{ content: { parts: [{ text }] }, finishReason }] }
);
const geminiError = (code, message) => async () => new Response(
  JSON.stringify({ error: { code, message } }), { status: code },
);

// Relay with a stored context; `geminiFetch` stands in for the Gemini API.
async function directRelay(geminiFetch, { context = {}, env = {} } = {}) {
  const setup = relay({ GEMINI_API_KEY: "test-gemini-key", _geminiFetch: geminiFetch, ...env });
  await setup.fetch("view=context", {
    method: "PUT",
    headers: { Authorization: "Bearer test-token", "Content-Type": "application/json" },
    body: JSON.stringify({
      article: { title: ARTICLE.title }, fulltext: "Body text.", basis: "依據：全文", ...context,
    }),
  });
  const ask = async (payload) => {
    const response = await setup.postRaw({ action: "chat_stream", ...payload });
    const events = parseSseEvents(await response.text());
    await setup.drain();
    return events.at(-1);
  };
  return { ...setup, ask };
}

test("a Gemini failure hands the question to claude on the Mac, with the reason", async () => {
  const cases = [
    [geminiError(429, "prevent exceeding its monthly spending cap"), /每月花費上限/],
    [geminiError(429, "Resource exhausted"), /速率/],
    [geminiError(402, "Your prepayment credits are depleted."), /402/],
    [geminiError(503, "overloaded"), /503/],
    [async () => { throw new Error("socket closed"); }, /socket closed/],
    [async () => sseResponse([{ promptFeedback: { blockReason: "OTHER" } }]), /沒有產生回答/],
    [async () => sseResponse([{ candidates: [{ finishReason: "SAFETY" }] }]), /SAFETY/],
  ];
  for (const [geminiFetch, reason] of cases) {
    const { ask, worker, thread } = await directRelay(geminiFetch);
    const last = await ask({ ...ARTICLE, content: "會轉交嗎？" });
    assert.equal(last.event, "handoff");
    assert.match(last.data.note, reason);
    assert.match(last.data.note, /Claude/);
    const { questions } = await worker({ action: "chat_poll" });
    assert.deepEqual(questions.map((q) => [q.content, q.attempts]), [["會轉交嗎？", 0]]);
    await worker({ action: "chat_reply", id: questions[0].id, content: "答" });
    assert.deepEqual((await thread()).rows.map((row) => row.status), ["done", "done"]);
  }
});

test("a silent Gemini connection times out instead of hanging", async () => {
  const silent = [
    () => new Promise(() => {}),
    async () => new Response(new ReadableStream({ start() {} })),
  ];
  for (const geminiFetch of silent) {
    const { ask } = await directRelay(geminiFetch, { env: { _idleTimeoutMs: 20 } });
    const last = await ask({ ...ARTICLE, content: "沒反應？" });
    assert.equal(last.event, "handoff");
    assert.match(last.data.note, /太久沒有回應/);
  }
});

test("a cut-off answer is kept but says so", async () => {
  const brokenOff = async () => {
    const chunk = new TextEncoder().encode(
      `data: ${JSON.stringify({ candidates: [{ content: { parts: [{ text: "前半" }] } }] })}\n\n`,
    );
    let sent = false;
    return new Response(new ReadableStream({
      pull(controller) {
        if (sent) controller.error(new Error("reset"));
        else controller.enqueue(chunk);
        sent = true;
      },
    }));
  };
  const cases = [
    [async () => sseResponse([answer("前半", "MAX_TOKENS")]), /長度上限/],
    [async () => sseResponse([answer("前半", "RECITATION")]), /版權/],
    [async () => sseResponse([answer("前半", undefined)].map(({ candidates: [c] }) => (
      { candidates: [{ content: c.content }] }))), /連線中斷/],
    [brokenOff, /連線中斷/],
  ];
  for (const [geminiFetch, reason] of cases) {
    const { ask, thread } = await directRelay(geminiFetch);
    const last = await ask({ ...ARTICLE, content: "完整嗎？" });
    assert.equal(last.event, "done");
    assert.match(last.data.content, /^前半/);
    assert.match(last.data.content, /沒有完成/);
    assert.match(last.data.content, reason);
    assert.match((await thread()).rows[1].note, /未完成/);
  }
  const { ask } = await directRelay(async () => sseResponse([answer("全部")]));
  assert.equal((await ask({ ...ARTICLE, content: "完整嗎？" })).data.content, "全部");
});

test("an answer is stored although the reader left mid-stream", async () => {
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const { postRaw, thread, drain } = await directRelay(async () => {
    await gate;
    return sseResponse([answer("離開後"), answer("才完成")]);
  });
  // Nobody reads this response: its stream fills up, as after closing the tab.
  await postRaw({ action: "chat_stream", ...ARTICLE, content: "我先走了" });
  const during = await thread();
  assert.equal(during.direct_active, true);
  assert.equal(during.stalled, false);
  assert.ok(!("retry_after" in during.rows[0]));
  release();
  await drain();
  const after = await thread();
  assert.deepEqual(after.rows.map((row) => row.content), ["我先走了", "離開後才完成"]);
  assert.equal(after.direct_active, false);
});

test("a question stuck while the Mac is away can go back to Gemini, but only then", async () => {
  let fail = true;
  const { ask, db, thread, worker } = await directRelay(async (...args) => (
    fail ? geminiError(503, "down")(...args) : sseResponse([answer("這次可以")])
  ));
  await ask({ ...ARTICLE, content: "卡住？" });
  const stuck = await thread();
  assert.equal(stuck.stalled, true);
  fail = false;

  await worker({ action: "chat_poll" });
  assert.equal((await thread()).stalled, false);
  await assert.rejects(ask({ retry_id: stuck.rows[0].id }), /cannot be retried/);

  db.exec("UPDATE chat_worker SET last_seen = '2026-01-01T00:00:00Z'");
  assert.equal((await ask({ retry_id: stuck.rows[0].id })).data.content, "這次可以");
  await assert.rejects(ask({ retry_id: stuck.rows[0].id }), /cannot be retried/);
});

test("a question the Mac gave up on is retried with Gemini", async () => {
  let fail = true;
  const { ask, worker, thread } = await directRelay(async (...args) => (
    fail ? geminiError(503, "down")(...args) : sseResponse([answer("重試成功。")])
  ));
  await ask({ ...ARTICLE, content: "會失敗嗎？" });
  const { rows: [{ id }] } = await thread();
  await worker({ action: "chat_update", id, status: "failed", attempts: 3, note: "錯誤" });
  fail = false;
  assert.equal((await ask({ retry_id: id })).data.content, "重試成功。");
});

test("a missing full text goes to the Mac once, and to Gemini when that is no use", async () => {
  const gemini = async () => sseResponse([answer("依摘要回答")]);
  const mode = async (context, macOnline) => {
    const { postRaw, worker, drain } = await directRelay(gemini, { context });
    if (macOnline) await worker({ action: "chat_poll" });
    const response = await postRaw({ action: "chat_stream", ...ARTICLE, content: "細節？" });
    const type = response.headers.get("Content-Type");
    await response.text();
    await drain();
    return type.startsWith("text/event-stream") ? "gemini" : "mac";
  };
  const missing = { fulltext: "", appraisal: "評讀" };
  assert.equal(await mode(missing, true), "mac");
  assert.equal(await mode(missing, false), "gemini");
  assert.equal(await mode({ ...missing, fulltext_tried_at: "2026-12-31T10:00:00Z" }, true), "gemini");
  assert.equal(await mode({}, true), "gemini");
});

test("formulas become plain text; prices, code and unknown commands do not change", () => {
  const cases = {
    "$\\dot{V}O_2$": "V̇O₂",
    "peak $\\dot{\\text{V}}\\text{O}_2$ 差 $+0.67\\text{ mL/kg/min}$（$P = .003$）": "peak V̇O₂ 差 +0.67 mL/kg/min（P = .003）",
    "風險 $\\ge$10%，$\\ge 1$，$< 50\\%$": "風險 ≥10%，≥ 1，< 50%",
    "$-2.6\\text{ to }0.04$ $\\beta$-blocker $10^{-3}$ m$^2$": "-2.6 to 0.04 β-blocker 10⁻³ m²",
    "\\(HR_{max}\\) 與 $$\\frac{a}{b}$$": "HRmax 與 a/b",
    "每年 $50,000 到 $100,000；$5–$10": "每年 $50,000 到 $100,000；$5–$10",
    "`$x_1$` 與 $\\weird{x}$": "`$x_1$` 與 $\\weird{x}$",
  };
  for (const [source, expected] of Object.entries(cases)) {
    assert.equal(plainFormulas(source), expected);
  }
});

test("Google redirects become the real pages; dead links go, slow ones stay", async () => {
  const base = "https://vertexaisearch.cloud.google.com/grounding-api-redirect/";
  const targets = {
    [`${base}A1`]: "https://www.accessdata.fda.gov/label/2026/219083s002lbl.pdf",
    [`${base}A2`]: "https://www.accessdata.fda.gov/label/2026/219083s002lbl.pdf",
    [`${base}B-_==`]: "https://example.org/a_(b)",
    [`${base}JS`]: "javascript:alert(1)",
  };
  const linkFetch = async (url, init) => {
    assert.equal(init.redirect, "manual");
    if (url.endsWith("SLOW")) throw new Error("timeout");
    return targets[url]
      ? new Response(null, { status: 302, headers: { Location: targets[url] } })
      : new Response("gone", { status: 404 });
  };
  const chunk = (id) => ({ web: { uri: base + id, title: "fda.gov" } });
  const out = await withDirectSources(
    `見 [仿單](${base}B-_==)、[壞的](${base}DEAD)、[慢的](${base}SLOW)。`,
    ["A1", "A2", "B-_==", "DEAD", "JS"].map(chunk),
    linkFetch,
  );
  assert.match(out, /\[仿單\]\(https:\/\/example\.org\/a_%28b%29\)/);
  assert.match(out, /壞的（來源連結失效）/);
  assert.ok(out.includes(`[慢的](${base}SLOW)`));
  assert.doesNotMatch(out, /javascript/);
  assert.equal(out.match(/219083s002lbl\.pdf\)/g).length, 1);
  assert.match(renderMarkdown(out), />accessdata\.fda\.gov\/label\/2026\/219083s002lbl\.pdf<\/a>/);
  assert.equal(await withDirectSources("沒有來源", [], linkFetch), "沒有來源");
});

test("streaming holds a lease so Mac chat_worker does not double-claim the question", async () => {
  let releaseGemini;
  const geminiBlocked = new Promise((resolve) => { releaseGemini = resolve; });
  const geminiFetch = async () => {
    await geminiBlocked;
    return sseResponse([answer("完成")]);
  };
  const { postRaw, worker, fetch, drain } = relay({
    GEMINI_API_KEY: "test-gemini-key",
    _geminiFetch: geminiFetch,
  });
  await fetch("view=context", {
    method: "PUT",
    headers: { Authorization: "Bearer test-token", "Content-Type": "application/json" },
    body: JSON.stringify({ article: { title: ARTICLE.title }, fulltext: "Body", basis: "依據：全文" }),
  });

  const response = await postRaw({ action: "chat_stream", ...ARTICLE, content: "別重複處理" });
  // While Gemini is still responding, Mac worker poll must not see this question.
  const polled = await worker({ action: "chat_poll" });
  assert.equal(polled.questions.length, 0);

  releaseGemini();
  const events = parseSseEvents(await response.text());
  await drain();
  assert.equal(events.at(-1).event, "done");
});

test("system instruction and history builders enforce caps and role alternation", () => {
  const sys = buildSystemInstruction({
    article: { title: "T", abstract: "ABS" },
    fulltext: "",
    appraisal: "APP",
  });
  assert.match(sys, /<appraisal>\nAPP/);
  assert.match(sys, /<abstract>\nABS/);

  const contents = buildContents([
    { role: "user", content: "Q1" },
    { role: "user", content: "Q1b" },
    { role: "assistant", content: "A1" },
  ], "Q2");
  assert.deepEqual(contents.map((c) => c.role), ["user", "model", "user"]);
  assert.match(contents[0].parts[0].text, /Q1\n\nQ1b/);
});
