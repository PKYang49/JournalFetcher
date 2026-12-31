import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { _test } from "../src/index.js";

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
    put: async (key, body) => objects.set(key, await new Response(body).arrayBuffer()),
    get: async (key) => (objects.has(key) ? { body: objects.get(key) } : null),
  };
}

function relay() {
  const DB = fakeD1();
  const env = { DB, FILES: fakeR2(), SYNC_TOKEN: "test-token", MAX_DAILY_WRITES: "300" };
  const call = async (request) => {
    const response = await _test.route(request, env, new URL(request.url));
    return response.json();
  };
  return {
    db: DB.db,
    post: (payload, headers = { Origin: ORIGIN }) => call(new Request(`${ORIGIN}/api`, {
      method: "POST", headers, body: JSON.stringify(payload),
    })),
    worker: (payload) => call(new Request(`${ORIGIN}/api`, {
      method: "POST", body: JSON.stringify({ token: "test-token", ...payload }),
    })),
    fetch: (query, init) => {
      const request = new Request(`${ORIGIN}/api?${query}&pmid=${ARTICLE.pmid}`, init);
      return _test.route(request, env, new URL(request.url));
    },
    thread: () => call(new Request(`${ORIGIN}/api?view=chat&pmid=${ARTICLE.pmid}`)),
  };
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
