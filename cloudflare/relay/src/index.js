import { createRemoteJWKSet, jwtVerify } from "jose";

import {
  DEFAULT_GEMINI_MODEL,
  DEFAULT_GEMINI_THINKING,
  GeminiApiError,
  streamGeminiAnswer,
} from "./gemini.js";
import { renderMarkdown } from "./markdown.js";

const WEEK_RE = /^20\d{2}-W\d{2}$/;
const PMID_RE = /^\d{6,12}$/;
const DOI_RE = /^10\.\S+\/\S+/;
const APPRAISAL_STATUSES = new Set([
  "requested", "processing", "deferred", "failed", "done",
]);
const CHAT_UPDATE_STATUSES = new Set(["processing", "deferred", "failed"]);
const CHAT_OPEN_STATUSES = "('pending', 'processing', 'deferred')";
const CHAT_QUESTION_MAX = 4000;
const CHAT_ANSWER_MAX = 60000;
const CHAT_HTML_MAX = 200000;
const FILE_UPDATE_STATUSES = new Set(["processing", "unavailable"]);
const ABSTRACT_MAX = 20000;
const CONTEXT_MAX_BYTES = 6 * 1024 * 1024;
// While Gemini answers, the question is kept away from the Mac worker. Renewed
// during the stream, so a stream that dies frees the question within a minute.
const DIRECT_STREAM_LEASE_SECONDS = 60;
const DIRECT_STREAM_RENEW_MS = 20 * 1000;
const CHAT_HEARTBEAT_WRITE_MS = 60 * 1000;
const CHAT_ONLINE_WINDOW_MS = 3 * 60 * 1000;

class HttpError extends Error {
  constructor(message, status = 400) {
    super(message);
    this.status = status;
  }
}

let accessKeySet;
let accessKeySetUrl;

function text(value, maxLength) {
  return String(value ?? "").trim().slice(0, maxLength);
}

function normalizeDoi(value) {
  return text(value, 120)
    .replace(/^https?:\/\/(?:dx\.)?doi\.org\//i, "")
    .replace(/\.$/, "")
    .toLowerCase();
}

function articleIdentifier(payload) {
  const pmid = text(payload.pmid, 16);
  const doi = normalizeDoi(payload.doi);
  if (!pmid && !doi) {
    throw new HttpError("missing identifier");
  }
  if (pmid && !PMID_RE.test(pmid)) {
    throw new HttpError("bad pmid");
  }
  if (doi && !DOI_RE.test(doi)) {
    throw new HttpError("bad doi");
  }
  return { pmid, doi, identifier: pmid ? `pmid:${pmid}` : `doi:${doi}` };
}

function validateIdentifier(payload) {
  const week = text(payload.week, 12);
  if (!WEEK_RE.test(week)) {
    throw new HttpError("bad week");
  }
  return { week, ...articleIdentifier(payload) };
}

function validateFeedback(payload) {
  const base = validateIdentifier(payload);
  const verdict = text(payload.verdict, 8);
  if (verdict !== "up" && verdict !== "down") {
    throw new HttpError("bad verdict");
  }
  return {
    ...base,
    journal: text(payload.journal, 40),
    title: text(payload.title, 500),
    verdict,
    note: text(payload.note, 500),
  };
}

function validateAppraisalRequest(payload) {
  return {
    ...validateIdentifier(payload),
    journal: text(payload.journal, 40),
    title: text(payload.title, 500),
    status: "requested",
    note: text(payload.note, 500),
  };
}

function validateAppraisalStatusUpdate(payload) {
  const base = validateIdentifier(payload);
  const status = text(payload.status, 20);
  if (!APPRAISAL_STATUSES.has(status)) {
    throw new HttpError("bad appraisal status");
  }
  return {
    ...base,
    status,
    note: text(payload.note, 500),
  };
}

function validateChatQuestion(payload) {
  const base = validateIdentifier(payload);
  const content = String(payload.content ?? "").trim();
  if (!content) {
    throw new HttpError("empty question");
  }
  if (content.length > CHAT_QUESTION_MAX) {
    throw new HttpError(`question over ${CHAT_QUESTION_MAX} characters`, 413);
  }
  return {
    ...base,
    journal: text(payload.journal, 40),
    title: text(payload.title, 500),
    content,
  };
}

function validateChatUpdate(payload) {
  const status = text(payload.status, 20);
  if (!CHAT_UPDATE_STATUSES.has(status)) {
    throw new HttpError("bad chat status");
  }
  return {
    id: chatMessageId(payload),
    status,
    note: text(payload.note, 500),
    attempts: nonNegativeInteger(payload.attempts, "attempts"),
    retryAfter: nonNegativeInteger(payload.retry_after, "retry_after"),
  };
}

function validateChatReply(payload) {
  const content = String(payload.content ?? "").trim();
  if (!content) {
    throw new HttpError("empty reply");
  }
  const html = String(payload.html ?? "");
  if (content.length > CHAT_ANSWER_MAX || html.length > CHAT_HTML_MAX) {
    throw new HttpError("reply too long", 413);
  }
  return { id: chatMessageId(payload), content, html, note: text(payload.note, 500) };
}

function validateFileRequest(payload) {
  return {
    ...validateIdentifier(payload),
    journal: text(payload.journal, 40),
    title: text(payload.title, 500),
  };
}

function validateFileUpdate(payload) {
  const status = text(payload.status, 20);
  if (!FILE_UPDATE_STATUSES.has(status)) {
    throw new HttpError("bad file status");
  }
  return {
    ...articleIdentifier(payload),
    status,
    note: text(payload.note, 500),
    abstract: text(payload.abstract, ABSTRACT_MAX),
  };
}

function nonNegativeInteger(value, label) {
  const number = Number(value ?? 0);
  if (!Number.isSafeInteger(number) || number < 0) {
    throw new HttpError(`bad ${label}`);
  }
  return number;
}

function chatMessageId(payload) {
  const id = nonNegativeInteger(payload.id, "message id");
  if (id < 1) {
    throw new HttpError("bad message id");
  }
  return id;
}

function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function htmlPage(title, body, status = 200) {
  const page = `<!doctype html><html lang="zh-Hant"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${escapeHtml(title)}</title>
<style>body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang TC","Microsoft JhengHei",sans-serif;background:#fafafa;color:#1a1a1a;margin:0;padding:24px 16px;line-height:1.65}main{max-width:640px;margin:0 auto;background:#fff;border:1px solid #e5e5e5;border-radius:8px;padding:22px}h1{font-size:22px;margin:0 0 12px}.meta{color:#666;font-size:14px;margin:8px 0 16px}label{display:block;font-weight:600;margin:14px 0 6px}input{box-sizing:border-box;width:100%;font:inherit;padding:10px;border:1px solid #ccc;border-radius:6px}button{font:inherit;background:#0b5fff;color:#fff;border:0;border-radius:6px;padding:9px 14px;margin-top:16px}a{color:#0b5fff;text-decoration:none}@media(prefers-color-scheme:dark){body{background:#1a1a1a;color:#e8e8e8}main{background:#242424;border-color:#333}.meta{color:#999}input{background:#1a1a1a;color:#e8e8e8;border-color:#444}}</style>
</head><body><main>${body}</main></body></html>`;
  return new Response(page, {
    status,
    headers: { "Content-Type": "text/html; charset=utf-8" },
  });
}

function jsonResponse(payload, status = 200) {
  return Response.json(payload, { status });
}

async function parsePayload(request) {
  const raw = (await request.text()).trim();
  if (!raw) {
    return {};
  }
  if (raw.startsWith("{")) {
    try {
      return JSON.parse(raw);
    } catch {
      throw new HttpError("bad json");
    }
  }
  return Object.fromEntries(new URLSearchParams(raw));
}

async function secretsEqual(actual, expected) {
  if (!expected || expected === "CHANGE_ME") {
    return false;
  }
  const encoder = new TextEncoder();
  const [left, right] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(String(actual ?? ""))),
    crypto.subtle.digest("SHA-256", encoder.encode(String(expected))),
  ]);
  const a = new Uint8Array(left);
  const b = new Uint8Array(right);
  let difference = a.length ^ b.length;
  for (let index = 0; index < Math.min(a.length, b.length); index += 1) {
    difference |= a[index] ^ b[index];
  }
  return difference === 0;
}

async function requireSecret(actual, expected, label) {
  if (!expected || expected === "CHANGE_ME") {
    throw new HttpError(`${label} not configured`, 503);
  }
  if (!(await secretsEqual(actual, expected))) {
    throw new HttpError("unauthorized", 401);
  }
}

async function requireAccess(request, env) {
  const teamDomain = text(env.TEAM_DOMAIN, 255);
  const audience = text(env.POLICY_AUD, 128);
  if (!teamDomain || !audience) {
    throw new HttpError("Cloudflare Access verification not configured", 503);
  }
  const token = request.headers.get("Cf-Access-Jwt-Assertion") || "";
  if (!token) {
    throw new HttpError("Cloudflare Access assertion missing", 401);
  }

  const issuer = `https://${teamDomain}`;
  const jwksUrl = `${issuer}/cdn-cgi/access/certs`;
  if (!accessKeySet || accessKeySetUrl !== jwksUrl) {
    accessKeySet = createRemoteJWKSet(new URL(jwksUrl));
    accessKeySetUrl = jwksUrl;
  }
  try {
    await jwtVerify(token, accessKeySet, { issuer, audience });
  } catch {
    throw new HttpError("invalid Cloudflare Access assertion", 401);
  }
}

async function reserveWrite(env) {
  const limit = Number.parseInt(env.MAX_DAILY_WRITES || "300", 10);
  if (!Number.isFinite(limit) || limit < 1) {
    throw new HttpError("invalid MAX_DAILY_WRITES", 503);
  }
  const day = new Date().toISOString().slice(0, 10);
  const result = await env.DB.prepare(
    `INSERT INTO daily_write_counters (day, count) VALUES (?1, 1)
     ON CONFLICT(day) DO UPDATE SET count = count + 1
     RETURNING count`,
  ).bind(day).first();
  if (!result || Number(result.count) > limit) {
    throw new HttpError("daily write limit exceeded", 429);
  }
}

async function upsertFeedback(env, row) {
  await reserveWrite(env);
  const now = new Date().toISOString();
  await env.DB.prepare(
    `INSERT INTO feedback
       (ts, week, identifier, pmid, doi, journal, title, verdict, note)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
     ON CONFLICT(week, identifier) DO UPDATE SET
       ts = excluded.ts,
       pmid = excluded.pmid,
       doi = excluded.doi,
       journal = excluded.journal,
       title = excluded.title,
       verdict = excluded.verdict,
       note = excluded.note`,
  ).bind(
    now, row.week, row.identifier, row.pmid, row.doi,
    row.journal, row.title, row.verdict, row.note,
  ).run();
  return "stored";
}

async function upsertAppraisalRequest(env, row) {
  await reserveWrite(env);
  const now = new Date().toISOString();
  await env.DB.prepare(
    `INSERT INTO appraisal_requests
       (ts, week, identifier, pmid, doi, journal, title, status, note)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
     ON CONFLICT(week, identifier) DO UPDATE SET
       ts = excluded.ts,
       pmid = excluded.pmid,
       doi = excluded.doi,
       journal = excluded.journal,
       title = excluded.title,
       status = excluded.status,
       note = excluded.note`,
  ).bind(
    now, row.week, row.identifier, row.pmid, row.doi,
    row.journal, row.title, row.status, row.note,
  ).run();
  return "stored";
}

async function updateAppraisalRequestStatus(env, row) {
  await reserveWrite(env);
  const result = await env.DB.prepare(
    `UPDATE appraisal_requests
     SET status = ?1, note = ?2
     WHERE week = ?3 AND identifier = ?4`,
  ).bind(row.status, row.note, row.week, row.identifier).run();
  if (!result.success || Number(result.meta?.changes || 0) < 1) {
    throw new HttpError("appraisal request not found", 404);
  }
  return "updated";
}

async function appraisalStatuses(env, week) {
  if (!WEEK_RE.test(week)) {
    throw new HttpError("bad week");
  }
  const result = await env.DB.prepare(
    `SELECT ts, week, identifier, pmid, doi, status, note
     FROM appraisal_requests
     WHERE week = ?1
     ORDER BY ts`,
  ).bind(week).all();
  return result.results || [];
}

async function feedbackVerdicts(env, week) {
  if (!WEEK_RE.test(week)) {
    throw new HttpError("bad week");
  }
  const result = await env.DB.prepare(
    `SELECT identifier, pmid, doi, verdict
     FROM feedback
     WHERE week = ?1`,
  ).bind(week).all();
  return result.results || [];
}

function workerOnline(result) {
  const lastSeen = Date.parse(result.results?.[0]?.last_seen || "");
  return Date.now() - lastSeen < CHAT_ONLINE_WINDOW_MS;
}

async function isWorkerOnline(env) {
  return workerOnline(
    await env.DB.prepare("SELECT last_seen FROM chat_worker WHERE id = 1").all(),
  );
}

async function hasStoredContext(env, identifier, fileRow) {
  if (env.FILES) {
    const key = contextKey(identifier);
    const meta = typeof env.FILES.head === "function"
      ? await env.FILES.head(key)
      : await env.FILES.get(key);
    if (meta) {
      return true;
    }
  }
  return Boolean(fileRow?.status === "unavailable" && fileRow?.abstract);
}

async function chatThread(env, identifier) {
  const [messages, worker, files] = await env.DB.batch([
    env.DB.prepare(
      `SELECT id, ts, role, content, html, status, note, reply_to, retry_after
       FROM chat_messages
       WHERE identifier = ?1
       ORDER BY id`,
    ).bind(identifier),
    env.DB.prepare("SELECT last_seen FROM chat_worker WHERE id = 1"),
    env.DB.prepare(
      "SELECT status, abstract FROM article_files WHERE identifier = ?1",
    ).bind(identifier),
  ]);
  const hasContext = await hasStoredContext(env, identifier, files.results?.[0] || null);
  const online = workerOnline(worker);
  const direct = Boolean(env.GEMINI_API_KEY && hasContext);
  const messageRows = messages.results || [];
  const open = messageRows.find(
    (row) => row.role === "user" && !["done", "failed"].includes(row.status),
  );
  const due = Boolean(open && open.retry_after <= Date.now() / 1000);
  return {
    rows: messageRows.map(({ retry_after: _lease, ...row }) => row),
    worker_online: online,
    has_context: hasContext,
    direct_chat: direct,
    // Gemini is still answering, possibly for a page that was closed since.
    direct_active: Boolean(open && open.status === "processing" && !due),
    // Waiting for a Mac that is away, while Gemini could be asked instead.
    stalled: due && !online && direct,
  };
}

async function insertChatQuestion(env, row) {
  await reserveWrite(env);
  // One open question per article: answers are generated in order and each
  // sees the earlier ones as history.
  const result = await env.DB.prepare(
    `INSERT INTO chat_messages
       (ts, week, identifier, pmid, doi, journal, title, role, content, status)
     SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, 'user', ?8, 'pending'
     WHERE NOT EXISTS (
       SELECT 1 FROM chat_messages
       WHERE identifier = ?3 AND status IN ${CHAT_OPEN_STATUSES}
     )`,
  ).bind(
    new Date().toISOString(), row.week, row.identifier, row.pmid, row.doi,
    row.journal, row.title, row.content,
  ).run();
  if (Number(result.meta?.changes || 0) < 1) {
    throw new HttpError("previous question still open", 409);
  }
}

async function retryChatQuestion(env, id) {
  await reserveWrite(env);
  const result = await env.DB.prepare(
    `UPDATE chat_messages
     SET status = 'pending', note = '', attempts = 0, retry_after = 0
     WHERE id = ?1 AND role = 'user' AND status = 'failed'
       AND NOT EXISTS (
         SELECT 1 FROM chat_messages AS other
         WHERE other.identifier = chat_messages.identifier
           AND other.status IN ${CHAT_OPEN_STATUSES}
       )`,
  ).bind(id).run();
  if (Number(result.meta?.changes || 0) < 1) {
    throw new HttpError("question cannot be retried", 409);
  }
}

async function clearChatThread(env, identifier) {
  await reserveWrite(env);
  await env.DB.prepare("DELETE FROM chat_messages WHERE identifier = ?1")
    .bind(identifier).run();
}

function fileKey(identifier) {
  return `${encodeURIComponent(identifier)}.pdf`;
}

function contextKey(identifier) {
  return `context/${encodeURIComponent(identifier)}.json`;
}

function decodeContextKey(key) {
  if (!String(key || "").startsWith("context/") || !String(key).endsWith(".json")) {
    return null;
  }
  try {
    return decodeURIComponent(key.slice("context/".length, -".json".length));
  } catch {
    return null;
  }
}

async function storeContext(request, env, identifier) {
  const contentType = (request.headers.get("Content-Type") || "").toLowerCase();
  if (!contentType.startsWith("application/json")) {
    throw new HttpError("expected application/json", 415);
  }
  const bodyText = await request.text();
  if (new TextEncoder().encode(bodyText).byteLength > CONTEXT_MAX_BYTES) {
    throw new HttpError("context payload too large", 413);
  }
  let parsed;
  try {
    parsed = JSON.parse(bodyText);
  } catch {
    throw new HttpError("bad json");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new HttpError("invalid context payload");
  }
  const updatedAt = text(parsed.updated_at || new Date().toISOString(), 64);
  await env.FILES.put(contextKey(identifier), bodyText, {
    httpMetadata: { contentType: "application/json; charset=utf-8" },
    customMetadata: { identifier, updated_at: updatedAt },
  });
}

async function listContextKeys(env) {
  if (!env.FILES || typeof env.FILES.list !== "function") {
    return [];
  }
  const keys = [];
  let cursor;
  while (true) {
    const page = await env.FILES.list({
      prefix: "context/",
      cursor,
      include: ["customMetadata"],
    });
    for (const object of page.objects || []) {
      const identifier = decodeContextKey(object.key);
      if (!identifier) continue;
      keys.push({
        identifier,
        updated_at: object.customMetadata?.updated_at || "",
        size: Number(object.size || 0),
      });
    }
    if (!page.truncated || !page.cursor) {
      break;
    }
    cursor = page.cursor;
  }
  return keys;
}

async function loadArticleContext(env, identifier, fallbackRow = {}) {
  if (env.FILES) {
    const object = await env.FILES.get(contextKey(identifier));
    if (object) {
      const raw = typeof object.text === "function"
        ? await object.text()
        : await new Response(object.body).text();
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === "object") {
        return {
          basis: parsed.basis || (parsed.fulltext ? "依據：全文" : "依據：僅摘要（全文無法取得）"),
          ...parsed,
        };
      }
    }
  }
  const fileRow = await env.DB.prepare(
    `SELECT week, pmid, doi, journal, title, status, abstract
     FROM article_files
     WHERE identifier = ?1`,
  ).bind(identifier).first();
  if (fileRow?.status === "unavailable" && fileRow.abstract) {
    return {
      identifier,
      week: fileRow.week || fallbackRow.week || "",
      article: {
        title: fileRow.title || fallbackRow.title || "",
        journal: fileRow.journal || fallbackRow.journal || "",
        pmid: fileRow.pmid || fallbackRow.pmid || "",
        doi: fileRow.doi || fallbackRow.doi || "",
        abstract: fileRow.abstract,
      },
      fulltext: "",
      fulltext_tried_at: "file request",
      appraisal: "",
      supplements: [],
      basis: "依據：僅摘要（全文無法取得）",
    };
  }
  return null;
}

async function loadChatHistory(env, identifier, beforeId) {
  const result = await env.DB.prepare(
    `SELECT role, content
     FROM chat_messages
     WHERE identifier = ?1 AND id < ?2 AND status = 'done'
     ORDER BY id`,
  ).bind(identifier, beforeId).all();
  return result.results || [];
}

function directStreamLease() {
  return Math.floor(Date.now() / 1000) + DIRECT_STREAM_LEASE_SECONDS;
}

async function renewDirectStreamLease(env, id) {
  await env.DB.prepare(
    `UPDATE chat_messages SET retry_after = ?1
     WHERE id = ?2 AND status = 'processing'`,
  ).bind(directStreamLease(), id).run();
}

async function openDirectStreamQuestion(env, row, retryId, macOnline) {
  await reserveWrite(env);
  const leaseUntil = directStreamLease();
  if (retryId) {
    const updated = await env.DB.prepare(
      `UPDATE chat_messages
       SET status = 'processing', note = '正在連線 Gemini…', attempts = 1, retry_after = ?1
       WHERE id = ?2 AND role = 'user'
         AND (status = 'failed'
              OR (?3 = 0 AND status IN ${CHAT_OPEN_STATUSES} AND retry_after <= ?4))
         AND NOT EXISTS (
           SELECT 1 FROM chat_messages AS other
           WHERE other.identifier = chat_messages.identifier
             AND other.id <> chat_messages.id
             AND other.status IN ${CHAT_OPEN_STATUSES}
         )`,
    ).bind(leaseUntil, retryId, macOnline ? 1 : 0, Math.floor(Date.now() / 1000)).run();
    if (Number(updated.meta?.changes || 0) < 1) {
      throw new HttpError("question cannot be retried", 409);
    }
    const history = await loadChatHistory(env, row.identifier, retryId);
    return { id: retryId, content: row.content, history };
  }

  const inserted = await env.DB.prepare(
    `INSERT INTO chat_messages
       (ts, week, identifier, pmid, doi, journal, title, role, content, status,
        note, attempts, retry_after)
     SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, 'user', ?8, 'processing',
            '正在連線 Gemini…', 1, ?9
     WHERE NOT EXISTS (
       SELECT 1 FROM chat_messages
       WHERE identifier = ?3 AND status IN ${CHAT_OPEN_STATUSES}
     )
     RETURNING id`,
  ).bind(
    new Date().toISOString(), row.week, row.identifier, row.pmid, row.doi,
    row.journal, row.title, row.content, leaseUntil,
  ).first();
  if (!inserted?.id) {
    throw new HttpError("previous question still open", 409);
  }
  const history = await loadChatHistory(env, row.identifier, inserted.id);
  return { id: Number(inserted.id), content: row.content, history };
}

async function handleChatStream(request, env, ctx, payload) {
  requireSameOrigin(request);
  const retryId = payload.retry_id ? chatMessageId({ id: payload.retry_id }) : 0;
  let row;
  if (retryId) {
    const existing = await env.DB.prepare(
      `SELECT id, week, identifier, pmid, doi, journal, title, content, status
       FROM chat_messages
       WHERE id = ?1 AND role = 'user'`,
    ).bind(retryId).first();
    if (!existing || existing.status === "done") {
      throw new HttpError("question cannot be retried", 409);
    }
    row = existing;
  } else {
    row = validateChatQuestion(payload);
  }

  const apiKey = String(env.GEMINI_API_KEY || "").trim();
  const context = apiKey ? await loadArticleContext(env, row.identifier, row) : null;
  const macOnline = await isWorkerOnline(env);
  // Only the Mac can download a PDF, so it gets one try at a missing full text
  // before Gemini answers from the abstract and the appraisal.
  const macShouldFetch = Boolean(
    context && !context.fulltext && !context.fulltext_tried_at && macOnline,
  );
  if (!apiKey || !context || macShouldFetch) {
    if (retryId) {
      await retryChatQuestion(env, retryId);
      return jsonResponse({ ok: true, mode: "queued", id: retryId });
    }
    await insertChatQuestion(env, row);
    return jsonResponse({ ok: true, mode: "queued" });
  }

  const opened = await openDirectStreamQuestion(env, row, retryId, macOnline);
  const model = text(env.GEMINI_CHAT_MODEL || DEFAULT_GEMINI_MODEL, 80);
  const thinkingLevel = text(env.GEMINI_CHAT_THINKING ?? DEFAULT_GEMINI_THINKING, 20);
  const basis = text(context.basis || "依據：全文", 120);

  const { readable, writable } = new TransformStream();
  const writer = writable.getWriter();
  const encoder = new TextEncoder();
  let clientClosed = false;

  // Never wait for the reader: after the page is closed a write stays pending
  // forever, and the answer would be lost with it.
  const sendEvent = (event, data) => {
    if (clientClosed) return;
    writer.write(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`))
      .catch(() => { clientClosed = true; });
  };

  const pump = (async () => {
    const renewal = setInterval(() => {
      renewDirectStreamLease(env, opened.id).catch((error) => {
        console.warn(`lease renewal failed: ${error?.message}`);
      });
    }, DIRECT_STREAM_RENEW_MS);
    try {
      sendEvent("start", { id: opened.id, basis, model });
      const result = await streamGeminiAnswer({
        apiKey,
        model,
        thinkingLevel,
        context,
        history: opened.history,
        questionContent: opened.content,
        fetchImpl: env._geminiFetch || fetch,
        linkFetchImpl: env._linkFetch || fetch,
        idleTimeoutMs: env._idleTimeoutMs,
        onStatus: async (note) => sendEvent("status", { note }),
        onDelta: async (delta) => sendEvent("delta", { text: delta }),
      });
      const content = result.content.slice(0, CHAT_ANSWER_MAX);
      const html = renderMarkdown(content).slice(0, CHAT_HTML_MAX);
      const note = `${basis} · ${result.model}${result.incomplete ? " · 未完成" : ""}`;
      try {
        await insertChatReply(env, { id: opened.id, content, html, note });
      } catch (error) {
        if (!(error instanceof HttpError && error.status === 404)) {
          throw error;
        }
      }
      sendEvent("done", { id: opened.id, content, html, note });
    } catch (error) {
      // No answer from Gemini: hand the question to claude on the Mac.
      const reason = error instanceof GeminiApiError
        ? error.message
        : `Gemini 回答時發生錯誤（${error?.message || "internal error"}）`;
      const note = text(`${reason}，改由本機 Claude 回答。`, 500);
      console.error(`question ${opened.id} handed to the Mac: ${reason}`);
      try {
        await updateChatQuestion(env, {
          id: opened.id, status: "pending", note, attempts: 0, retryAfter: 0,
        });
        sendEvent("handoff", { id: opened.id, note });
      } catch (updateError) {
        // 404: the thread was cleared while streaming.
        if (!(updateError instanceof HttpError && updateError.status === 404)) {
          console.error(`handoff of question ${opened.id} failed: ${updateError?.message}`);
        }
        sendEvent("error", { id: opened.id, error: reason });
      }
    } finally {
      clearInterval(renewal);
      writer.close().catch(() => {});
    }
  })();

  if (ctx && typeof ctx.waitUntil === "function") {
    ctx.waitUntil(pump);
  }

  return new Response(readable, {
    status: 200,
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-store",
      "X-Accel-Buffering": "no",
    },
  });
}

async function fileStatus(env, identifier) {
  const [files, worker] = await env.DB.batch([
    env.DB.prepare(
      `SELECT status, note, abstract FROM article_files WHERE identifier = ?1`,
    ).bind(identifier),
    env.DB.prepare("SELECT last_seen FROM chat_worker WHERE id = 1"),
  ]);
  return { file: files.results?.[0] || null, worker_online: workerOnline(worker) };
}

async function requestFile(env, row) {
  await reserveWrite(env);
  // Asking again only restarts a failed fetch.
  await env.DB.prepare(
    `INSERT INTO article_files
       (identifier, ts, week, pmid, doi, journal, title, status)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'pending')
     ON CONFLICT(identifier) DO UPDATE SET
       ts = excluded.ts, week = excluded.week, status = 'pending', note = ''
     WHERE article_files.status = 'unavailable'`,
  ).bind(
    row.identifier, new Date().toISOString(), row.week, row.pmid, row.doi,
    row.journal, row.title,
  ).run();
}

async function updateFile(env, row) {
  const result = await env.DB.prepare(
    `UPDATE article_files SET status = ?1, note = ?2, abstract = ?3
     WHERE identifier = ?4 AND status <> 'ready'`,
  ).bind(row.status, row.note, row.abstract, row.identifier).run();
  if (Number(result.meta?.changes || 0) < 1) {
    throw new HttpError("file request not found", 404);
  }
}

async function storeFile(request, env, identifier) {
  if (request.headers.get("Content-Type") !== "application/pdf") {
    throw new HttpError("expected application/pdf", 415);
  }
  await env.FILES.put(fileKey(identifier), request.body, {
    httpMetadata: { contentType: "application/pdf" },
  });
  await env.DB.prepare(
    "UPDATE article_files SET status = 'ready', note = '' WHERE identifier = ?1",
  ).bind(identifier).run();
}

async function serveFile(env, identifier) {
  const object = await env.FILES.get(fileKey(identifier));
  if (!object) {
    throw new HttpError("full text not stored", 404);
  }
  return new Response(object.body, {
    headers: {
      "Content-Type": "application/pdf",
      "Content-Disposition": "inline",
      "Cache-Control": "private, max-age=86400",
      // The reading page on this origin embeds the PDF in an iframe.
      "Content-Security-Policy": "frame-ancestors 'self'",
    },
  });
}

async function pollWaitingWork(env) {
  const now = Date.now();
  const [, waiting, files] = await env.DB.batch([
    env.DB.prepare(
      `INSERT INTO chat_worker (id, last_seen) VALUES (1, ?1)
       ON CONFLICT(id) DO UPDATE SET last_seen = excluded.last_seen
       WHERE chat_worker.last_seen < ?2`,
    ).bind(
      new Date(now).toISOString(),
      new Date(now - CHAT_HEARTBEAT_WRITE_MS).toISOString(),
    ),
    // 'processing' is included so work orphaned by a crash or restart is
    // offered again; the worker skips the rows it is already busy with.
    env.DB.prepare(
      `SELECT id, ts, week, identifier, pmid, doi, journal, title, content, attempts
       FROM chat_messages
       WHERE status IN ${CHAT_OPEN_STATUSES} AND retry_after <= ?1
       ORDER BY id
       LIMIT 5`,
    ).bind(Math.floor(now / 1000)),
    env.DB.prepare(
      `SELECT week, identifier, pmid, doi, journal, title
       FROM article_files
       WHERE status IN ('pending', 'processing')
       ORDER BY ts
       LIMIT 5`,
    ),
  ]);
  const questions = waiting.results || [];
  const work = { questions: [], files: files.results || [] };
  if (!questions.length) {
    return work;
  }
  const histories = await env.DB.batch(questions.map((question) => env.DB.prepare(
    `SELECT role, content FROM chat_messages
     WHERE identifier = ?1 AND id < ?2 AND status = 'done'
     ORDER BY id`,
  ).bind(question.identifier, question.id)));
  work.questions = questions.map((question, index) => ({
    ...question,
    history: histories[index].results || [],
  }));
  return work;
}

async function updateChatQuestion(env, row) {
  const result = await env.DB.prepare(
    `UPDATE chat_messages
     SET status = ?1, note = ?2, attempts = ?3, retry_after = ?4
     WHERE id = ?5 AND role = 'user' AND status <> 'done'`,
  ).bind(row.status, row.note, row.attempts, row.retryAfter, row.id).run();
  if (Number(result.meta?.changes || 0) < 1) {
    throw new HttpError("open question not found", 404);
  }
}

async function insertChatReply(env, row) {
  const [inserted] = await env.DB.batch([
    env.DB.prepare(
      `INSERT INTO chat_messages
         (ts, week, identifier, pmid, doi, journal, title, role, content, html,
          status, note, reply_to)
       SELECT ?1, week, identifier, pmid, doi, journal, title, 'assistant', ?2, ?3,
              'done', ?4, id
       FROM chat_messages
       WHERE id = ?5 AND role = 'user' AND status <> 'done'`,
    ).bind(new Date().toISOString(), row.content, row.html, row.note, row.id),
    env.DB.prepare(
      `UPDATE chat_messages
       SET status = 'done', note = '', retry_after = 0
       WHERE id = ?1 AND role = 'user'`,
    ).bind(row.id),
  ]);
  if (Number(inserted.meta?.changes || 0) < 1) {
    throw new HttpError("open question not found", 404);
  }
}

async function syncRows(env, table) {
  const result = await env.DB.prepare(
    `SELECT ts, week, pmid, doi, journal, title, ${table === "feedback" ? "verdict" : "status"}, note
     FROM ${table}
     ORDER BY ts`,
  ).all();
  return result.results || [];
}

function appraisalForm(request, payload) {
  const row = validateAppraisalRequest(payload);
  const identifier = row.pmid ? `PMID ${row.pmid}` : row.doi;
  const actionUrl = new URL(request.url);
  actionUrl.search = "";
  const body = `<h1>要求文獻評讀</h1>
<div class="meta">${escapeHtml(row.week)} · ${escapeHtml(identifier)}</div>
<p>${escapeHtml(row.title || "(no title)")}</p>
<form method="post" action="${escapeHtml(actionUrl.toString())}" target="_top">
<input type="hidden" name="action" value="request_appraisal">
<input type="hidden" name="week" value="${escapeHtml(row.week)}">
<input type="hidden" name="pmid" value="${escapeHtml(row.pmid)}">
<input type="hidden" name="doi" value="${escapeHtml(row.doi)}">
<input type="hidden" name="journal" value="${escapeHtml(row.journal)}">
<input type="hidden" name="title" value="${escapeHtml(row.title)}">
<p>此頁已由 Cloudflare Access 驗證。確認後，本機排程會下載全文並產生完整評讀。</p>
<button type="submit" autofocus>確認送出評讀請求</button>
</form>`;
  return htmlPage("要求文獻評讀", body);
}

function appraisalResultPage(row, status) {
  const identifier = row.pmid ? `PMID ${row.pmid}` : row.doi;
  return htmlPage(
    "已送出評讀請求",
    `<h1>已送出評讀請求</h1>
<div class="meta">${escapeHtml(row.week)} · ${escapeHtml(identifier)} · ${escapeHtml(status)}</div>
<p>${escapeHtml(row.title || "(no title)")}</p>
<p>本機完成下載與文獻評讀後，會用 Discord 傳送完整評讀連結。</p>`,
  );
}

// Browser-originated chat and full-text writes. The Access cookie alone would also be sent
// on a cross-site POST, so require the page to be on this Worker's origin.
function requireSameOrigin(request) {
  const origin = request.headers.get("Origin");
  if (origin && origin !== new URL(request.url).origin) {
    throw new HttpError("cross-origin request rejected", 403);
  }
}

const PANEL_ACTIONS = {
  chat_send: (env, payload) => insertChatQuestion(env, validateChatQuestion(payload)),
  chat_retry: (env, payload) => retryChatQuestion(env, chatMessageId(payload)),
  chat_clear: (env, payload) => clearChatThread(env, articleIdentifier(payload).identifier),
  fulltext_request: (env, payload) => requestFile(env, validateFileRequest(payload)),
};

const LOCAL_WORKER_ACTIONS = {
  chat_poll: (env) => pollWaitingWork(env),
  chat_update: (env, payload) => updateChatQuestion(env, validateChatUpdate(payload)),
  chat_reply: (env, payload) => insertChatReply(env, validateChatReply(payload)),
  fulltext_update: (env, payload) => updateFile(env, validateFileUpdate(payload)),
};

async function handlePost(request, env, ctx) {
  const payload = await parsePayload(request);
  if (payload.action === "chat_stream") {
    return handleChatStream(request, env, ctx, payload);
  }
  if (Object.hasOwn(PANEL_ACTIONS, payload.action)) {
    requireSameOrigin(request);
    await PANEL_ACTIONS[payload.action](env, payload);
    return jsonResponse({ ok: true });
  }
  if (Object.hasOwn(LOCAL_WORKER_ACTIONS, payload.action)) {
    await requireSecret(payload.token, env.SYNC_TOKEN, "sync token");
    const result = await LOCAL_WORKER_ACTIONS[payload.action](env, payload);
    return jsonResponse({ ok: true, ...result });
  }
  if (payload.action === "sync" || payload.action === "sync_appraisal_requests") {
    await requireSecret(payload.token, env.SYNC_TOKEN, "sync token");
    const table = payload.action === "sync" ? "feedback" : "appraisal_requests";
    return jsonResponse({ ok: true, rows: await syncRows(env, table) });
  }
  if (payload.action === "update_appraisal_request") {
    await requireSecret(payload.token, env.SYNC_TOKEN, "sync token");
    const row = validateAppraisalStatusUpdate(payload);
    const status = await updateAppraisalRequestStatus(env, row);
    return jsonResponse({ ok: true, status });
  }
  if (payload.action === "request_appraisal") {
    const row = validateAppraisalRequest(payload);
    await upsertAppraisalRequest(env, row);
    return appraisalResultPage(row, "評讀中");
  }
  const row = validateFeedback(payload);
  const status = await upsertFeedback(env, row);
  return jsonResponse({ ok: true, status });
}

function securityHeaders() {
  return {
    "Cache-Control": "no-store",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
  };
}

function withHeaders(response, headers) {
  const merged = new Headers(response.headers);
  for (const [name, value] of Object.entries(headers)) {
    if (!merged.has(name)) {
      merged.set(name, value);
    }
  }
  return new Response(response.body, { status: response.status, headers: merged });
}

async function handle(request, env, ctx) {
  const url = new URL(request.url);
  if (url.pathname !== "/api" && !url.pathname.startsWith("/api/")) {
    throw new HttpError("not found", 404);
  }
  await requireAccess(request, env);
  return route(request, env, url, ctx);
}

async function route(request, env, url, ctx) {
  if (request.method === "OPTIONS") {
    return new Response(null, { status: 204 });
  }
  if (request.method === "POST") {
    return handlePost(request, env, ctx);
  }
  if (request.method === "PUT" && url.searchParams.get("view") === "fulltext") {
    const token = (request.headers.get("Authorization") || "").replace(/^Bearer /, "");
    await requireSecret(token, env.SYNC_TOKEN, "sync token");
    const { identifier } = articleIdentifier(Object.fromEntries(url.searchParams));
    await storeFile(request, env, identifier);
    return jsonResponse({ ok: true });
  }
  if (request.method === "PUT" && url.searchParams.get("view") === "context") {
    const token = (request.headers.get("Authorization") || "").replace(/^Bearer /, "");
    await requireSecret(token, env.SYNC_TOKEN, "sync token");
    const { identifier } = articleIdentifier(Object.fromEntries(url.searchParams));
    await storeContext(request, env, identifier);
    return jsonResponse({ ok: true });
  }
  if (request.method === "GET") {
    if (url.searchParams.get("view") === "context_keys") {
      const token = (request.headers.get("Authorization") || "").replace(/^Bearer /, "");
      await requireSecret(token, env.SYNC_TOKEN, "sync token");
      return jsonResponse({ ok: true, keys: await listContextKeys(env) });
    }
    if (url.searchParams.get("view") === "appraisal_statuses") {
      const week = text(url.searchParams.get("week"), 12);
      return jsonResponse({ ok: true, rows: await appraisalStatuses(env, week) });
    }
    if (url.searchParams.get("view") === "feedback") {
      const week = text(url.searchParams.get("week"), 12);
      return jsonResponse({ ok: true, rows: await feedbackVerdicts(env, week) });
    }
    if (url.searchParams.get("view") === "chat") {
      const { identifier } = articleIdentifier(Object.fromEntries(url.searchParams));
      return jsonResponse({ ok: true, ...(await chatThread(env, identifier)) });
    }
    if (url.searchParams.get("view") === "fulltext_status") {
      const { identifier } = articleIdentifier(Object.fromEntries(url.searchParams));
      return jsonResponse({ ok: true, ...(await fileStatus(env, identifier)) });
    }
    if (url.searchParams.get("view") === "fulltext") {
      const { identifier } = articleIdentifier(Object.fromEntries(url.searchParams));
      return serveFile(env, identifier);
    }
    if (url.searchParams.get("view") === "appraise" || url.searchParams.get("action") === "appraise") {
      return appraisalForm(request, Object.fromEntries(url.searchParams));
    }
    return jsonResponse({ ok: true, service: "journal-fetcher-relay" });
  }
  throw new HttpError("method not allowed", 405);
}

export default {
  async fetch(request, env, ctx) {
    let response;
    try {
      response = await handle(request, env, ctx);
    } catch (error) {
      const status = error instanceof HttpError ? error.status : 500;
      const message = error instanceof HttpError ? error.message : "internal error";
      const isAppraisalForm = request.method === "POST"
        && (request.headers.get("Content-Type") || "").includes("application/x-www-form-urlencoded");
      response = isAppraisalForm
        ? htmlPage(
          "評讀請求失敗",
          `<h1>評讀請求失敗</h1><p>${escapeHtml(message)}</p><p><a href="javascript:history.back()">返回重試</a></p>`,
          status,
        )
        : jsonResponse({ ok: false, error: message }, status);
    }
    return withHeaders(response, securityHeaders());
  },
};

export const _test = {
  escapeHtml,
  normalizeDoi,
  appraisalForm,
  parsePayload,
  requireAccess,
  route,
  secretsEqual,
  validateAppraisalRequest,
  validateAppraisalStatusUpdate,
  validateFeedback,
};
