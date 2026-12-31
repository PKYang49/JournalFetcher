"""Local worker behind the article discussion panel.

Polls the Cloudflare relay for questions typed into the panel, answers them
with `claude -p` (weekly.article_chat) and posts the answers back. Also
fetches the original PDF when the reading page (docs/read.html) asks for one.
Runs as a launchd KeepAlive job (scripts/com.pokai.article-chat.plist); by hand:

  python3 -m weekly.chat_worker          # keep polling
  python3 -m weekly.chat_worker --once   # answer what is waiting, then exit

Claude-only like the rest of the weekly pipeline: on a usage limit the question
is deferred to the reported reset time and answered then, never handed to codex.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from dotenv import load_dotenv

from modules import claude_exec
from weekly import article_chat, chat_context, claude_auth_alert
from weekly.process_appraisal_requests import (
    APPRAISAL_RESET_BUFFER_SECONDS,
    APPRAISAL_RETRY_WAIT_SECONDS,
    AUTH_RETRY_WAIT_SECONDS,
    ROOT,
)
from weekly.relay_client import access_headers

IDLE_POLL_SECONDS = 5
# Follow-ups usually come within minutes of an answer; poll faster meanwhile.
ACTIVE_POLL_SECONDS = 2
ACTIVE_WINDOW_SECONDS = 5 * 60
MAX_BACKOFF_SECONDS = 5 * 60

MAX_ATTEMPTS = 3
ERROR_RETRY_SECONDS = 30
REPLY_POST_ATTEMPTS = 5


def _log(message: str) -> None:
    # One write per line: two threads log, and print() writes its newline
    # separately, which ran their lines together.
    sys.stdout.write(f"[chat] {message}\n")
    sys.stdout.flush()


class RelayUnavailable(RuntimeError):
    """Network trouble, or the relay itself failed. Worth retrying."""


class RelayRejected(RuntimeError):
    """The relay refused this request (4xx). Retrying will not help."""


class Relay:
    def __init__(self, url: str, token: str) -> None:
        self._url = url
        self._token = token

    def _request(self, label: str, method: str, *, timeout: int = 30, **kwargs) -> dict:
        try:
            # Access answers a bad service token with a redirect to its login
            # page; following it would look like a 200.
            response = requests.request(
                method, self._url, timeout=timeout, allow_redirects=False, **kwargs
            )
        except requests.RequestException as exc:
            raise RelayUnavailable(f"{label}: {type(exc).__name__}") from exc
        if 400 <= response.status_code < 500:
            raise RelayRejected(f"{label}: {response.status_code} {response.text[:200]}")
        if response.status_code != 200:
            raise RelayUnavailable(f"{label}: HTTP {response.status_code}")
        return response.json()

    def call(self, action: str, **payload: object) -> dict:
        return self._request(
            action, "POST", headers=access_headers(),
            json={"action": action, "token": self._token, **payload},
        )

    def poll(self) -> tuple[list[dict], list[dict]]:
        """Return (open questions, open full-text requests)."""
        work = self.call("chat_poll")
        return list(work.get("questions", [])), list(work.get("files", []))

    def report_file(self, request: dict, status: str, note: str, *, abstract: str = "") -> None:
        self.call(
            "fulltext_update", pmid=request["pmid"], doi=request["doi"],
            status=status, note=note, abstract=abstract,
        )

    def upload_pdf(self, request: dict, pdf: Path) -> None:
        self._request(
            "fulltext upload", "PUT", timeout=300, data=pdf.read_bytes(),
            params={"view": "fulltext", "pmid": request["pmid"], "doi": request["doi"]},
            headers={
                **access_headers(),
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/pdf",
            },
        )

    def upload_context(self, request: dict, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self._request(
            "context upload", "PUT", timeout=120, data=body,
            params={"view": "context", "pmid": request["pmid"], "doi": request["doi"]},
            headers={
                **access_headers(),
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/json; charset=utf-8",
            },
        )

    def report(
        self, question: dict, status: str, note: str, *, attempts: int, retry_after: int = 0
    ) -> None:
        self.call(
            "chat_update", id=question["id"], status=status, note=note,
            attempts=attempts, retry_after=retry_after,
        )

    def reply(self, question: dict, answer: str, note: str) -> None:
        """Post an answer, riding out short outages: it took minutes to make."""
        for attempt in range(1, REPLY_POST_ATTEMPTS + 1):
            try:
                self.call(
                    "chat_reply", id=question["id"], content=answer,
                    html=article_chat.render_answer(answer), note=note,
                )
                return
            except RelayUnavailable:
                if attempt == REPLY_POST_ATTEMPTS:
                    raise
                time.sleep(2**attempt)


def _handle_limit(relay: Relay, question: dict, exc: claude_exec.ClaudeLimitError) -> None:
    wait, _reset_at = claude_exec.retry_wait_seconds(
        str(exc),
        fallback_seconds=APPRAISAL_RETRY_WAIT_SECONDS,
        buffer_seconds=APPRAISAL_RESET_BUFFER_SECONDS,
    )
    resume = datetime.now(ZoneInfo("Asia/Taipei")) + timedelta(seconds=wait)
    relay.report(
        question, "deferred",
        f"Claude 用量達上限，約 {resume:%m/%d %H:%M} 後自動回答。",
        attempts=question["attempts"], retry_after=int(time.time() + wait),
    )


def _handle_auth(relay: Relay, question: dict, exc: claude_exec.ClaudeAuthError) -> None:
    relay.report(
        question, "deferred", "本機 Claude 登入已過期，重新登入後會自動回答。",
        attempts=question["attempts"],
        retry_after=int(time.time() + AUTH_RETRY_WAIT_SECONDS),
    )
    claude_auth_alert.report_auth_expired("文章討論", str(exc), 1)


def _context_after_download(sources: article_chat.ArticleSources, week: str) -> dict:
    """Context bundle, marked when this Mac could not get the full text either.

    Without the mark the Cloudflare Worker keeps sending questions about the
    article here for another download attempt.
    """
    payload = chat_context.build_context_payload(sources, week=week)
    if not payload["fulltext"]:
        payload["fulltext_tried_at"] = payload["updated_at"]
    return payload


def process_question(relay: Relay, question: dict) -> None:
    """Answer one question, or record why it is waiting / failed."""
    label = f"#{question['id']} {question['identifier']}"
    attempts = int(question["attempts"]) + 1
    if attempts > MAX_ATTEMPTS:
        # Only reached when earlier attempts died without reporting.
        relay.report(question, "failed", "回答程序多次中斷。", attempts=attempts)
        return
    _log(f"{label}: attempt {attempts}: {question['title'][:70]}")
    started = time.monotonic()
    relay.report(question, "processing", "正在準備文章…", attempts=attempts)
    try:
        sources = article_chat.load_sources(
            question,
            on_progress=lambda note: relay.report(
                question, "processing", note, attempts=attempts
            ),
        )
        try:
            payload = _context_after_download(sources, str(question.get("week") or ""))
            relay.upload_context(question, payload)
        except Exception as exc:  # noqa: BLE001 - best-effort cache for future SSE turns
            _log(f"{label}: context upload skipped: {type(exc).__name__}")
        relay.report(question, "processing", "正在閱讀並回答…", attempts=attempts)
        answer = article_chat.answer_question(
            sources, question["history"], question["content"]
        )
    except claude_exec.ClaudeLimitError as exc:
        _log(f"{label}: usage limit ({str(exc)[:120]})")
        _handle_limit(relay, question, exc)
        return
    except claude_exec.ClaudeAuthError as exc:
        _log(f"{label}: claude login expired")
        _handle_auth(relay, question, exc)
        return
    except (RelayRejected, RelayUnavailable):
        raise
    except Exception as exc:  # noqa: BLE001 - tell the reader instead of hanging
        _log(f"{label}: {type(exc).__name__}: {str(exc)[:300]}")
        if attempts < MAX_ATTEMPTS:
            relay.report(
                question, "deferred", "回答時發生錯誤，稍後自動重試。",
                attempts=attempts, retry_after=int(time.time() + ERROR_RETRY_SECONDS),
            )
        else:
            relay.report(
                question, "failed", f"回答失敗：{type(exc).__name__}", attempts=attempts
            )
        return
    claude_auth_alert.clear_auth_blocked()
    relay.reply(question, answer, f"{sources.basis} · Claude")
    _log(f"{label}: answered in {time.monotonic() - started:.0f}s; {sources.basis}")


def process_file_request(relay: Relay, request: dict) -> None:
    """Fetch the original PDF for the reading page, or say why there is none."""
    label = f"PDF {request['identifier']}"
    _log(f"{label}: {request['title'][:70]}")
    relay.report_file(request, "processing", "正在取得原文…")
    article_chat.forget_failed_download(request)
    article, pdf = article_chat.obtain_pdf(
        request, on_progress=lambda note: relay.report_file(request, "processing", note)
    )
    if pdf is None:
        _log(f"{label}: no full text")
        relay.report_file(
            request, "unavailable", "無法自動下載全文，先顯示摘要。",
            abstract=str(article.get("abstract") or ""),
        )
        try:
            sources = article_chat.ArticleSources(
                article=article,
                fulltext="",
                fulltext_path=None,
                appraisal=article_chat._find_appraisal(article),
                supplement_files=article_chat._supplement_files(article),
            )
            payload = _context_after_download(sources, str(request.get("week") or ""))
            relay.upload_context(request, payload)
        except Exception as exc:  # noqa: BLE001
            _log(f"{label}: abstract context upload skipped: {type(exc).__name__}")
        return
    relay.upload_pdf(request, pdf)
    _log(f"{label}: stored {pdf.stat().st_size / 1e6:.1f} MB")
    try:
        fulltext_path = article_chat._fulltext_markdown(pdf, article_chat._cache_dir(request))
        sources = article_chat.ArticleSources(
            article=article,
            fulltext=fulltext_path.read_text(encoding="utf-8"),
            fulltext_path=fulltext_path,
            appraisal=article_chat._find_appraisal(article),
            supplement_files=article_chat._supplement_files(article),
        )
        payload = chat_context.build_context_payload(
            sources, week=str(request.get("week") or "")
        )
        relay.upload_context(request, payload)
        _log(f"{label}: context synced ({len(sources.fulltext):,} chars)")
    except Exception as exc:  # noqa: BLE001 - PDF is already stored; do not fail file request
        _log(f"{label}: context upload skipped: {type(exc).__name__}")


Handler = Callable[[Relay, dict], None]


class Dispatcher:
    """Runs questions and PDF requests side by side, one of each at a time,
    so opening an article is not held up by a long answer to another one."""

    def __init__(self, relay: Relay) -> None:
        self._relay = relay
        self._questions = ThreadPoolExecutor(1, thread_name_prefix="question")
        self._files = ThreadPoolExecutor(1, thread_name_prefix="file")
        self._busy: set[str] = set()

    def poll(self) -> bool:
        """Start whatever is newly waiting. Returns whether any work is open."""
        # Snapshot first: a job finishing during the poll is still listed in
        # its stale response and must not be started a second time.
        busy = set(self._busy)
        questions, files = self._relay.poll()
        for question in questions:
            self._start(f"question {question['id']}", busy, self._questions,
                        process_question, question)
        for request in files:
            self._start(f"file {request['identifier']}", busy, self._files,
                        process_file_request, request)
        return bool(questions or files)

    def _start(
        self, key: str, busy: set[str], pool: ThreadPoolExecutor, handler: Handler, row: dict
    ) -> None:
        if key in busy:
            return
        self._busy.add(key)
        pool.submit(handler, self._relay, row).add_done_callback(
            lambda done: self._finish(key, done)
        )

    def _finish(self, key: str, done: Future) -> None:
        error = done.exception()
        if error is not None:
            # A rejected call usually means the reader cleared the
            # conversation; anything still open comes back with the next poll.
            _log(f"{key} stopped: {type(error).__name__}: {str(error)[:300]}")
        self._busy.discard(key)

    def wait(self) -> None:
        self._questions.shutdown(wait=True)
        self._files.shutdown(wait=True)


def run_forever(dispatcher: Dispatcher) -> None:
    last_activity = 0.0
    failures = 0
    while True:
        try:
            if dispatcher.poll():
                last_activity = time.monotonic()
        except (RelayRejected, RelayUnavailable) as exc:
            failures += 1
            if failures == 1:
                _log(f"relay problem, backing off: {exc}")
            time.sleep(min(MAX_BACKOFF_SECONDS, IDLE_POLL_SECONDS * 2**min(failures, 6)))
            continue
        if failures:
            _log(f"relay reachable again after {failures} failed poll(s)")
            failures = 0
        active = last_activity and time.monotonic() - last_activity < ACTIVE_WINDOW_SECONDS
        time.sleep(ACTIVE_POLL_SECONDS if active else IDLE_POLL_SECONDS)


def main() -> int:
    parser = argparse.ArgumentParser(description="Answer questions from the article discussion panel.")
    parser.add_argument("--once", action="store_true", help="Answer waiting questions, then exit")
    args = parser.parse_args()

    load_dotenv(ROOT / ".env")
    url = os.getenv("FEEDBACK_ENDPOINT_URL", "").strip()
    token = os.getenv("FEEDBACK_SYNC_TOKEN", "").strip()
    if not url or not token:
        parser.error("FEEDBACK_ENDPOINT_URL and FEEDBACK_SYNC_TOKEN must be set")

    dispatcher = Dispatcher(Relay(url, token))
    if args.once:
        dispatcher.poll()
        dispatcher.wait()
        return 0
    _log("worker started")
    run_forever(dispatcher)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
