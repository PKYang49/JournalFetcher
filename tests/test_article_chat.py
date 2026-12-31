from __future__ import annotations

import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from modules.claude_exec import ClaudeAuthError, ClaudeLimitError
from modules.pubmed import is_review_or_guideline
from weekly import article_chat, chat_context, chat_worker, render

REVIEW = {"pmid": "43071397", "doi": "10.1001/jama.2026.21415", "title": "HCM: A Review.",
          "journal_key": "JAMA", "pub_type": "Review", "pub_types": ["Review"], "authors": []}


def sources(**overrides) -> article_chat.ArticleSources:
    fields = {"article": {"title": "T", "abstract": "ABSTRACT"}, "fulltext": "FULLTEXT",
              "fulltext_path": Path("/tmp/x/article.md"), "appraisal": "", "supplement_files": ()}
    return article_chat.ArticleSources(**{**fields, **overrides})


class EligibilityTests(unittest.TestCase):
    def test_which_articles_get_a_reading_page(self) -> None:
        cases = [
            ({"pub_type": "Review"}, True),
            ({"pub_type": "Systematic Review"}, True),
            ({"pub_type": "Guideline", "pub_types": ["Practice Guideline"]}, True),
            ({"pub_type": "Original", "title": "An expert consensus document"}, True),
            ({"pub_type": "Meta-Analysis"}, False),
            ({"pub_type": "Meta-Analysis", "title": "Guideline-directed therapy"}, False),
            ({"pub_type": "Systematic Review", "title": "A review and meta-analysis"}, False),
            ({"pub_type": "Meta-Analysis", "pub_types": ["Practice Guideline"]}, True),
            ({"pub_type": "RCT", "title": "Drug vs placebo"}, False),
        ]
        for article, expected in cases:
            with self.subTest(article=article):
                self.assertEqual(is_review_or_guideline(article), expected)


class PageMarkupTests(unittest.TestCase):
    def render(self, enabled: str, article: dict) -> str:
        with patch.dict(os.environ, {"JOURNAL_FETCHER_DISCUSSION": enabled}):
            return render.render_weekly([article], "2026-W53", [{"name": "JAMA", "count": 1}])

    def test_weekly_link_only_for_reviews_and_only_when_enabled(self) -> None:
        self.assertIn('href="read.html?week=2026-W53&amp;pmid=43071397', self.render("1", REVIEW))
        self.assertNotIn("read.html", self.render("", REVIEW))
        self.assertNotIn("read.html", self.render("1", {**REVIEW, "pub_type": "RCT"}))

    def test_panel_escapes_titles_and_hides_local_ids(self) -> None:
        panel = render.discussion_panel(
            {"pmid": "doi-11ea267763b8", "doi": "10.1/x", "title": 'A "<b>" title'}, "2026-W53", "a"
        )
        self.assertIn('data-pmid=""', panel)
        self.assertIn('data-title="A &quot;&lt;b&gt;&quot; title"', panel)
        self.assertEqual(render.discussion_panel({"pmid": "req-1", "title": "T"}, "2026-W53", "a"), "")


class PromptTests(unittest.TestCase):
    def test_full_text_inline_long_text_on_disk_missing_text_flagged(self) -> None:
        self.assertIn("<fulltext>\nFULLTEXT", article_chat.build_system_prompt(sources()))
        long = article_chat.build_system_prompt(
            sources(fulltext="x" * (article_chat.INLINE_CHAR_CAP + 1))
        )
        self.assertIn("/tmp/x/article.md", long)
        self.assertNotIn("<fulltext>", long)
        missing = sources(fulltext="", fulltext_path=None)
        self.assertIn("ABSTRACT", article_chat.build_system_prompt(missing))
        self.assertIn("僅摘要", missing.basis)

    def test_history_keeps_the_newest_turns(self) -> None:
        history = [{"role": "user", "content": "OLD" + "x" * article_chat.HISTORY_CHAR_CAP},
                   {"role": "assistant", "content": "RECENT"}]
        prompt = article_chat.build_user_prompt(history, "NEW")
        self.assertNotIn("OLD", prompt)
        self.assertLess(prompt.index("RECENT"), prompt.index("NEW"))

    def test_answers_cannot_inject_markup(self) -> None:
        html = article_chat.render_answer(
            "<script>x</script> ![p](https://e.example/p.png) [a](javascript:alert(1))\n\n|a|\n|-|\n|b<br>c<BR/>d|\n\n`<br>`"
        )
        self.assertNotIn("<script", html)
        self.assertNotIn("<img", html)
        self.assertNotIn('href="javascript', html)
        self.assertIn("<table>", html)
        self.assertEqual(html.count("<br"), 2)
        self.assertIn("<code>&lt;br&gt;</code>", html)


class FakeRelay:
    def __init__(self) -> None:
        self.reports: list[tuple] = []
        self.replies: list[tuple] = []
        self.files: list[tuple] = []
        self.contexts: list[dict] = []
        self.work: list[tuple[list, list]] = []

    def poll(self):
        return self.work.pop(0)

    def report(self, question, status, note, *, attempts, retry_after=0) -> None:
        self.reports.append((status, note, attempts, retry_after))

    def reply(self, question, answer, note) -> None:
        self.replies.append((answer, note))

    def report_file(self, request, status, note, *, abstract="") -> None:
        self.files.append((status, abstract))

    def upload_pdf(self, request, pdf) -> None:
        self.files.append(("uploaded", pdf.name))

    def upload_context(self, request, payload) -> None:
        self.contexts.append(payload)


def question(**overrides) -> dict:
    return {"id": 7, "identifier": "pmid:1", "week": "2026-W53", "pmid": "1", "doi": "",
            "title": "T", "content": "Q", "attempts": 0, "history": [], **overrides}


class WorkerTests(unittest.TestCase):
    def run_question(self, outcome, **overrides) -> FakeRelay:
        relay = FakeRelay()
        with (patch.object(article_chat, "load_sources", return_value=sources()),
              patch.object(article_chat, "answer_question", side_effect=[outcome]),
              patch.object(chat_worker.claude_auth_alert, "clear_auth_blocked"),
              patch.object(chat_worker.claude_auth_alert, "report_auth_expired") as alert):
            chat_worker.process_question(relay, question(**overrides))
        self.alert = alert
        return relay

    def test_answer_is_posted_with_its_basis(self) -> None:
        self.assertEqual(self.run_question("ANSWER").replies, [("ANSWER", "依據：全文 · Claude")])

    def test_usage_limit_and_login_wait_without_using_up_attempts(self) -> None:
        for error in (ClaudeLimitError("limit"), ClaudeAuthError("Not logged in")):
            with self.subTest(error=type(error).__name__):
                relay = self.run_question(error, attempts=2)
                status, _note, attempts, retry_after = relay.reports[-1]
                self.assertEqual((status, attempts), ("deferred", 2))
                self.assertGreater(retry_after, 0)
        self.alert.assert_called_once()

    def test_errors_retry_then_fail(self) -> None:
        self.assertEqual(self.run_question(RuntimeError("x")).reports[-1][0], "deferred")
        self.assertEqual(self.run_question(RuntimeError("x"), attempts=2).reports[-1][0], "failed")
        self.assertEqual(self.run_question("unused", attempts=3).reports, [("failed", "回答程序多次中斷。", 4, 0)])

    def test_pdf_request_uploads_or_falls_back_to_the_abstract(self) -> None:
        request = question()
        with tempfile.TemporaryDirectory() as folder:
            pdf = Path(folder) / "a.pdf"
            pdf.write_bytes(b"%PDF")
            for found, expected in ((pdf, ("uploaded", "a.pdf")), (None, ("unavailable", "ABS"))):
                relay = FakeRelay()
                with (patch.object(article_chat, "forget_failed_download"),
                      patch.object(article_chat, "obtain_pdf", return_value=({"abstract": "ABS", "pmid": "123456"}, found)),
                      patch.object(article_chat, "_fulltext_markdown", return_value=pdf),
                      patch.object(article_chat, "_find_appraisal", return_value=""),
                      patch.object(article_chat, "_supplement_files", return_value=())):
                    chat_worker.process_file_request(relay, request)
                self.assertEqual(relay.files[-1], expected)
                self.assertEqual(len(relay.contexts), 1)
                # Marked only when the download failed, so the Mac is not asked again.
                self.assertEqual("fulltext_tried_at" in relay.contexts[0], found is None)

    def test_question_without_full_text_marks_the_context(self) -> None:
        self.assertNotIn("fulltext_tried_at", self.run_question("A").contexts[0])
        missing = sources(fulltext="", fulltext_path=None)
        self.assertIn("fulltext_tried_at", chat_worker._context_after_download(missing, "2026-W53"))
        # The sync script never downloads, so its bundles must stay unmarked.
        self.assertNotIn("fulltext_tried_at", chat_context.build_context_payload(missing))

    def test_context_payload_includes_fulltext_appraisal_and_appendix_first(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            proto = Path(folder) / "protocol.txt"
            proto.write_text("PROTOCOL", encoding="utf-8")
            app = Path(folder) / "supplement_appendix.md"
            app.write_text("APPENDIX", encoding="utf-8")
            src = sources(
                article={"pmid": "42129520", "doi": "10.1093/eurheartj/ehag330", "title": "T", "abstract": "ABS"},
                appraisal="APP",
                supplement_files=(proto, app),
            )
            payload = chat_context.build_context_payload(src, week="2026-W53")
            self.assertEqual(payload["identifier"], "pmid:42129520")
            self.assertEqual(payload["fulltext"], "FULLTEXT")
            self.assertEqual(payload["appraisal"], "APP")
            self.assertEqual([s["name"] for s in payload["supplements"]], ["supplement_appendix.md", "protocol.txt"])
            self.assertEqual(payload["basis"], "依據：全文＋評讀報告＋supplement")

    def test_running_question_is_not_started_twice(self) -> None:
        relay, release, started = FakeRelay(), threading.Event(), []
        row = question()
        relay.work = [([row], []), ([row], [])]

        def handler(_relay, item) -> None:
            started.append(item["id"])
            release.wait(5)

        with patch.object(chat_worker, "process_question", handler):
            dispatcher = chat_worker.Dispatcher(relay)
            dispatcher.poll()
            dispatcher.poll()
            release.set()
            dispatcher.wait()
        self.assertEqual(started, [7])


if __name__ == "__main__":
    unittest.main()
