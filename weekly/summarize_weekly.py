"""Weekly report summarizer.

Primary backend: `claude -p` with Opus (Agent SDK credit). In claude-only
mode (the weekly default) a usage limit propagates as ClaudeLimitError so the
runner waits for the reset window and resumes; `codex exec` (GPT 5.6 sol) is
used only when codex fallback is explicitly allowed."""

import subprocess
import sys

from modules import claude_exec
from modules.codex_exec import run_codex_exec
from modules.codex_model import get_summary_model

SYSTEM_PROMPT = (
    "你是醫學文獻摘要助手。用繁體中文（台灣用語）整理這篇文章，"
    "輸出必須剛好兩行，格式如下：\n"
    "摘要：1-2 句話，交代研究設計、族群或樣本數、主要介入/比較，以及最重要數據；不超過 130 字。\n"
    "短評：用輕鬆灰諧、個人化但仍專業的語氣，一句話評論臨床意義或後續可能影響；"
    "可以帶一點吐槽或搞笑感，但不要冒犯、不要誇大結論；不超過 60 字。\n"
    "不要使用條列，不要加 Markdown，不要輸出其他內容。"
)


def _run_codex_prompt(prompt: str, timeout: int = 180) -> str | None:
    """Run Codex CLI non-interactively and return the final message only."""
    return run_codex_exec(
        prompt,
        model=get_summary_model(),
        timeout=timeout,
        tmp_prefix="codex_weekly_summary_",
        label="codex exec",
        err_truncate=200,
    )


def _parse_summary_response(text: str) -> tuple[str, str]:
    """Parse the two-line weekly summary response."""
    summary = ""
    commentary = ""
    fallback_lines: list[str] = []

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("摘要："):
            summary = line.removeprefix("摘要：").strip()
        elif line.startswith("摘要:"):
            summary = line.removeprefix("摘要:").strip()
        elif line.startswith("短評："):
            commentary = line.removeprefix("短評：").strip()
        elif line.startswith("短評:"):
            commentary = line.removeprefix("短評:").strip()
        else:
            fallback_lines.append(line)

    if not summary and fallback_lines:
        summary = fallback_lines[0]
    if not commentary and len(fallback_lines) > 1:
        commentary = fallback_lines[1]
    return summary.strip(), commentary.strip()


def _run_summary_prompt(prompt: str, timeout: int = 180) -> str | None:
    """Try claude -p Opus first; fall back to codex GPT 5.6 sol on rate/credit error."""
    text, _backend = claude_exec.try_claude_or_fallback(
        prompt,
        claude_model=claude_exec.get_claude_summary_model(),
        fallback=lambda: _run_codex_prompt(prompt, timeout=timeout),
        timeout=timeout,
        label="summarize-weekly",
    )
    return text


def _run_claude_only_with_retry(prompt: str) -> str | None:
    """Run the summary prompt. In claude-only mode a transient claude error is
    retried once and then reported as a failed summary; usage-limit and auth
    errors propagate so the weekly runner can wait and resume."""
    if not claude_exec.claude_only_mode():
        return _run_summary_prompt(prompt)
    for attempt in (1, 2):
        try:
            return _run_summary_prompt(prompt)
        except (claude_exec.ClaudeLimitError, claude_exec.ClaudeAuthError):
            raise
        except claude_exec.ClaudeError as e:
            if attempt == 2:
                print(f"  [warn] summary failed after retry: {str(e)[:120]}", file=sys.stderr)
    return None


def summarize_one(abstract: str, title: str = "") -> tuple[str, str]:
    """Generate a Traditional Chinese summary and commentary.

    claude -p Opus primary, codex GPT 5.6 sol fallback.
    """
    if not abstract:
        return "[無摘要]", ""

    user_content = f"Title: {title}\n\nAbstract:\n{abstract}" if title else abstract
    prompt = f"{SYSTEM_PROMPT}\n\n{user_content}"

    try:
        response = _run_claude_only_with_retry(prompt)
        if response:
            summary, commentary = _parse_summary_response(response)
            if summary:
                return summary, commentary
            return "[摘要解析失敗]", ""
        return "[摘要生成失敗]", ""
    except FileNotFoundError:
        print("  [warn] no usable backend (claude / codex CLI not found)", file=sys.stderr)
        return "[需要 claude 或 codex CLI 才能生成摘要]", ""
    except subprocess.TimeoutExpired:
        return "[摘要生成逾時]", ""


def has_summary(article: dict) -> bool:
    """True when the article already has a generated (non-placeholder) summary."""
    summary = str(article.get("summary") or "").strip()
    return bool(summary) and not summary.startswith("[")


def summarize_articles(articles: list[dict]) -> list[dict]:
    """Add 'summary' and 'commentary' keys to each article in-place.

    Articles that already carry a real summary are skipped, so the weekly
    runner can call this again after waiting out a claude usage limit.
    """
    total = len(articles)
    for i, article in enumerate(articles, 1):
        title = article.get("title", "")
        abstract = article.get("abstract", "")
        if has_summary(article):
            continue
        print(f"  [{i}/{total}] 生成摘要：{title[:50]}...")
        if not abstract.strip():
            article["summary"] = "[PubMed 未提供摘要；請查看全文]"
            article["commentary"] = ""
            continue
        summary, commentary = summarize_one(abstract, title)
        article["summary"] = summary
        article["commentary"] = commentary
    return articles


if __name__ == "__main__":
    test_abstract = (
        "Background: HFpEF patients with obesity have limited proven therapies. "
        "Methods: We randomized 731 patients with HFpEF and BMI >=30 to tirzepatide "
        "or placebo for 52 weeks. Primary outcome was a composite of cardiovascular "
        "death and worsening HF events. "
        "Results: Tirzepatide reduced the primary composite (HR 0.62; 95% CI, 0.41-0.95; "
        "P=0.026) and improved KCCQ-CSS by 6.9 points. "
        "Conclusions: In HFpEF with obesity, tirzepatide reduced HF events and improved "
        "symptoms compared with placebo."
    )
    test_title = "Tirzepatide in Heart Failure with Preserved Ejection Fraction"
    print("Testing summarize_one...\n")
    summary, commentary = summarize_one(test_abstract, test_title)
    print(f"摘要:\n{summary}")
    print(f"短評:\n{commentary}")
