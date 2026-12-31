"""Generate weekly appraisals for selected downloaded PDFs.

Primary backend: `claude -p` with the latest Opus (`opus` alias; Agent SDK credit).
Fallback: `codex exec` with GPT 6.3 astra, used automatically when claude reports
a rate-limit / credit-exhausted error.

PDF→markdown: pymupdf4llm (preserves heading levels, multi-column flow, and
table structure that MarkItDown collapses into runs of text). MarkItDown is
retained as a safety fallback in case pymupdf4llm fails on a specific PDF.
Reference lists are stripped after conversion — they're 30-40% of markdown
on guidelines / SR and contribute nothing to critical appraisal.

Skill routing: `classify_article.classify()` pre-determines the route
(rct/sr/cpg/narrative/diagnostic/…). It tries the local heuristic (title +
journal + PubMed pub_type) first, then falls back to claude Haiku 4.5 only
when the heuristic is ambiguous; if claude is exhausted the route becomes
"default" (loads the full SKILL = pre-fragmentation behavior). Once a route
is picked, only its fragment from `skills/literature-appraisal/fragments/`
is loaded into the system prompt instead of the full SKILL.md.

Prompt structure (v3.6): the cacheable system prompt is composed of
SKILL.md + route fragment + output-quality style guide + per-route JAMA
references catalog (`_build_references_section`). Passed to claude via
`--append-system-prompt-file` so it auto-caches (1h ephemeral). When the
route has a JAMA mapping, claude is also given `--add-dir <references>`
and the Read tool to lazily pull individual reference files; codex sees the
    same absolute paths in the prompt and uses its sandboxed shell.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from typing import NamedTuple

from modules import claude_exec
from modules.codex_exec import run_codex_exec
from modules.codex_model import get_appraisal_model
from weekly.appraisal_status import AppraisalStatus
from weekly import classify_article
from weekly.editorial_lookup import find_editorial_candidates
from weekly import supplements
from weekly.figure_extract import extract_figure_pages

ROOT = Path(__file__).resolve().parent.parent
EDITORIAL_FETCH_SCRIPT = ROOT / "weekly" / "fetch_editorial.py"
SKILL_DIR = ROOT / "skills" / "literature-appraisal"
SKILL_PATH = SKILL_DIR / "SKILL.md"
FRAGMENTS_DIR = SKILL_DIR / "fragments"
REFERENCES_DIR = SKILL_DIR / "references"
JAMA_REFERENCES_DIR = REFERENCES_DIR / "jamaevidence"
STYLE_GUIDE_PATH = REFERENCES_DIR / "output_quality_style_guide.md"

# route → list of JAMA Users' Guides filenames that match this route's
# methodology. Files live under JAMA_REFERENCES_DIR. An empty list means
# "no specific JAMA guide applies to this route"; the model can still consult
# the full catalog via `references/index.md` if needed.
#
# Maintained alongside the file inventory in references/index.md — if a new
# JAMA guide is added, update both.
_REFERENCES_BY_ROUTE: dict[str, tuple[str, ...]] = {
    "rct": (
        "jama_271_9_039.md",
        "jug130002.md",
        "jug120004_2605_2611.md",
        "jama_park_2022_ug_210002_1642635648.12041.md",
        "ssc160002.md",
    ),
    "observational": (
        "jama_agoritsas_2017_ug_160001.md",
        "hernanrobins_WhatIf_2jan25.md",
    ),
    "preclinical": (),
    "sr": (
        "jug140001.md",
        "jug120001_1246_1253.md",
    ),
    "nma": (
        "jug140001.md",
        "jug120001_1246_1253.md",
    ),
    "cpg": (
        "jama_brignardellopetersen_2021_ug_210001_1643153219.93024.md",
    ),
    "consensus": (
        "jama_brignardellopetersen_2021_ug_210001_1643153219.93024.md",
    ),
    "narrative": (),
    "diagnostic": (
        "jama_alba_2017_ug_170001.md",
        "jama_liu_2019_ug_190001.md",
        "jml90008.md",
    ),
    "default": (),
}

# route → fragment filename(s). Keep in sync with classify_article.VALID_ROUTES
# and the actual files in skills/literature-appraisal/fragments/. "default"
# concatenates all fragments → equivalent to the pre-fragmentation full SKILL.md
# (zero-risk safety net when classification is uncertain).
_FRAGMENT_BY_ROUTE: dict[str, tuple[str, ...]] = {
    "rct": ("skill_a.md",),
    "observational": ("skill_a.md",),
    "preclinical": ("skill_a.md",),
    "sr": ("skill_b_sr.md",),
    "nma": ("skill_b_sr.md",),
    "cpg": ("skill_b_cpg.md",),
    "consensus": ("skill_b_cpg.md",),
    "narrative": ("skill_b_narrative.md",),
    "diagnostic": ("skill_c.md",),
    "default": (
        "skill_a.md",
        "skill_b_sr.md",
        "skill_b_cpg.md",
        "skill_b_narrative.md",
        "skill_c.md",
    ),
}

# Size backstop for the article markdown fed into one appraisal. This is a
# safety limit, NOT a routine truncation cap: normal papers (~40-90k chars)
# and full clinical practice guidelines (the 2026 ACC/AHA dyslipidemia
# guideline is ~1.05M chars) all pass through untouched. It only catches
# pathological MarkItDown output — bad OCR, repeated page furniture, runaway
# supplements — that would overflow the model context, blow up cost, or hit
# the subprocess timeout. ~1.5M chars is roughly 400-450k tokens of English
# medical text. An article over the backstop is flagged `too_large` for
# manual appraisal instead of being appraised on a misleading fragment.
# Override via JOURNAL_FETCHER_APPRAISAL_CHAR_BACKSTOP if the appraisal
# model's context window differs.
ARTICLE_CHAR_BACKSTOP = int(
    os.getenv("JOURNAL_FETCHER_APPRAISAL_CHAR_BACKSTOP", "1500000")
)


class ArticleTooLargeError(RuntimeError):
    """Raised when PDF-converted markdown exceeds ARTICLE_CHAR_BACKSTOP."""


# A finished appraisal walks the whole SKILL, so it always runs long: across
# ~130 past reports the median is ~18,000 characters and the shortest genuine
# one is ~7,000. The two known-broken reports are 74 and ~1,700 characters, so
# this floor sits between the two populations. A fragment happens when the
# backend hands back only part of its answer (the `result` field of
# `claude -p --output-format json` carries just the final message, and a
# credit cutoff mid-generation returns what it has without is_error). Such a
# fragment reads like a report — it can even end with the citations section —
# so nothing downstream catches it. Treat anything under this floor as a
# failed generation rather than publishing a partial review.
#
# Measured in characters, not bytes: CJK text is ~2.5-3 bytes per character.
REPORT_CHAR_FLOOR = int(
    os.getenv("JOURNAL_FETCHER_APPRAISAL_MIN_CHARS", "4000")
)

# Extra attempts when the backend returns a fragment. Each retry is a full
# Opus call, so keep this small.
REPORT_TRUNCATION_RETRIES = int(
    os.getenv("JOURNAL_FETCHER_APPRAISAL_TRUNCATION_RETRIES", "1")
)


def _is_report_complete(report: str) -> bool:
    """Whether a generated report is long enough to be a finished appraisal."""
    return len(report.strip()) >= REPORT_CHAR_FLOOR


# System prompt: stable across all articles sharing the same route in a given
# week. Goes into claude's cached system prompt via --append-system-prompt-file,
# so a route's second-and-onward articles pay cache-read price (~10% of full
# input) for these ~26k tokens of skill + style guide instead of re-ingesting.
APPRAISAL_SYSTEM_PROMPT = """你是醫學文獻批判性評讀助手。對於使用者送進來的每一篇文章，請依照下方 Skill 與 Output Quality Style Guide 完成完整批判性評讀。

執行原則：
- Output Quality Style Guide 只作為補充品質規格；若與 Skill 衝突，以 Skill 為準。
- 使用者輸入的「文章 metadata」與「PDF converted markdown」是該次評讀的目標文章。

Skill:
{skill}

Output Quality Style Guide:
{style_guide}
"""

# User prompt: variable per-article portion. Lives outside the cache so each
# article gets fresh input ingestion of its own content.
APPRAISAL_USER_PROMPT = """請對下方文章執行完整批判性評讀，遵守 system prompt 中的 Skill 與 Style Guide。本文輸入是 PDF converted markdown。

文章 metadata:
Title: {title}
Journal: {journal}
Year: {year}
DOI: {doi}
PMID: {pmid}

PDF converted markdown:
{article_markdown}
"""

CODEX_REFERENCE_INSTRUCTIONS = """You are running under `codex exec`. You have read access
to local reference files listed by absolute path. If the appraisal task below
references JAMA Users' Guides, you may consult them with shell tools (`cat`,
`rg`, `head`) — but only when a specific methodological question warrants it,
and only excerpt the passages directly relevant to the article under review.
Use the citation format defined in the references catalog later in this prompt.
"""

FIGURE_APPRAISAL_INSTRUCTIONS = """\
本文另有 {n} 張從同一份 PDF 抽出的圖頁 PNG,位於:
{figdir}

圖檔:
{filelist}

動筆前,請用 Read 逐一讀取上列**每一張**圖檔(全部讀完,不可跳過或只挑幾張),
把「圖傳達但文字沒講清楚的證據」整合進正文。程式會核對實際讀取了哪些檔案。
尤其留意:Kaplan-Meier 曲線分離時點與 number-at-risk 後期是否銳減、forest plot
點估計與 CI 是否跨越無效線、CONSORT/flow diagram 人數是否一致、座標軸是否從非零起點
誇大效果。只根據圖中實際可見內容評讀;看不清楚就明說「圖解析度不足無法判讀」,不要臆測。
"""

CODEX_FIGURE_INSTRUCTIONS = """The prompt includes figure-page context, and {n}
PNG image(s) from the article PDF are attached with `codex exec -i`. Inspect
the attached images and integrate their visible evidence into the appraisal.
"""

# Lets the backend pull an editorial/comment full text on demand. Cloud-side
# WebFetch often cannot read paywalled editorials, but this helper runs locally
# on the institutional network. The absolute script path is machine-specific,
# so this instruction is injected into the *user* prompt (not the cached system
# prompt) to keep the cache key stable.
EDITORIAL_FETCH_INSTRUCTIONS = """\
外部專業意見全文擷取（SECTION-0 第 7 項，務必執行）：
若你搜尋後找到針對本文的同期 editorial / commentary / comment 並取得其 DOI,
但 WebFetch / 網頁搜尋只拿到摘要、書目頁、付費牆頁面、或找不到全文,
必須改用以下本機指令透過 dlbydoi.py 下載 PDF,再據實摘要其論點,
不可只憑標題或摘要臆測:

    python3 {script} <DOI>

此指令會在本機機構內網呼叫 dlbydoi.py 的下載鏈,將 editorial/comment PDF 轉成
markdown 印到 stdout(失敗時 exit code 非 0)。
- 只對「針對本文的 editorial / commentary / comment」的 DOI 呼叫;不要拿本文自己的
  DOI 來抓(本文全文已在上方 prompt 內)。
- 成功: 依實際全文,在第 7 項摘要該 editorial / comment 的核心論點、對本文的肯定與
  質疑、方法學批評,並標注 [外部: 期刊 editorial/comment 全文]。
- 只有在指令回報失敗、或確實找不到任何同期評論時,才標注 [無法取得全文] 或
  [無法取得]。
- 一個 DOI 一次,可對多個相關 DOI 分別呼叫。
- 完成後直接輸出評讀報告本身,不要加任何開場白或工具操作說明。
"""

# Used instead of EDITORIAL_FETCH_INSTRUCTIONS when the deterministic preflight
# already fetched full text for ≥1 candidate. The ONLY thing it changes vs the
# imperative version is "don't re-download the editorial preflight already
# gave you" — the model must still actively search other journals/platforms
# for commentary, because preflight only covers same-journal / PubMed-linked
# editorials and misses cross-journal commentary, society responses, and
# professional platforms (Sensible Medicine, TCTMD, ACC.org, …).
EDITORIAL_FETCH_BACKUP_INSTRUCTIONS = """\
外部專業意見（SECTION-0 第 7 項，務必執行）：
上方 preflight 已 deterministic 抓到「同刊 / PubMed 連結」的 editorial / comment 全文。
第 7 節要納入這份,且**不要對 preflight 已提供全文的同一篇重複下載**。

但 preflight 只涵蓋同刊與 PubMed 連結,仍可能漏掉其他來源,你**必須繼續主動搜尋並納入**:
- 其他期刊對本文的 commentary / editorial
- 學會 / 指引組織的回應或立場聲明
- 專業評論平台(如 Sensible Medicine、TCTMD、ACC.org 等;產業新聞與一般網路討論不算)

對於你新找到、preflight 未涵蓋、且 WebFetch / 搜尋拿不到全文的 editorial / comment DOI,
用本機指令補抓全文(不要拿本文自己的 DOI):

    python3 {script} <DOI>

第 7 節整合所有來源的專業意見並標注出處;確實找不到其他評論時才僅就 preflight 結果作結。
完成後直接輸出評讀報告本身,不要加任何開場白或工具操作說明。
"""

CODEX_EDITORIAL_FETCH_INSTRUCTIONS = """\
Codex 執行環境補充：
本次 `codex exec` 已開啟可寫暫存目錄,所以你可以在找到 editorial / commentary /
comment DOI 且 WebFetch / 網頁搜尋拿不到全文時,用同一個本機指令下載全文:

    python3 {script} <DOI>

此指令會把下載與轉檔暫存檔寫在本次執行的 TMPDIR,並只把最終 markdown 印到 stdout。
除非需要取得 editorial/comment 全文,不要執行其他下載或寫檔操作。
"""

CODEX_EDITORIAL_BACKUP_SEARCH_INSTRUCTIONS = """\
Codex 外部專業意見補充：
上方 preflight 已提供至少一篇同刊 / PubMed 連結 editorial / comment 的全文,
第 7 節必須納入該全文。

但 preflight 只涵蓋同刊與 PubMed 連結,仍可能漏掉其他來源,你**必須繼續主動搜尋並納入**:
- 其他期刊對本文的 commentary / editorial
- 學會 / 指引組織的回應或立場聲明
- 專業評論平台(如 Sensible Medicine、TCTMD、ACC.org 等;產業新聞與一般網路討論不算)

本次 Codex 維持 read-only:不要呼叫本機下載 helper,也不要寫檔。對於 preflight 未涵蓋、
但搜尋可取得全文或可靠摘要的來源,請據實整合並標注出處;若只找到書目頁、付費牆、
或完全找不到其他評論,第 7 節要明確寫「未找到其他可取得全文的 editorial/comment」,
不要寫成「未執行搜尋」。
"""

EDITORIAL_PREFLIGHT_CONTEXT = """\
外部專業意見 preflight 結果（程式已在模型前 deterministic 查詢）：
{items}

使用規則：
- 第 7 節「外部專業意見」必須優先使用這份 preflight 結果。
- 若某項含「全文 markdown」，請根據該全文摘要其核心論點、對本文的肯定與質疑、
  方法學批評，並標注 [外部: editorial/comment 全文]。
- 若只有 DOI / 書目資料而沒有全文，請標注 [無法取得全文]，但不得寫成「未找到
  editorial/comment」。
- 不要再聲稱未執行本機 fetch 工具；preflight 已經在模型前執行過。
"""


def _appraisal_editorial_enabled() -> bool:
    """Read JOURNAL_FETCHER_APPRAISAL_EDITORIAL; default on.

    Set to "0"/"false"/"no"/"off" to disable the editorial full-text fetch
    tool (e.g. off the institutional network, where dlbydoi can't reach the
    publisher).
    """
    raw = os.getenv("JOURNAL_FETCHER_APPRAISAL_EDITORIAL", "1").strip().lower()
    return raw not in ("0", "false", "no", "off", "")


def _build_editorial_preflight_context(article: dict) -> str:
    """Find and fetch editorial/comment full text before invoking a backend."""
    if not _appraisal_editorial_enabled():
        return ""

    try:
        candidates = find_editorial_candidates(article)
    except Exception as e:  # noqa: BLE001 - appraisal should still proceed
        print(f"  [warn] editorial preflight lookup failed: {e}", file=sys.stderr)
        return ""
    if not candidates:
        article["editorial_candidates"] = []
        print("  [editorial] preflight found no editorial/comment DOI")
        return ""

    print(
        "  [editorial] preflight candidate(s): "
        + ", ".join(c.doi for c in candidates)
    )

    items: list[str] = []
    persisted: list[dict] = []
    for idx, candidate in enumerate(candidates, 1):
        full_text = ""
        fetch_status = "not_attempted"
        if EDITORIAL_FETCH_SCRIPT.exists():
            try:
                from weekly.fetch_editorial import fetch as fetch_editorial

                full_text = fetch_editorial(candidate.doi) or ""
                fetch_status = "ok" if full_text else "failed"
            except Exception as e:  # noqa: BLE001
                fetch_status = f"failed: {str(e)[:120]}"
        persisted.append(
            {
                "doi": candidate.doi,
                "title": candidate.title,
                "journal": candidate.journal,
                "year": candidate.year,
                "pmid": candidate.pmid,
                "source": candidate.source,
                "pub_types": list(candidate.pub_types),
                "fetch_status": fetch_status,
            }
        )
        header = [
            f"{idx}. DOI: {candidate.doi}",
            f"   Title: {candidate.title or '[unknown]'}",
            f"   Journal/Year: {candidate.journal or '[unknown]'} / {candidate.year or '[unknown]'}",
            f"   PMID: {candidate.pmid or '[unknown]'}",
            f"   Source: {candidate.source or '[unknown]'}",
            f"   Full-text fetch: {fetch_status}",
        ]
        if full_text:
            header.append("   Full-text markdown:")
            header.append("   ```markdown")
            header.append(full_text)
            header.append("   ```")
        items.append("\n".join(header))

    article["editorial_candidates"] = persisted
    return EDITORIAL_PREFLIGHT_CONTEXT.format(items="\n\n".join(items)).strip()


def _codex_editorial_sandbox() -> str:
    """Sandbox for Codex appraisals that may fetch editorial PDFs.

    `workspace-write` gives the nested Codex run a writable temp workspace
    for dlbydoi output without defaulting to full machine access. Set
    JOURNAL_FETCHER_CODEX_APPRAISAL_SANDBOX=danger-full-access only if a
    publisher browser/session path requires it.
    """
    raw = os.getenv(
        "JOURNAL_FETCHER_CODEX_APPRAISAL_SANDBOX", "workspace-write"
    ).strip()
    allowed = {"read-only", "workspace-write", "danger-full-access"}
    if raw not in allowed:
        raise ValueError(
            "JOURNAL_FETCHER_CODEX_APPRAISAL_SANDBOX must be one of "
            f"{sorted(allowed)}; got {raw!r}"
        )
    return raw


def _run_codex_prompt(
    prompt: str,
    timeout: int = 1800,
    has_references: bool = False,
    image_paths: list[Path] | None = None,
    editorial_fetch: bool = False,
) -> str | None:
    if has_references:
        prompt = CODEX_REFERENCE_INSTRUCTIONS.rstrip() + "\n\n" + prompt
    if image_paths:
        prompt = CODEX_FIGURE_INSTRUCTIONS.format(n=len(image_paths)).rstrip() + "\n\n" + prompt
    sandbox = "read-only"
    if editorial_fetch:
        sandbox = _codex_editorial_sandbox()
        prompt = (
            CODEX_EDITORIAL_FETCH_INSTRUCTIONS.format(
                script=EDITORIAL_FETCH_SCRIPT
            ).rstrip()
            + "\n\n"
            + prompt
        )

    return run_codex_exec(
        prompt,
        model=get_appraisal_model(),
        sandbox=sandbox,
        image_paths=image_paths,
        timeout=timeout,
        tmp_prefix="codex_weekly_appraise_",
        set_tmpdir_env=editorial_fetch,
        label="codex appraisal",
        err_truncate=400,
    )


def _appraisal_web_search_enabled() -> bool:
    """Read JOURNAL_FETCHER_APPRAISAL_WEB_SEARCH; default on.

    Set to "0" / "false" / "no" / "off" to disable. Useful when claude's
    Agent SDK credit is low (web search adds server-side tool fees) or when
    you specifically want offline / cache-only behavior.
    """
    raw = os.getenv("JOURNAL_FETCHER_APPRAISAL_WEB_SEARCH", "1").strip().lower()
    return raw not in ("0", "false", "no", "off", "")


def _appraisal_figures_enabled() -> bool:
    """Read JOURNAL_FETCHER_APPRAISAL_FIGURES; default on for full appraisals."""
    raw = os.getenv("JOURNAL_FETCHER_APPRAISAL_FIGURES", "1").strip().lower()
    return raw not in ("0", "false", "no", "off", "")


# Figure-page budget per route. The default of 6 truncated 20-page primary
# studies mid-figure-set (W29: two observational papers had 11 qualifying pages
# each and lost their Central Illustration plus three cluster plots), so it now
# sits at 12 — enough to cover every qualifying page in a typical primary study.
# figure_extract renders at 2.5x, which costs ~21% fewer image tokens per page
# than the previous 3.0x, so 12 pages here is roughly cost-neutral against the
# old budget of 6.
#
# Guidelines/statements and evidence syntheses carry many labelled figures
# (key-takeaway panels, multiple forest plots) and are far longer, so they keep
# headroom above the default. Combined with figure_extract's key-figure-first
# ordering, this keeps a late Central Illustration from being crowded out.
DEFAULT_FIGURE_MAX_PAGES = 12
FIGURE_MAX_PAGES_BY_ROUTE: dict[str, int] = {
    "cpg": 16,
    "consensus": 16,
}


def _figure_max_pages(route: str | None) -> int:
    return FIGURE_MAX_PAGES_BY_ROUTE.get(route or "", DEFAULT_FIGURE_MAX_PAGES)


def _build_figure_instruction(figdir: Path, files: list[Path]) -> str:
    filelist = "\n".join(f"- {p.name}" for p in files)
    return FIGURE_APPRAISAL_INSTRUCTIONS.format(
        n=len(files),
        figdir=figdir,
        filelist=filelist,
    )


def _record_image_reads(article: dict, image_paths: list[Path], read_log: Path) -> None:
    """Record which figure pages claude actually Read. Codex needs no check:
    it gets the images attached with `-i`."""
    read = {
        Path(line).name
        for line in read_log.read_text(encoding="utf-8").splitlines()
        if line
    }
    unread = [p.name for p in image_paths if p.name not in read]
    article["appraisal_figure_reads"] = {"provided": len(image_paths), "unread": unread}
    if unread:
        print(
            f"  [warn] claude skipped {len(unread)}/{len(image_paths)} figure "
            f"page(s): {', '.join(unread)}",
            file=sys.stderr,
        )
    else:
        print(f"  [figures] claude read {len(image_paths)}/{len(image_paths)} figure page(s)")


def _run_appraisal_prompt(
    system_prompt: str,
    user_prompt: str,
    timeout: int = 1800,
    read_dirs: list[Path] | None = None,
    has_references: bool = False,
    image_paths: list[Path] | None = None,
    bash_commands: list[str] | None = None,
    claude_extra: str = "",
    codex_extra: str = "",
    codex_editorial_fetch: bool = False,
    read_log: Path | None = None,
) -> tuple[str | None, str, str]:
    """Try claude -p (latest Opus) first (with cached system prompt + WebSearch +
    optional reference Read access); fall back to codex GPT 6.3 astra on rate /
    credit error.

    `claude_extra` is appended only to the claude prompt; `codex_extra` is
    appended only to the codex prompt. Both are used for backend-specific
    operational details around the shared editorial full-text fetch helper.
    `read_log` collects the paths claude Reads (see read_audit_hook).

    WebSearch lets claude actually fulfil SKILL.md SECTION-0's external-
    search requirements (author background, journal IF, editorial). When
    `read_dirs` is set, claude can also Read JAMA Users' Guides on demand.

    Codex has its own built-in web access and sandboxed shell access; the
    codex side of reference injection and optional editorial fetching is
    handled in `_run_codex_prompt`.

    Returns `(text, backend, model)` so the caller can record which backend
    actually produced the appraisal (claude vs codex fallback) and the model
    name. `model` reflects the env-resolved appraisal model for that backend
    at call time; if `text` is None the model still reflects what was tried.
    """
    codex_combined = system_prompt.rstrip() + "\n\n---\n\n" + user_prompt
    if codex_extra:
        codex_combined = codex_combined.rstrip() + "\n\n" + codex_extra
    enable_web = _appraisal_web_search_enabled()

    claude_prompt = user_prompt
    if claude_extra:
        claude_prompt = user_prompt.rstrip() + "\n\n" + claude_extra

    claude_model = claude_exec.get_claude_appraisal_model()
    text, backend = claude_exec.try_claude_or_fallback(
        claude_prompt,
        claude_model=claude_model,
        fallback=lambda: _run_codex_prompt(
            codex_combined,
            timeout=timeout,
            has_references=has_references,
            image_paths=image_paths,
            editorial_fetch=codex_editorial_fetch,
        ),
        timeout=timeout,
        label="appraise",
        system_prompt=system_prompt,
        enable_web_search=enable_web,
        read_dirs=read_dirs,
        bash_commands=bash_commands,
        read_log=read_log,
    )
    model = claude_model if backend == "claude" else get_appraisal_model()
    return text, backend, model


_REFERENCES_HEADING_RE = re.compile(
    r"^(?P<level>#{1,3})\s+\**\s*("
    r"references?"
    r"|bibliography"
    r"|works\s+cited"
    r"|cited\s+literature"
    r"|literature\s+cited"
    r"|reference\s+list"
    r"|references\s+and\s+notes"
    r")\s*\**\s*$",
    re.MULTILINE | re.IGNORECASE,
)
_MAJOR_HEADING_RE = re.compile(r"^(?P<level>#{1,3})\s+\S", re.MULTILINE)
_CITATION_MARKER_RE = re.compile(
    r"\bet al\b|\b(?:19|20)\d{2}[;:,]|\bdoi\b|\bPMID\b", re.IGNORECASE
)
# Citation markers per 1,000 chars. Measured across two weeks of appraisal
# PDFs: blocks that are still reference list scored 1.7-8.7, genuine
# post-reference content (figure legends, tables, appendices) scored 0.0.
_CITATION_DENSITY_FLOOR = 1.5
# Shorter than this carries too few markers for the density to mean anything
# — most often a heading immediately followed by another heading.
_CITATION_BLOCK_FLOOR = 200


def _reference_block_verdict(block: str) -> bool | None:
    """Classify a block that follows a heading inside the References section.

    True = still reference list, False = the list has ended, None = too little
    text to tell. Long reference lists carry their own headings: guidelines
    group citations under the section that cites them ("## Preamble",
    "## 1.5. Scope"), and Lancet-family PDFs restart the list under a running
    "## Articles" header. Those must not end the section, or almost nothing
    gets stripped.
    """
    block = block.strip()
    if len(block) < _CITATION_BLOCK_FLOOR:
        return None
    density = 1000 * len(_CITATION_MARKER_RE.findall(block)) / len(block)
    return density >= _CITATION_DENSITY_FLOOR


def _strip_references(markdown: str) -> str:
    """Remove only the reference section from converted markdown.

    Most journal articles end with a reference list that takes up 30-40% of
    the markdown but contributes nothing to critical appraisal. Stripping it
    frees model context and lowers token cost. Some accepted manuscripts put
    figure legends and tables *after* the references, so the section ends at
    the next heading of the same or higher level rather than at EOF — skipping
    any heading whose block still reads as reference list.

    Safety: only strip when the cut keeps ≥2,000 chars of leading content,
    so a misidentified heading near the top can't blank out the whole article.
    """
    match = _REFERENCES_HEADING_RE.search(markdown)
    if not match:
        return markdown
    prefix = markdown[: match.start()].rstrip()
    if len(prefix) < 2000:
        return markdown

    reference_level = len(match.group("level"))
    headings = [
        heading
        for heading in _MAJOR_HEADING_RE.finditer(markdown, match.end())
        if len(heading.group("level")) <= reference_level
    ]
    # Walk the headings inside the section. An undecidable block neither ends
    # the section nor is swallowed by it: remember it as the earliest possible
    # end and defer to the next block that can be scored. If that block is
    # still reference list the candidate is dropped; if it is not — or the
    # headings run out — the section ends at the remembered candidate, which
    # errs towards keeping content rather than deleting it.
    section_end = len(markdown)
    candidate_end: int | None = None
    for index, heading in enumerate(headings):
        block_end = (
            headings[index + 1].start() if index + 1 < len(headings) else len(markdown)
        )
        verdict = _reference_block_verdict(markdown[heading.end() : block_end])
        if verdict is None:
            if candidate_end is None:
                candidate_end = heading.start()
        elif verdict:
            candidate_end = None
        else:
            section_end = heading.start() if candidate_end is None else candidate_end
            break
    else:
        if candidate_end is not None:
            section_end = candidate_end

    suffix = markdown[section_end:].lstrip()
    stripped = f"{prefix}\n\n{suffix}" if suffix else prefix
    removed = len(markdown) - len(stripped)
    print(f"  [strip-refs] removed {removed:,} chars from References section")
    return stripped


_HEADING_LINE_RE = re.compile(r"^#{1,6}\s+\S", re.MULTILINE)


def _strip_preamble(report: str) -> str:
    """Drop any conversational lead-in the model emits before the appraisal.

    Every appraisal proper starts with a markdown heading (`# 批判性…`).
    Backends occasionally prepend a chatty line such as "I have the figures…
    I can now produce the appraisal." (optionally followed by a `---` rule)
    before that first heading. We cut everything before the first heading so
    only the appraisal itself is written / rendered.

    No-op when the text already starts with a heading, or when no heading is
    found at all (defensive — never blank out an otherwise-valid report).
    """
    match = _HEADING_LINE_RE.search(report)
    if not match or match.start() == 0:
        return report
    lead = report[: match.start()]
    if lead.strip() == "":
        return report[match.start() :]
    stripped = report[match.start() :]
    preview = " ".join(lead.split())[:80]
    print(f"  [strip-preamble] removed {len(lead):,} chars of lead-in: {preview!r}")
    return stripped


class ConvertedPdf(NamedTuple):
    """PDF→markdown output plus which pages' tables survived the conversion.

    `parsed_table_pages` holds 1-indexed page numbers whose markdown table is
    still present in the final markdown after reference stripping. figure_extract
    uses it to spot tables that were lost in conversion or stripping and render
    those pages as images instead. It is empty whenever per-page data is
    unavailable (markitdown fallback), which conservatively treats every table
    as lost.
    """

    markdown: str
    parsed_table_pages: frozenset[int]


_TABLE_SEPARATOR_RE = re.compile(r"^\s*\|[-:| ]*-[-:| ]*\|\s*$")
# Mean `<br>` per data row. An intact table puts one logical row per line and
# scores ~0; a collapsed one folds every row into a single cell and scores 8+.
_COLLAPSED_BR_PER_ROW = 8


def _table_row_groups(page_markdown: str) -> list[list[str]]:
    """Group the data rows of each markdown table on a converted page.

    A table whose separator is followed by no data rows yields no group, so
    callers see it the same way as a page with no table at all — see
    `_has_intact_table` for why that is the right reading.
    """
    lines = page_markdown.splitlines()
    groups: list[list[str]] = []
    for index, line in enumerate(lines):
        if not _TABLE_SEPARATOR_RE.match(line):
            continue
        rows: list[str] = []
        for candidate in lines[index + 1 :]:
            if not candidate.lstrip().startswith("|"):
                break
            rows.append(candidate)
        if rows:
            groups.append(rows)
    return groups


def _has_intact_table(page_markdown: str) -> bool:
    """Return whether a page kept at least one table's row structure.

    pymupdf4llm marks a table with a ``|---|`` separator, but when it cannot
    find the column boundaries it collapses the rows into a single cell and
    joins them with ``<br>``. The values survive that; the row alignment does
    not, so a model reading it has to re-derive which number belongs to which
    row. Pages holding such a table count as unparsed, which routes them to
    figure_extract to be rendered as images instead.

    Collapse takes two shapes. The milder one leaves the data rows in place
    with the columns folded into them, which the `<br>` score catches. The
    extreme one folds every column into the header line and leaves the
    separator with nothing after it, so no group of data rows is found at all
    — the same answer a page with no table reaches, and correctly so, since
    neither offers the model a table it can read.

    Scoring uses the mean over data rows rather than the worst single row:
    guideline tables legitimately wrap prose across ~20 line breaks in one
    cell, and only a collapse pushes *every* row that high.
    """
    groups = _table_row_groups(page_markdown)
    if not groups:
        return False
    return all(
        sum(row.count("<br>") for row in rows) / len(rows) < _COLLAPSED_BR_PER_ROW
        for rows in groups
    )


def _table_page_survived(page_markdown: str, markdown: str) -> bool:
    """Return whether a converted table page remains in final markdown.

    A generic ``|---`` check is not enough after section stripping because
    another page may contain the same separator. Use surrounding page-local
    content as a marker; reference stripping only removes complete sections,
    so this snippet is unchanged when the table page survives.
    """
    separator = page_markdown.find("|---")
    if separator < 0:
        return False
    marker = page_markdown[max(0, separator - 120) : separator + 240].strip()
    return marker in markdown


def _convert_with_pymupdf4llm(pdf_path: Path) -> ConvertedPdf | None:
    """Primary path: pymupdf4llm preserves headings, multi-column flow, tables."""
    try:
        import pymupdf4llm
    except ImportError:
        print("  [warn] pymupdf4llm not installed; falling back to markitdown", file=sys.stderr)
        return None
    try:
        # page_chunks gives per-page text at no extra cost — concatenating the
        # chunks reproduces the flat output byte for byte, and the per-page view
        # is what lets us tell a parsed table from a scrambled one.
        chunks = pymupdf4llm.to_markdown(
            str(pdf_path),
            ignore_images=True,
            show_progress=False,
            page_chunks=True,
            # pymupdf4llm OCRs image regions by default once tesseract is
            # installed (it is, for modules/pdf_text). Figure pages already go
            # to the model as images, so keep the text-layer-only behaviour.
            use_ocr=False,
        )
    except Exception as e:
        print(
            f"  [warn] pymupdf4llm failed for {pdf_path.name}: {e}; falling back to markitdown",
            file=sys.stderr,
        )
        return None
    pages = [(c.get("text") or "") for c in chunks]
    md = "".join(pages).strip()
    if len(md) < 1000:
        print(
            f"  [warn] pymupdf4llm output suspiciously short ({len(md)} chars); "
            f"falling back to markitdown",
            file=sys.stderr,
        )
        return None
    md = _strip_references(md)

    # A page counts as parsed only when it produced a table that kept its row
    # structure *and* that table is still present after reference stripping.
    # Both checks guard the same downstream decision: figure_extract renders a
    # page as an image precisely when the model cannot read its table as text.
    parsed = frozenset(
        i
        for i, text in enumerate(pages, start=1)
        if _has_intact_table(text) and _table_page_survived(text, md)
    )
    return ConvertedPdf(md, parsed)


def _convert_with_markitdown(pdf_path: Path) -> str:
    """Fallback path: MarkItDown via subprocess. Raises RuntimeError on failure."""
    with tempfile.TemporaryDirectory(prefix="markitdown_pdf_") as tmp_dir:
        md_path = Path(tmp_dir) / "article.md"
        result = subprocess.run(
            ["python3", "-m", "markitdown", str(pdf_path), "-o", str(md_path)],
            capture_output=True,
            text=True,
            timeout=180,
        )
        if result.returncode != 0:
            err = (result.stderr or result.stdout).strip()
            raise RuntimeError(f"markitdown failed for {pdf_path.name}: {err[:400]}")
        return md_path.read_text(encoding="utf-8").strip()


def _convert_pdf_to_markdown(pdf_path: Path) -> ConvertedPdf:
    converted = _convert_with_pymupdf4llm(pdf_path)
    if converted is None:
        converted = ConvertedPdf(
            _strip_references(_convert_with_markitdown(pdf_path)), frozenset()
        )
    return converted


def _build_references_section(route: str) -> str:
    """Emit a markdown catalog of JAMA reference files for this route.

    The output is used by both backends:
      - claude: with --add-dir + Read tool, the model can lazily Read the
        listed files when relevant.
      - codex: with its sandboxed shell it can `cat`/`rg` the same absolute
        paths.

    Absolute paths mean the same string works for both backends without
    needing per-route path rewriting. Per-machine cache effect: the absolute
    path differs across machines, so the cache key is machine-local — fine
    for a single-user setup, would need adjustment for shared CI.

    The references directory is .gitignored (local-only on the maintainer's
    Mac). On CI / fresh clones the directory is absent; in that case this
    helper returns "" and the pipeline runs without the references layer —
    equivalent to pre-v3.6 behavior.

    Returns "" when the route has no specific JAMA guide (preclinical /
    narrative / default) so callers can skip the system-prompt append.
    """
    if not JAMA_REFERENCES_DIR.is_dir():
        return ""
    specific_files = _REFERENCES_BY_ROUTE.get(route, ())
    if not specific_files and route != "default":
        return ""
    index_path = REFERENCES_DIR / "index.md"
    if not index_path.exists():
        return ""

    lines: list[str] = []
    lines.append("## 可用權威參考（按需讀取，非必讀）")
    lines.append("")
    lines.append(
        f"以下為當前文章 route=`{route}` 對應的 JAMA Users' Guides / 工具書。"
        "**只在批判涉及對應方法學議題時取用**，不要一律展開。"
        "引用時在輸出明確標註「[參考: <filename> 第 X 節]」，並只擷取與本文相關段落。"
    )
    lines.append("")

    if specific_files:
        lines.append("### route 對應重點參考")
        lines.append("")
        for filename in specific_files:
            abs_path = JAMA_REFERENCES_DIR / filename
            if not abs_path.exists():
                continue
            lines.append(f"- `{abs_path}`")
        lines.append("")

    lines.append("### 完整索引（含其他主題）")
    lines.append("")
    lines.append(f"完整檔案清單與用途說明見 `{index_path}`。")
    return "\n".join(lines)


def _load_skill_for_route(route: str) -> str:
    """Compose the skill text: entry SKILL.md + fragment(s) for this route.

    Unknown / "default" routes fall back to concatenating all fragments so the
    output is identical to the pre-fragmentation full skill (zero-risk fallback).
    """
    fragments = _FRAGMENT_BY_ROUTE.get(route, _FRAGMENT_BY_ROUTE["default"])
    parts = [SKILL_PATH.read_text(encoding="utf-8")]
    for name in fragments:
        path = FRAGMENTS_DIR / name
        if not path.exists():
            print(
                f"  [warn] missing fragment {path}; route={route} will degrade output",
                file=sys.stderr,
            )
            continue
        parts.append(path.read_text(encoding="utf-8"))
    return "\n\n".join(parts)


def _safe_report_name(article: dict) -> str:
    pmid = article.get("pmid") or "no-pmid"
    first_author = "unknown"
    authors = article.get("authors") or []
    if authors:
        first_author = str(authors[0]).split()[0]
    year = article.get("year") or "unknown-year"
    return f"{pmid}_{first_author}_{year}_appraisal.md"


def appraise_pdf(article: dict, pdf_path: Path, out_dir: Path) -> Path | None:
    """Create one appraisal report.

    Returns the report path, or None on appraisal failure. Raises
    ArticleTooLargeError when the PDF markdown exceeds the size backstop.
    """
    if not SKILL_PATH.exists():
        raise FileNotFoundError(f"missing skill: {SKILL_PATH}")
    if not FRAGMENTS_DIR.exists():
        raise FileNotFoundError(f"missing skill fragments dir: {FRAGMENTS_DIR}")
    if not STYLE_GUIDE_PATH.exists():
        raise FileNotFoundError(f"missing output quality style guide: {STYLE_GUIDE_PATH}")

    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / _safe_report_name(article)
    if report_path.exists():
        existing = report_path.read_text(encoding="utf-8", errors="replace")
        if _is_report_complete(existing):
            print(f"  [skip] appraisal exists: {report_path.name}")
            return report_path
        # A truncated report left by an earlier run must not be mistaken for a
        # finished one — regenerate it instead of publishing the fragment.
        print(
            f"  [redo] existing appraisal is only {len(existing):,} chars "
            f"(< {REPORT_CHAR_FLOOR:,}): {report_path.name}"
        )

    article_markdown, parsed_table_pages = _convert_pdf_to_markdown(pdf_path)
    if len(article_markdown) > ARTICLE_CHAR_BACKSTOP:
        raise ArticleTooLargeError(
            f"{pdf_path.name}: markdown is {len(article_markdown):,} chars, "
            f"over the {ARTICLE_CHAR_BACKSTOP:,}-char backstop; flagged for "
            f"manual appraisal (truncating would yield a misleading partial "
            f"review)"
        )

    # Classify once and cache on the article dict so manual re-runs skip
    # the LLM call entirely.
    route = article.get("appraisal_route")
    if route and route in _FRAGMENT_BY_ROUTE:
        print(f"  [classify] route={route} (cached)")
    else:
        route, source = classify_article.classify(article, article_markdown[:3000])
        article["appraisal_route"] = route
        article["appraisal_route_source"] = source
        print(f"  [classify] route={route} (source={source})")

    # Fetch, classify and size the supplements (also logged, to keep tuning
    # the inline caps). They are packaged into the prompt further down; a
    # failure here must never block the appraisal itself.
    supplement_record: dict | None = None
    if supplements.supplement_logging_enabled() or supplements.supplement_appraisal_enabled():
        try:
            supplement_record = supplements.record_supplements(
                article,
                main_pdf=pdf_path,
                route=route,
                main_markdown_chars=len(article_markdown),
            )
        except Exception as e:
            print(f"  [warn] supplement recording failed: {e}", file=sys.stderr)

    skill_text = _load_skill_for_route(route)

    system_prompt = APPRAISAL_SYSTEM_PROMPT.format(
        skill=skill_text,
        style_guide=STYLE_GUIDE_PATH.read_text(encoding="utf-8"),
    )
    references_block = _build_references_section(route)
    if references_block:
        system_prompt = system_prompt.rstrip() + "\n\n" + references_block + "\n"

    user_prompt = APPRAISAL_USER_PROMPT.format(
        title=article.get("title", ""),
        journal=article.get("journal") or article.get("journal_key", ""),
        year=article.get("year", ""),
        doi=article.get("doi", ""),
        pmid=article.get("original_pmid", article.get("pmid", "")),
        article_markdown=article_markdown,
    )
    editorial_preflight = _build_editorial_preflight_context(article)
    if editorial_preflight:
        user_prompt = user_prompt.rstrip() + "\n\n" + editorial_preflight + "\n"

    temp_context = (
        tempfile.TemporaryDirectory(prefix="appraisal_figures_")
        if _appraisal_figures_enabled()
        else nullcontext(None)
    )
    with temp_context as fig_tmp:
        figure_paths: list[Path] = []
        figure_dir = Path(fig_tmp) if fig_tmp else None
        if figure_dir is not None:
            try:
                figure_paths = extract_figure_pages(
                    pdf_path,
                    figure_dir,
                    max_pages=_figure_max_pages(route),
                    parsed_table_pages=parsed_table_pages,
                )
            except Exception as e:
                print(
                    f"  [warn] figure extraction failed for {pdf_path.name}: {e}",
                    file=sys.stderr,
                )
            if figure_paths:
                print(f"  [figures] extracted {len(figure_paths)} page(s)")
                user_prompt = (
                    user_prompt.rstrip()
                    + "\n\n"
                    + _build_figure_instruction(figure_dir, figure_paths)
                    + "\n"
                )

        supplement_ctx: supplements.SupplementContext | None = None
        if supplement_record is not None and supplements.supplement_appraisal_enabled():
            try:
                supplement_ctx = supplements.build_supplement_context(
                    supplement_record,
                    route=route,
                    budget_chars=ARTICLE_CHAR_BACKSTOP - len(article_markdown),
                    convert=_convert_pdf_to_markdown,
                    image_dir=figure_dir,
                )
            except Exception as e:
                print(f"  [warn] supplement packaging failed: {e}", file=sys.stderr)
            if supplement_ctx is not None:
                print(
                    f"  [supplements] inline={len(supplement_ctx.inlined)} "
                    f"read-only={len(supplement_ctx.read_only)} "
                    f"images={len(supplement_ctx.image_paths)}"
                )
                user_prompt = user_prompt.rstrip() + "\n\n" + supplement_ctx.prompt_block + "\n"
                article["appraisal_supplements"] = {
                    "inline": supplement_ctx.inlined,
                    "read_only": supplement_ctx.read_only,
                    "images": len(supplement_ctx.image_paths),
                }
        supplement_images = supplement_ctx.image_paths if supplement_ctx else []
        image_paths = figure_paths + supplement_images

        # Give claude Read access to the references dir only when this route
        # actually has corresponding JAMA guides. Figure pages (article and
        # supplement), when enabled, are added as a separate temporary Read
        # directory; on-demand supplement text files get their own. Codex
        # receives the same images via explicit `-i <path>` flags and reads
        # the supplement text files through its read-only shell.
        read_dirs = [REFERENCES_DIR] if references_block else []
        if figure_dir is not None and image_paths:
            read_dirs.append(figure_dir)
        if supplement_ctx is not None and supplement_ctx.read_dir is not None:
            read_dirs.append(supplement_ctx.read_dir)

        # Editorial full-text fetch: expose the dlbydoi-backed helper so the
        # backend can read paywalled same-issue editorials it finds during the
        # SECTION-0 external search. Claude is gated to just this script via
        # the Bash allowlist; Codex gets a writable temp sandbox and matching
        # prompt instructions.
        bash_commands: list[str] | None = None
        claude_extra = ""
        codex_extra = ""
        codex_editorial_fetch = False
        if _appraisal_editorial_enabled() and EDITORIAL_FETCH_SCRIPT.exists():
            # When the preflight already pulled full text, the tool is only a
            # backup for editorials it missed — soften the instruction and keep
            # codex read-only (it just summarises the injected preflight text).
            preflight_has_fulltext = any(
                c.get("fetch_status") == "ok"
                for c in article.get("editorial_candidates", [])
            )
            bash_commands = [f"python3 {EDITORIAL_FETCH_SCRIPT}"]
            if preflight_has_fulltext:
                claude_extra = EDITORIAL_FETCH_BACKUP_INSTRUCTIONS.format(
                    script=EDITORIAL_FETCH_SCRIPT
                )
                # Codex stays read-only: full text is already in the prompt,
                # but it still has to search for other commentary sources.
                codex_extra = CODEX_EDITORIAL_BACKUP_SEARCH_INSTRUCTIONS
                codex_editorial_fetch = False
            else:
                claude_extra = EDITORIAL_FETCH_INSTRUCTIONS.format(
                    script=EDITORIAL_FETCH_SCRIPT
                )
                codex_extra = EDITORIAL_FETCH_INSTRUCTIONS.format(
                    script=EDITORIAL_FETCH_SCRIPT
                )
                codex_editorial_fetch = True

        report = ""
        backend = ""
        model = ""
        # Outside the Read dirs, so the model cannot see its own audit trail.
        read_log: Path | None = None
        if image_paths:
            fd, log_name = tempfile.mkstemp(prefix="appraisal_reads_", suffix=".log")
            os.close(fd)
            read_log = Path(log_name)
        try:
            for attempt in range(REPORT_TRUNCATION_RETRIES + 1):
                if read_log is not None:
                    read_log.write_text("", encoding="utf-8")
                report, backend, model = _run_appraisal_prompt(
                    system_prompt,
                    user_prompt,
                    read_dirs=read_dirs or None,
                    has_references=bool(references_block),
                    image_paths=image_paths or None,
                    bash_commands=bash_commands,
                    claude_extra=claude_extra,
                    codex_extra=codex_extra,
                    codex_editorial_fetch=codex_editorial_fetch,
                    read_log=read_log,
                )
                report = _strip_preamble(report)
                if not report or _is_report_complete(report):
                    break
                if attempt < REPORT_TRUNCATION_RETRIES:
                    print(
                        f"  [retry] backend returned {len(report):,} chars "
                        f"(< {REPORT_CHAR_FLOOR:,}); regenerating "
                        f"({attempt + 1}/{REPORT_TRUNCATION_RETRIES})",
                        file=sys.stderr,
                    )
            if read_log is not None and report and backend == "claude":
                _record_image_reads(article, image_paths, read_log)
        finally:
            if read_log is not None:
                read_log.unlink(missing_ok=True)
    if not report:
        return None
    if not _is_report_complete(report):
        print(
            f"  [fail] appraisal is only {len(report):,} chars "
            f"(< {REPORT_CHAR_FLOOR:,}) after "
            f"{REPORT_TRUNCATION_RETRIES + 1} attempt(s); the backend returned "
            f"a fragment, not writing a partial report",
            file=sys.stderr,
        )
        return None

    # Persist backend/model/timestamp on the article so render can show them
    # in the per-appraisal HTML footer (and on-demand re-renders read them
    # straight from selected_articles.json without needing the model again).
    from datetime import datetime
    from zoneinfo import ZoneInfo

    article["appraisal_backend"] = backend
    article["appraisal_model"] = model
    article["appraised_at"] = datetime.now(ZoneInfo("Asia/Taipei")).strftime(
        "%Y-%m-%d %H:%M %Z"
    )

    report_path.write_text(report + "\n", encoding="utf-8")
    return report_path


def appraise_selected(
    selected: list[dict],
    download_results: dict[str, Path | None],
    out_dir: Path,
) -> dict[str, Path | None]:
    """Appraise all selected articles that have PDFs."""
    results: dict[str, Path | None] = {}
    total = len(selected)
    for i, article in enumerate(selected, 1):
        pmid = str(article.get("pmid", ""))
        title = article.get("title", "")[:70]
        pdf_path = download_results.get(pmid)
        print(f"\n[{i}/{total}] 完整評讀：{title}...")
        if pdf_path is None:
            print("  [skip] PDF not downloaded")
            results[pmid] = None
            article["appraisal_status"] = AppraisalStatus.PDF_FAILED
            continue
        try:
            report_path = appraise_pdf(article, pdf_path, out_dir)
        except ArticleTooLargeError as e:
            print(f"  [skip] {e}", file=sys.stderr)
            results[pmid] = None
            article["appraisal_path"] = ""
            article["appraisal_status"] = AppraisalStatus.TOO_LARGE
            continue
        except (claude_exec.ClaudeLimitError, claude_exec.ClaudeAuthError):
            # claude-only mode: hit the usage-limit or the OAuth login expired.
            # Don't mark this article failed — let the caller wait (limit
            # window / re-login) and resume (appraise_pdf skips the
            # already-finished reports on re-entry).
            raise
        except Exception as e:
            print(f"  [warn] appraisal failed: {e}", file=sys.stderr)
            report_path = None
        results[pmid] = report_path
        article["appraisal_path"] = str(report_path) if report_path else ""
        article["appraisal_status"] = (
            AppraisalStatus.DONE if report_path else AppraisalStatus.FAILED
        )
    return results
