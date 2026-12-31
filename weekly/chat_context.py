"""Build and upload private article context bundles to Cloudflare R2.

The Cloudflare Worker reads `context/<identifier>.json` from the private R2
bucket (binding FILES) to stream Gemini API answers directly to the browser
without waiting for the local Mac worker. Full texts and appraisals stay inside
the private bucket behind Cloudflare Access and are never written to `docs/`.
"""

from __future__ import annotations

import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

from weekly import article_chat
from weekly.process_appraisal_requests import ROOT, _normalize_doi
from weekly.relay_client import access_headers

PMID_RE = re.compile(r"^\d{6,12}$")
DOI_RE = re.compile(r"^10\.\S+/\S+")

# Keep bundles comfortably within both Gemini's 1M-token context window and
# the Worker's 6 MB upload ceiling.
MAX_CONTEXT_CHARS = int(os.getenv("JOURNAL_FETCHER_CONTEXT_MAX_CHARS", "1800000"))
MAX_SUPPLEMENT_CHARS = int(os.getenv("JOURNAL_FETCHER_CONTEXT_SUPPLEMENT_CHARS", "400000"))
UPLOAD_TIMEOUT_SECONDS = 120


def _relay_params(article: dict) -> dict[str, str]:
    """Return validated `pmid` / `doi` query params accepted by the Worker."""
    pmid = str(article.get("pmid", "")).strip()
    if not PMID_RE.match(pmid):
        pmid = ""
    doi = _normalize_doi(str(article.get("doi", "")))
    if not DOI_RE.match(doi):
        doi = ""
    params: dict[str, str] = {}
    if pmid:
        params["pmid"] = pmid
    if doi:
        params["doi"] = doi
    return params


def _article_identifier(article: dict) -> str:
    params = _relay_params(article)
    if params.get("pmid"):
        return f"pmid:{params['pmid']}"
    if params.get("doi"):
        return f"doi:{params['doi']}"
    return ""


def _read_supplements(paths: tuple[Path, ...], budget_chars: int) -> list[dict[str, str]]:
    """Read supplement text files up to budget, preferring appendices first."""
    if not paths or budget_chars <= 0:
        return []
    ordered = sorted(
        paths,
        key=lambda p: (0 if "appendix" in p.name.lower() else 1, p.name.lower()),
    )
    items: list[dict[str, str]] = []
    remaining = budget_chars
    for path in ordered:
        if remaining <= 1000 or not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            continue
        if not text:
            continue
        if len(text) > remaining:
            text = text[:remaining]
        items.append({"name": path.name, "text": text})
        remaining -= len(text)
    return items


def build_context_payload(
    sources: article_chat.ArticleSources,
    *,
    week: str = "",
) -> dict:
    """Serialize ArticleSources into the JSON payload expected by the Worker."""
    article = sources.article
    identifier = _article_identifier(article)
    params = _relay_params(article)
    appraisal = (sources.appraisal or "").strip()
    fulltext = (sources.fulltext or "").strip()

    budget = max(0, MAX_CONTEXT_CHARS - len(appraisal) - 4000)
    if len(fulltext) > budget:
        fulltext = fulltext[:budget]
    remaining_for_supp = min(MAX_SUPPLEMENT_CHARS, max(0, budget - len(fulltext)))
    supplements = _read_supplements(sources.supplement_files, remaining_for_supp)

    parts = ["全文" if fulltext else "僅摘要（全文無法取得）"]
    if appraisal:
        parts.append("評讀報告")
    if supplements:
        parts.append("supplement")

    return {
        "version": 1,
        "identifier": identifier,
        "week": week,
        "article": {
            "title": str(article.get("title") or ""),
            "journal": str(article.get("journal") or article.get("journal_key") or ""),
            "year": str(article.get("year") or ""),
            "pub_type": str(article.get("pub_type") or ""),
            "doi": params.get("doi", ""),
            "pmid": params.get("pmid", ""),
            "abstract": str(article.get("abstract") or ""),
        },
        "fulltext": fulltext,
        "appraisal": appraisal,
        "supplements": supplements,
        "basis": "依據：" + "＋".join(parts),
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def _resolve_relay(url: str = "", token: str = "") -> tuple[str, str]:
    load_dotenv(ROOT / ".env")
    resolved_url = (url or os.getenv("FEEDBACK_ENDPOINT_URL", "")).strip()
    resolved_token = (token or os.getenv("FEEDBACK_SYNC_TOKEN", "")).strip()
    return resolved_url, resolved_token


def upload_context_payload(
    article: dict,
    payload: dict,
    *,
    url: str = "",
    token: str = "",
) -> bool:
    """PUT a prepared context JSON bundle to the private R2 bucket."""
    resolved_url, resolved_token = _resolve_relay(url, token)
    params = _relay_params(article)
    if not resolved_url or not resolved_token or not params:
        return False

    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    try:
        response = requests.put(
            resolved_url,
            params={"view": "context", **params},
            data=body,
            headers={
                **access_headers(),
                "Authorization": f"Bearer {resolved_token}",
                "Content-Type": "application/json; charset=utf-8",
            },
            timeout=UPLOAD_TIMEOUT_SECONDS,
            allow_redirects=False,
        )
    except requests.RequestException as exc:
        print(f"  [warn] context upload failed ({params}): {type(exc).__name__}", file=sys.stderr)
        return False

    if response.status_code != 200:
        print(
            f"  [warn] context upload rejected ({params}): HTTP {response.status_code} {response.text[:160]}",
            file=sys.stderr,
        )
        return False
    return True


def load_local_sources(week: str, article: dict) -> article_chat.ArticleSources:
    """Assemble ArticleSources from files already on disk (never downloads)."""
    target = {
        "week": week,
        "pmid": str(article.get("pmid", "")).strip(),
        "doi": str(article.get("doi", "")).strip(),
        "journal": str(article.get("journal") or article.get("journal_key") or "").strip(),
        "title": str(article.get("title") or "").strip(),
    }
    found_week, found = article_chat._find_article(target)
    merged = {**found, **{k: v for k, v in article.items() if v}}
    cache_dir = article_chat._cache_dir(target)
    pdf = article_chat._find_pdf(found_week or week, merged) or next(
        iter(sorted(cache_dir.glob("*.pdf"))), None
    )
    fulltext_path: Path | None = None
    cached_md = cache_dir / "article.md"
    if pdf is not None:
        fulltext_path = article_chat._fulltext_markdown(pdf, cache_dir)
    elif cached_md.is_file():
        fulltext_path = cached_md

    return article_chat.ArticleSources(
        article=merged,
        fulltext=fulltext_path.read_text(encoding="utf-8") if fulltext_path else "",
        fulltext_path=fulltext_path,
        appraisal=article_chat._find_appraisal(merged),
        supplement_files=article_chat._supplement_files(merged),
    )


def upload_context_for_article(
    week: str,
    article: dict,
    *,
    url: str = "",
    token: str = "",
) -> bool:
    """Build local context for one article and upload it to private R2."""
    if not _relay_params(article):
        return False
    sources = load_local_sources(week, article)
    if not sources.fulltext and not sources.appraisal and not sources.article.get("abstract"):
        return False
    payload = build_context_payload(sources, week=week)
    return upload_context_payload(sources.article, payload, url=url, token=token)


def list_remote_context_keys(
    *,
    url: str = "",
    token: str = "",
) -> dict[str, dict]:
    """Return {identifier: {updated_at, size}} currently stored in private R2."""
    resolved_url, resolved_token = _resolve_relay(url, token)
    if not resolved_url or not resolved_token:
        raise RuntimeError("FEEDBACK_ENDPOINT_URL and FEEDBACK_SYNC_TOKEN must be set")
    response = requests.get(
        resolved_url,
        params={"view": "context_keys"},
        headers={
            **access_headers(),
            "Authorization": f"Bearer {resolved_token}",
        },
        timeout=60,
        allow_redirects=False,
    )
    if response.status_code != 200:
        raise RuntimeError(f"context_keys failed: HTTP {response.status_code} {response.text[:200]}")
    data = response.json()
    return {
        str(item["identifier"]): {
            "updated_at": str(item.get("updated_at") or ""),
            "size": int(item.get("size") or 0),
        }
        for item in data.get("keys", [])
        if item.get("identifier")
    }
