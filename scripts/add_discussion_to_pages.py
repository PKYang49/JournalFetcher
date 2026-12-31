"""Add the discussion features to weekly / appraisal pages already in docs/.

Pages rendered with JOURNAL_FETCHER_DISCUSSION=1 have them from the start.
This patches older pages in place instead of re-rendering them, so nothing
else in the published HTML changes:

  * appraisal pages get the split view with the discussion panel;
  * weekly pages get a 讀原文＋討論 link on review / guideline / consensus cards.

Preview by default; --apply writes. Safe to run again: pages and cards that
already have the markup are skipped.
"""

from __future__ import annotations

import argparse
import re
import sys
from functools import lru_cache
from html import escape, unescape
from pathlib import Path
from urllib.parse import unquote

from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from weekly import render  # noqa: E402
from weekly.process_appraisal_requests import (  # noqa: E402
    DOCS_DIR,
    WEEKLY_DIR,
    _article_identifiers,
    _articles_from_weekly_html,
    _load_json,
    _local_id_from_doi,
    _merge_article_record,
    _normalize_doi,
)

WEEK_RE = re.compile(r"20\d{2}-W\d{2}")
CARD_RE = re.compile(r"<article\b.*?</article>", re.DOTALL)
TITLE_RE = re.compile(r"<title>(.*?)</title>", re.DOTALL)
LINKS_RE = re.compile(r'(<div class="links">)(\s*)')


@lru_cache
def _week_records(week: str) -> list[dict]:
    records: list[dict] = []
    for name in ("articles.json", "selected_articles.json"):
        records += _load_json(WEEKLY_DIR / week / name, [])
    page = DOCS_DIR / f"{week}.html"
    if not records and page.exists():
        records = _articles_from_weekly_html(page)
    return records


def _record_for(records: list[dict], identifiers: set[str]) -> dict:
    merged: dict = {}
    for record in records:
        if identifiers.intersection(_article_identifiers(record)):
            merged = _merge_article_record(merged, record)
    return merged


def _card_article(card_html: str, records: list[dict]) -> dict:
    """Article behind a weekly card: the week's record when we still have it,
    otherwise what the card itself shows."""
    card = BeautifulSoup(card_html, "html.parser")
    doi_link = card.find("a", href=re.compile(r"^https://doi\.org/"))
    doi = unquote(doi_link["href"].removeprefix("https://doi.org/")) if doi_link else ""
    pmid_match = re.search(r'data-pmid="(\d+)"|[?&;]pmid=(\d+)|id="article-(\d+)"', card_html)
    pmid = next((group for group in pmid_match.groups() if group), "") if pmid_match else ""
    identifiers = {f"pmid:{pmid}"} if pmid else set()
    if doi:
        identifiers.add(f"doi:{_normalize_doi(doi)}")

    title, journal, pub_type = (
        node.get_text(" ", strip=True) if node else ""
        for node in (card.find("h2"), card.find("span", class_="tag"), card.select_one(".pub-type"))
    )
    shown = {"pmid": pmid, "doi": doi, "title": title, "journal_key": journal, "pub_type": pub_type}
    return {**shown, **_record_for(records, identifiers)}


def patch_weekly(html: str, week: str) -> tuple[str, int]:
    records = _week_records(week)
    added = 0

    def patch(match: re.Match[str]) -> str:
        nonlocal added
        card = match.group(0)
        if "read.html?" in card:
            return card
        url = render.reading_url(_card_article(card, records), week)
        if not url:
            return card
        link = f'<a href="{escape(url)}">讀原文＋討論</a>'
        patched, count = LINKS_RE.subn(
            lambda opening: f"{opening[1]}{opening[2]}{link}{opening[2] or ' '}", card, count=1
        )
        added += count
        return patched

    return CARD_RE.sub(patch, html), added


def _appraised_article(page: Path, title: str, records: list[dict]) -> dict:
    """Article behind docs/appraisals/<week>/<id>_<author>_<year>_appraisal.html."""
    url = f"appraisals/{page.parent.name}/{page.name}"
    file_id = page.name.split("_", 1)[0]
    for record in reversed(records):
        doi = str(record.get("doi") or "")
        if record.get("appraisal_url") == url or file_id in {
            str(record.get("pmid") or ""), _local_id_from_doi(doi) if doi else "",
        }:
            return {**record, "title": title}
    return {"pmid": file_id, "title": title}


def patch_appraisal(page: Path, html: str) -> str:
    if 'id="jf-discuss"' in html:
        return html
    week = page.parent.name
    title = TITLE_RE.search(html)
    article = _appraised_article(
        page, unescape(title[1]).strip() if title else "", _week_records(week)
    )
    panel = render.discussion_panel(article, week, "../../assets")
    head, body_end, tail = html.rpartition("</body>")
    return f"{head}{panel}\n{body_end}{tail}" if panel and body_end else html


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--docs", type=Path, default=ROOT / "docs", help="docs directory to patch")
    parser.add_argument("--apply", action="store_true", help="Write changes; default is preview only")
    args = parser.parse_args()

    changed: dict[Path, str] = {}
    links = 0
    skipped: list[Path] = []
    for page in sorted(args.docs.glob("20*-W*.html")):
        html = page.read_text(encoding="utf-8")
        patched, added = patch_weekly(html, page.stem)
        links += added
        if patched != html:
            changed[page] = patched
    weekly_pages = len(changed)
    for page in sorted((args.docs / "appraisals").glob("*/*.html")):
        html = page.read_text(encoding="utf-8")
        patched = patch_appraisal(page, html) if WEEK_RE.fullmatch(page.parent.name) else html
        if patched != html:
            changed[page] = patched
        elif 'id="jf-discuss"' not in html:
            skipped.append(page)

    if args.apply:
        for page, html in changed.items():
            page.write_text(html, encoding="utf-8")
    verb = "patched" if args.apply else "would patch"
    print(f"{verb} {weekly_pages} weekly page(s) with {links} reading link(s)")
    print(f"{verb} {len(changed) - weekly_pages} appraisal page(s)")
    for page in skipped:
        print(f"  no PMID / DOI, left as is: {page.relative_to(args.docs)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
