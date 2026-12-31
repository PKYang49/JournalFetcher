#!/usr/bin/env python3
"""Backfill private R2 article contexts for direct Cloudflare Worker Gemini chat.

Scans published appraisal pages (`docs/appraisals/*/*.html`) and locally cached
discussion PDFs (`output/chat/*`), builds JSON context bundles (full text,
appraisal, supplements) using files already on disk, and uploads missing ones
to the private R2 bucket (`FILES`, key `context/<identifier>.json`).

Usage:
  python3 scripts/sync_chat_contexts.py --dry-run
  python3 scripts/sync_chat_contexts.py --week 2026-W53
  python3 scripts/sync_chat_contexts.py --limit 20
  python3 scripts/sync_chat_contexts.py --force
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from weekly import article_chat, chat_context  # noqa: E402
from weekly.process_appraisal_requests import (  # noqa: E402
    DOCS_DIR,
    WEEKLY_DIR,
    _load_json,
)


def discover_cached_chat_targets() -> list[dict]:
    """Include reviews/guidelines already cached under output/chat/."""
    chat_dir = article_chat.CHAT_DIR
    if not chat_dir.is_dir():
        return []
    cached_dirs = {
        path.name
        for path in chat_dir.iterdir()
        if path.is_dir() and (any(path.glob("*.pdf")) or (path / "article.md").is_file())
    }
    if not cached_dirs:
        return []

    found: dict[str, dict] = {}
    for week_dir in sorted(WEEKLY_DIR.glob("20*-W*"), reverse=True):
        for name in ("articles.json", "selected_articles.json"):
            for item in _load_json(week_dir / name, []):
                ident = chat_context._article_identifier(item)
                if not ident or ident in found:
                    continue
                slug = article_chat._cache_dir({"pmid": item.get("pmid", ""), "doi": item.get("doi", "")}).name
                if slug in cached_dirs:
                    found[ident] = {
                        "week": week_dir.name,
                        "pmid": str(item.get("pmid") or "").strip(),
                        "doi": str(item.get("doi") or "").strip(),
                        "journal": str(item.get("journal") or item.get("journal_key") or "").strip(),
                        "title": str(item.get("title") or "").strip(),
                    }
    return list(found.values())


def discover_appraisal_targets(week_filter: str = "") -> list[dict]:
    """Read `<div id="jf-discuss">` metadata from published appraisal pages."""
    targets: dict[str, dict] = {}
    base = DOCS_DIR / "appraisals"
    if not base.is_dir():
        return []
    for html_path in sorted(base.glob("*/*.html"), reverse=True):
        week_dir = html_path.parent.name
        if week_filter and week_dir != week_filter:
            continue
        soup = BeautifulSoup(html_path.read_text(encoding="utf-8", errors="replace"), "html.parser")
        host = soup.find(id="jf-discuss")
        if host is None:
            continue
        article = {
            "week": str(host.get("data-week") or week_dir).strip(),
            "pmid": str(host.get("data-pmid") or "").strip(),
            "doi": str(host.get("data-doi") or "").strip(),
            "journal": str(host.get("data-journal") or "").strip(),
            "title": str(host.get("data-title") or "").strip(),
        }
        identifier = chat_context._article_identifier(article)
        if identifier and identifier not in targets:
            targets[identifier] = article
    return list(targets.values())


def main() -> int:
    parser = argparse.ArgumentParser(description="Upload local article contexts to private R2.")
    parser.add_argument("--dry-run", action="store_true", help="List targets without uploading")
    parser.add_argument("--force", action="store_true", help="Re-upload even if already present in R2")
    parser.add_argument("--week", default="", help="Only sync one week folder (e.g. 2026-W53)")
    parser.add_argument("--limit", type=int, default=0, help="Max articles to upload (0 = all)")
    args = parser.parse_args()

    load_dotenv(ROOT / ".env")
    targets = discover_appraisal_targets(week_filter=args.week)
    if not args.week:
        seen = {chat_context._article_identifier(t) for t in targets}
        for item in discover_cached_chat_targets():
            ident = chat_context._article_identifier(item)
            if ident and ident not in seen:
                seen.add(ident)
                targets.append(item)
    print(f"[sync] discovered {len(targets)} target(s)")

    remote: dict[str, dict] = {}
    if not args.dry_run and not args.force:
        try:
            remote = chat_context.list_remote_context_keys()
            print(f"[sync] {len(remote)} context(s) already in R2")
        except Exception as exc:
            print(f"[sync] error listing remote keys: {exc}", file=sys.stderr)
            return 1

    to_upload = [
        item for item in targets
        if args.force or chat_context._article_identifier(item) not in remote
    ]
    if args.limit > 0:
        to_upload = to_upload[: args.limit]
    print(f"[sync] {len(to_upload)} article(s) queued for upload")

    if args.dry_run:
        for item in to_upload[:20]:
            ident = chat_context._article_identifier(item)
            print(f"  - {item['week']} {ident} {item['title'][:70]}")
        if len(to_upload) > 20:
            print(f"  ... and {len(to_upload) - 20} more")
        return 0

    uploaded = 0
    skipped = 0
    failed = 0
    for idx, item in enumerate(to_upload, 1):
        ident = chat_context._article_identifier(item)
        try:
            sources = chat_context.load_local_sources(item["week"], item)
            if not sources.fulltext and not sources.appraisal and not sources.article.get("abstract"):
                skipped += 1
                continue
            payload = chat_context.build_context_payload(sources, week=item["week"])
            ok = chat_context.upload_context_payload(sources.article, payload)
        except Exception as exc:  # noqa: BLE001
            print(f"  [{idx}/{len(to_upload)}] FAIL {ident}: {type(exc).__name__}: {exc}", file=sys.stderr)
            failed += 1
            continue
        if ok:
            uploaded += 1
            if uploaded <= 5 or uploaded % 25 == 0 or idx == len(to_upload):
                print(
                    f"  [{idx}/{len(to_upload)}] ok {ident} "
                    f"({payload['basis']}, ft={len(payload['fulltext']):,}c, app={len(payload['appraisal']):,}c)"
                )
        else:
            failed += 1

    print(f"[sync] done: uploaded={uploaded}, skipped={skipped}, failed={failed}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
