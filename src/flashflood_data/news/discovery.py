"""Discover flood news from publisher RSS feeds and archive matching articles locally."""

import json
import re
import unicodedata
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

from flashflood_data.news import extractor, keywords
from flashflood_data.news.archive import archive_article
from flashflood_data.news.history import discover_history
from flashflood_data.news.seeds import canonicalize_url


def rss_candidates(xml, vocabulary):
    channel = ElementTree.fromstring(xml).find("channel")
    if channel is None:
        raise ValueError("expected an RSS channel")
    for item in channel.findall("item"):
        url = (item.findtext("link") or "").strip()
        parts = urlsplit(url)
        if parts.scheme != "https" or not parts.hostname or parts.username is not None:
            continue
        summary = extractor.extract(item.findtext("description") or "")["text"]
        hits = keywords.match(f"{item.findtext('title') or ''} {summary}", vocabulary)
        # A headline often mentions the flood while the body names the commune, or vice versa.
        if hits.get("flood") or keywords.place_hits(hits):
            yield canonicalize_url(url)


def collect(feeds, directory, vocabulary, fetcher, *, refresh=False, history_window=None):
    """Keep an ingest-compatible manifest, including failed URLs for the next run."""
    directory.mkdir(parents=True, exist_ok=True)
    manifest = directory / "acquisition.json"
    records = {}
    pending_refresh = set()
    if manifest.exists():
        previous = json.loads(manifest.read_text())
        pending_refresh.update(previous.get("pending_refresh", []))
        records = {row["url"]: row for row in previous["results"]}
    candidates = dict.fromkeys(url for url, row in records.items() if row["status"] == "failed")
    candidates.update(dict.fromkeys(sorted(pending_refresh)))
    errors = {}
    historical = {}
    if history_window:
        historical, errors = discover_history(
            *history_window, directory, vocabulary, fetcher, refresh=refresh
        )
        candidates.update(historical)
    feed_candidates = {}
    sources = {}
    for feed in dict.fromkeys(feeds):
        print(f"[RSS] {feed}", flush=True)
        response = fetcher.get(feed)
        if not response.ok:
            print(f"[RSS lỗi] {feed} | {response.error}", flush=True)
            errors[feed] = response.error
            continue
        try:
            found = dict.fromkeys(rss_candidates(response.html, vocabulary))
            feed_candidates[feed] = len(found)
            for url in found:
                sources.setdefault(url, []).append(feed)
            candidates.update(found)
            print(f"[RSS] {feed} | {len(found)} bài cần kiểm tra", flush=True)
        except (ElementTree.ParseError, ValueError) as exc:
            print(f"[RSS lỗi] {feed} | {exc}", flush=True)
            errors[feed] = str(exc)

    matched = new_articles = updated_articles = 0
    for index, url in enumerate(candidates, 1):
        origin = ", ".join(sources.get(url, [])) or ("sitemap" if url in historical else "retry")
        print(f"[{index}/{len(candidates)}] {origin} | {url}", flush=True)
        result = archive_article(
            url,
            directory=directory / "articles",
            fetcher=fetcher,
            refresh=(refresh or url in pending_refresh) and url not in historical,
        )
        if result["status"] == "failed":
            print(f"[Tải lỗi] {url} | {result['error']}", flush=True)
            # Keep a previous successful capture available when a refresh fails.
            if url in records and records[url]["status"] != "failed":
                errors[url] = result["error"]
                pending_refresh.add(url)
            else:
                records[url] = result
            continue
        pending_refresh.discard(url)
        article = json.loads(Path(result["path"]).read_text())
        hits = keywords.match(article["content_text"], vocabulary)
        flood_hits = hits.get("flood", [])
        # Accent folding conflates “lữ đoàn” (brigade) with “lũ” (flood).
        if flood_hits == ["lũ"] and not re.search(
            r"\b(?:lũ|lu)\b", unicodedata.normalize("NFC", article["content_text"]).casefold()
        ):
            flood_hits = []
        places = keywords.place_hits(hits)
        if flood_hits and places:
            prior_path = records.get(url, {}).get("path")
            if prior_path is None:
                new_articles += 1
                decision = "Mới"
            elif Path(prior_path).resolve() != Path(result["path"]).resolve():
                updated_articles += 1
                decision = "Cập nhật"
            else:
                decision = "Đã có"
            publication_day = historical.get(url) or records.get(url, {}).get("published_date")
            records[url] = {**result, "url": url, "title": article["title"]}
            if sources.get(url):
                records[url]["feeds"] = sources[url]
            if publication_day:
                records[url]["published_date"] = publication_day
            matched += 1
        else:
            decision = "Loại vì thiếu địa danh" if flood_hits else "Loại vì thiếu từ khóa lũ"
            records.pop(url, None)
        title = " ".join(article["title"].split())
        print(
            f"[{decision}] {title} | {url} | {result['status']} | "
            f"từ khóa={', '.join(flood_hits)} | địa danh={', '.join(places)}",
            flush=True,
        )

    report = {
        "status": "partial"
        if errors or any(r["status"] == "failed" for r in records.values())
        else "completed",
        "history_window": [day.isoformat() for day in history_window] if history_window else None,
        "history_candidates": len(historical),
        "pending_refresh": sorted(pending_refresh),
        "candidates_per_feed": feed_candidates,
        "new_articles": new_articles,
        "updated_articles": updated_articles,
        "candidate_count": len(candidates),
        "matched_this_run": matched,
        "errors": errors,
        "results": list(records.values()),
    }
    temporary = manifest.with_suffix(".tmp")
    temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    temporary.replace(manifest)
    return report
