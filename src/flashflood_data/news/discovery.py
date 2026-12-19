"""Discover flood news from publisher RSS feeds and archive matching articles locally."""

import json
import re
import unicodedata
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

from flashflood_data.news import extractor, keywords
from flashflood_data.news.archive import PARSER_VERSION, archive_article
from flashflood_data.news.history import discover_history
from flashflood_data.news.seeds import canonicalize_url

SON_LA_NEWS = "https://baosonla.vn/sitemap/news.xml"


def _matches(text, vocabulary):
    hits = keywords.match(text, vocabulary)
    # Accent folding conflates "lũ" with "lữ đoàn" and "Hoa Lư".
    if hits.get("flood") == ["lũ"] and not re.search(
        r"\b(?:lũ|lu)\b", unicodedata.normalize("NFC", text).casefold()
    ):
        hits.pop("flood")
    return hits


def son_la_candidates(xml, vocabulary):
    root = ElementTree.fromstring(xml)
    if root.tag.split("}")[-1] != "urlset":
        raise ValueError("expected a news sitemap")
    for item in root.findall("{*}url"):
        url = (item.findtext("{*}loc") or "").strip()
        parts = urlsplit(url)
        if parts.scheme != "https" or parts.netloc not in {"baosonla.vn", "baosonla.org.vn"}:
            continue
        title = item.findtext("{*}news/{*}title") or ""
        if _matches(title, vocabulary).get("flood"):
            # Both names lead to the same publisher and article.
            yield (
                canonicalize_url(parts._replace(netloc="baosonla.vn").geturl()),
                item.findtext("{*}news/{*}publication_date"),
            )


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
        hits = _matches(f"{item.findtext('title') or ''} {summary}", vocabulary)
        # A headline often mentions the flood while the body names the commune, or vice versa.
        if hits.get("flood") or keywords.place_hits(hits):
            yield canonicalize_url(url)


def collect(
    feeds, directory, vocabulary, fetcher, *, refresh=False, history_window=None, weekly_as_of=None
):
    """Keep an ingest-compatible manifest, including failed URLs for the next run."""
    if weekly_as_of and history_window:
        raise ValueError("choose either a weekly or an explicit historical scan")
    directory.mkdir(parents=True, exist_ok=True)
    manifest = directory / "acquisition.json"
    records = {}
    pending_refresh = set()
    previous = {}
    if manifest.exists():
        previous = json.loads(manifest.read_text())
        pending_refresh.update(previous.get("pending_refresh", []))
        records = {row["url"]: row for row in previous["results"]}
    # Upgrade archived pages even if the link has left the live feed. Reuse the
    # stored response without a network request, including on weekly scans.
    if previous.get("parser_version") != PARSER_VERSION:
        for url, row in records.items():
            if row["status"] == "failed":
                continue
            upgraded = archive_article(url, directory=directory / "articles", fetcher=fetcher)
            if upgraded["status"] == "failed":
                raise ValueError(f"Cannot reparse archived article {url}: {upgraded['error']}")
            row.update(upgraded)
    candidates = dict.fromkeys(url for url, row in records.items() if row["status"] == "failed")
    candidates.update(dict.fromkeys(sorted(pending_refresh)))
    errors = {}
    historical = {}
    last_scan = previous.get("last_weekly_scan")
    if weekly_as_of and (not last_scan or (weekly_as_of - date.fromisoformat(last_scan)).days >= 7):
        history_window = weekly_as_of - timedelta(days=13), weekly_as_of
    if history_window:
        print(f"[Sitemap] {history_window[0]} → {history_window[1]}", flush=True)
        historical, errors = discover_history(
            *history_window, directory, vocabulary, fetcher, refresh=refresh
        )
        if weekly_as_of and not errors:
            last_scan = weekly_as_of.isoformat()
        candidates.update(historical)
    feed_candidates = {}
    sources = {}
    sitemap_dates = {}
    for feed in dict.fromkeys(feeds):
        label = "Sitemap" if feed == SON_LA_NEWS else "RSS"
        print(f"[{label}] {feed}", flush=True)
        response = fetcher.get(feed)
        if not response.ok:
            print(f"[{label} lỗi] {feed} | {response.error}", flush=True)
            errors[feed] = response.error
            continue
        try:
            if feed == SON_LA_NEWS:
                found = dict(son_la_candidates(response.html, vocabulary))
                sitemap_dates.update(found)
            else:
                found = dict.fromkeys(rss_candidates(response.html, vocabulary))
            feed_candidates[feed] = len(found)
            for url in found:
                sources.setdefault(url, []).append(feed)
            candidates.update(found)
            print(f"[{label}] {feed} | {len(found)} bài cần kiểm tra", flush=True)
        except (ElementTree.ParseError, ValueError) as exc:
            print(f"[{label} lỗi] {feed} | {exc}", flush=True)
            errors[feed] = str(exc)

    matched = new_articles = updated_articles = 0
    for index, url in enumerate(candidates, 1):
        origin = ", ".join(sources.get(url, [])) or ("sitemap" if url in historical else "retry")
        print(f"[{index}/{len(candidates)}] {origin} | {url}", flush=True)
        result = archive_article(
            url,
            directory=directory / "articles",
            fetcher=fetcher,
            sitemap_published_at=sitemap_dates.get(url)
            or records.get(url, {}).get("sitemap_published_at"),
            refresh=(refresh or url in pending_refresh) and url not in historical,
        )
        if result["status"] == "failed":
            print(f"[Tải lỗi] {url} | {result['error']}", flush=True)
            if sitemap_dates.get(url):
                result["sitemap_published_at"] = sitemap_dates[url]
            # Keep a previous successful capture available when a refresh fails.
            if url in records and records[url]["status"] != "failed":
                errors[url] = result["error"]
                pending_refresh.add(url)
            else:
                records[url] = result
            continue
        pending_refresh.discard(url)
        article = json.loads(Path(result["path"]).read_text())
        hits = _matches(article["content_text"], vocabulary)
        flood_hits = hits.get("flood", [])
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
        "parser_version": PARSER_VERSION,
        "last_weekly_scan": last_scan,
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
