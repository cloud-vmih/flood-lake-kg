"""Collect Sơn La flood news from RSS and optional historical news sitemaps."""

import argparse
import fcntl
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from flashflood_data.news.discovery import collect
from flashflood_data.news.fetcher import PoliteFetcher
from flashflood_data.news.keywords import load_keywords


def configured_feeds(path):
    lines = (line.strip() for line in path.read_text(encoding="utf-8").splitlines())
    urls = list(dict.fromkeys(line for line in lines if line and not line.startswith("#")))
    if not urls:
        raise ValueError(f"No RSS feeds in {path}")
    return urls


def main():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feed", action="append", help="Override configured feeds (repeatable)")
    parser.add_argument("--feeds-file", type=Path, default=root / "config/news_crawl/feeds.txt")
    parser.add_argument("--output", type=Path, default=Path("dataset/news_crawl/rss"))
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Refetch candidate articles instead of using cached copies",
    )
    parser.add_argument(
        "--since", type=date.fromisoformat, help="Also search historical news from YYYY-MM-DD"
    )
    parser.add_argument(
        "--until",
        type=date.fromisoformat,
        help="Inclusive end of historical search (default: today in Vietnam)",
    )
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="Continue with archived articles if some sources failed",
    )
    parser.add_argument(
        "--weekly-as-of",
        type=date.fromisoformat,
        help="Scan the last 14 days if the previous weekly scan is at least 7 days old",
    )
    args = parser.parse_args()
    if args.weekly_as_of and (args.since or args.until):
        parser.error("--weekly-as-of cannot be combined with --since or --until")
    if args.until and not args.since:
        parser.error("--until requires --since")
    end = args.until or datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date()
    if args.since and args.since > end:
        parser.error("--since must be on or before --until")
    args.output.mkdir(parents=True, exist_ok=True)
    feeds = args.feed or configured_feeds(args.feeds_file)
    vocabulary = load_keywords(root / "config/news_crawl/keywords_v2.yaml")
    with (args.output / ".collect.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.exit(1, "Another collection is using this output directory\n")
        report = collect(
            feeds,
            args.output,
            vocabulary,
            PoliteFetcher(timeout=15, retries=2),
            refresh=args.refresh,
            weekly_as_of=args.weekly_as_of,
            history_window=(args.since, end) if args.since else None,
        )
    print(
        f"{report['status']}: {report['candidate_count']} candidates, "
        f"{report['matched_this_run']} matching, {report['new_articles']} new, "
        f"{report['updated_articles']} updated. {args.output / 'acquisition.json'}"
    )
    if report["status"] == "partial" and args.allow_partial:
        failed = sum(row["status"] == "failed" for row in report["results"])
        print(
            f"Partial collection: {len(report['errors'])} source errors, {failed} failed articles"
        )
        if len(report["results"]) > failed:
            return 0
    return int(report["status"] != "completed")


if __name__ == "__main__":
    raise SystemExit(main())
