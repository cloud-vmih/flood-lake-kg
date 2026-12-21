"""Run resumable calendar-month discovery, retaining a report even on partial runs."""

import argparse
import json
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


def windows(start, end):
    while start <= end:
        following = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
        yield start, min(end, following - timedelta(days=1))
        start = following


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", type=date.fromisoformat, default=date(2020, 1, 1))
    parser.add_argument(
        "--until",
        type=date.fromisoformat,
        default=datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date(),
    )
    parser.add_argument("--retry-partial", action="store_true")
    args = parser.parse_args()
    if args.since > args.until:
        parser.error("empty date range")
    root = Path(__file__).resolve().parents[2]
    directory = root / "dataset/news_crawl/rss"
    reports = directory / "backfill"
    reports.mkdir(parents=True, exist_ok=True)
    manifest = directory / "acquisition.json"
    failed = []
    for start, end in reversed(list(windows(args.since, args.until))):
        path = reports / f"{start}_{end}.json"
        if path.exists() and manifest.exists():
            previous = json.loads(path.read_text())
            if previous["status"] == "completed":
                continue
            if not args.retry_partial:
                failed.append(start)
                continue
        print(f"[month] {start} .. {end}", flush=True)
        result = subprocess.run(
            [
                sys.executable,
                "tools/news_crawl/discover_articles.py",
                "--history-only",
                "--since",
                str(start),
                "--until",
                str(end),
            ],
            cwd=root,
            check=False,
        )
        report = json.loads(manifest.read_text())
        if report.get("history_window") != [str(start), str(end)] or result.returncode not in (
            0,
            1,
        ):
            raise RuntimeError(f"Month interrupted, rerun from {start}")
        if result.returncode:
            failed.append(start)
        summary = {k: v for k, v in report.items() if k != "results"}
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(summary, ensure_ascii=False, indent=2))
        temp.replace(path)
    print(f"Partial months: {failed}", flush=True)
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
