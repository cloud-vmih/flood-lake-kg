"""Capture actual response bytes and full text for the existing pilot URL list."""

import argparse
import json
from pathlib import Path

from flashflood_data.news.archive import archive_article
from flashflood_data.news.fetcher import PoliteFetcher


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    source = json.loads(args.input.read_text())
    urls = list(dict.fromkeys(r.get("canonical_url") or r["url"] for r in source))
    if args.limit:
        urls = urls[: args.limit]
    args.output.mkdir(parents=True, exist_ok=True)
    fetcher = PoliteFetcher(timeout=15, retries=1)
    results = []
    for url in urls:
        result = archive_article(
            url, directory=args.output / "articles", fetcher=fetcher, refresh=args.refresh
        )
        results.append(result)
        (args.output / "acquisition.json").write_text(
            json.dumps(
                {
                    "status": "running" if len(results) < len(urls) else "completed",
                    "target_count": len(urls),
                    "results": results,
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n"
        )
        print(f"{len(results)}/{len(urls)} {result['status']} {url}", flush=True)
    print(
        json.dumps(
            {
                "captured": sum(r["status"] != "failed" for r in results),
                "failed": sum(r["status"] == "failed" for r in results),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
