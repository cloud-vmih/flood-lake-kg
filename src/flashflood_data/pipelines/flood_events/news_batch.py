"""Publish outstanding articles from the cumulative RSS archive."""

import json
from pathlib import Path

from pyiceberg.expressions import In

from flashflood_data.news.archive import PARSER_VERSION, verified_article
from flashflood_data.news.screening import relevant_report
from flashflood_data.pipelines.flood_events.news_ingest import (
    article_identity,
    ingest_article,
    news_run_id,
)
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.storage.iceberg import SourceObjectInventory


def pending_articles(runtime, records, *, excluded=None):
    root = runtime.root
    policy = load_quality_policy(root / "config/quality/bronze_flood_news.yaml")
    articles = {}
    for record in records:
        if record["status"] == "failed":
            continue
        path = root / record["path"]
        article = verified_article(path)
        if "content_text" in article and not relevant_report(article["content_text"]):
            if excluded is not None:
                excluded.append(article["canonical_url"])
            continue
        _, object_id = article_identity(article)
        run_id = news_run_id(runtime.catalog.name, object_id, policy.policy_id)
        articles[object_id] = (path, run_id, article["content_text_checksum"])

    if not articles:
        return []

    table = runtime.table_store.ensure_table(("bronze", "news_article_raw"))
    rows = (
        table.scan(
            row_filter=In("object_id", list(articles)),
            selected_fields=("object_id", "ingest_run_id", "text_checksum", "extractor_version"),
        )
        .to_arrow()
        .to_pylist()
    )
    runs = runtime.table_store.get_meta_rows(
        ("meta", "pipeline_runs"), "pipeline_run_id", [run for _, run, _ in articles.values()]
    )
    succeeded = {
        run["pipeline_run_id"]
        for run in runs
        if run["status"] in {"succeeded", "succeeded_with_warning"}
    }
    # A Bronze commit may have succeeded before its audit failed. Replay such objects.
    for row in rows:
        object_id = row["object_id"]
        if object_id not in articles:
            continue
        _, run_id, checksum = articles[object_id]
        if (
            row["ingest_run_id"] == run_id
            and run_id in succeeded
            and row["extractor_version"] == PARSER_VERSION
            and row["text_checksum"] == checksum
        ):
            del articles[object_id]
    return [path for path, _, _ in articles.values()]


def publish_news(runtime, manifest: Path, *, max_articles=None):
    records = json.loads(manifest.read_text())["results"]
    # Fresh RSS items can lack a date until Bronze parses the HTML. Prefer them
    # to the dated historical backlog, newest publication first within history.
    records.sort(key=lambda r: r.get("published_date") or "9999-12-31", reverse=True)
    excluded = []
    pending = pending_articles(runtime, records, excluded=excluded)
    if excluded:
        print(f"[Scope] {len(excluded)} articles retained locally for review only", flush=True)
    remaining = 0
    if max_articles is not None:
        if type(max_articles) is not int or max_articles < 1:
            raise ValueError("max_articles must be a positive integer")
        remaining = max(len(pending) - max_articles, 0)
        pending = pending[:max_articles]
    if pending:
        inventory = SourceObjectInventory(runtime.catalog)
        for index, path in enumerate(pending, 1):
            article = json.loads(path.read_text())
            title = " ".join(article["title"].split())
            print(
                f"[Bronze {index}/{len(pending)}] {title} | {article['canonical_url']}", flush=True
            )
            result = ingest_article(
                path,
                catalog=runtime.catalog,
                tables=runtime.table_store,
                inventory=inventory,
                store=runtime.object_store,
                meta=runtime.meta,
                root=runtime.root,
            )
            print(f"[Bronze] {result['status']} | {article['canonical_url']}", flush=True)
    return {
        "available": sum(row["status"] != "failed" for row in records) - len(excluded),
        "processed": len(pending),
        **({"remaining": remaining} if max_articles is not None else {}),
    }
