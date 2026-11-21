"""Read actual news Bronze through production Silver transforms; no business writes."""

import json
import os
from pathlib import Path

from flashflood_data.pipelines.flood_events.config import load_mention_config
from flashflood_data.pipelines.flood_events.frames import independent_frame
from flashflood_data.pipelines.flood_events.mentions import extract_mentions_frame
from flashflood_data.pipelines.flood_events.reader import build_source_document_frame
from flashflood_data.pipelines.flood_events.staging import SparkFileStore
from flashflood_data.shared.spark.models import load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session, catalog_options
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager


def main():
    root = Path("/opt/flashflood")
    config = load_spark_runtime_config(root / "config/spark/local.yaml")
    mentions_config = load_mention_config(root / "config/pipelines/flood_events/mentions.yaml")
    review = "flood_event_review_news_fulltext_20261116"
    spark = build_spark_session(
        "real-news-read-only-review",
        config=config,
        pipeline="news_fulltext_review",
        pipeline_run_id="news-fulltext-20261116",
        build_signature="actual-bronze-news-production-transforms",
    )
    spark.sparkContext.setLogLevel("WARN")
    store = None
    try:
        for key, value in catalog_options({**os.environ, "POLARIS_CATALOG": review}).items():
            if key.startswith("spark.sql.catalog."):
                spark.conf.set(key, value)
        manager = SparkSnapshotManager(config.catalog_name)
        news_manager = SparkSnapshotManager(review)
        protected = [
            "bronze.historical_event_raw",
            "bronze.admin_boundary_raw",
            "silver.dim_basin",
            "meta.source_objects",
            "silver.source_document",
            "silver.flood_event_mention",
            "silver.observed_flood_event",
            "silver.event_evidence",
            "silver.event_basin",
        ]
        before = manager.pin(spark, protected)
        pins = {r.table: r for r in before}
        news_pins = news_manager.pin(spark, ["bronze.news_article_raw", "meta.source_objects"])
        news_pin = next(p for p in news_pins if p.table == "bronze.news_article_raw")
        parser_versions = (
            news_manager.read(spark, news_pin)
            .select("extractor_version")
            .distinct()
            .limit(2)
            .collect()
        )
        assert len(parser_versions) == 1
        docs = independent_frame(
            build_source_document_frame(spark, news_pins, catalog_name=review)
        ).cache()
        count = docs.count()
        assert 1 <= count <= 50
        assert docs.filter("document_type <> 'news' OR source_id <> 'flood_news_web'").count() == 0
        mentions = extract_mentions_frame(
            docs,
            manager.read(spark, pins[mentions_config.admin_input_table]),
            manager.read(spark, pins["meta.source_objects"]),
            config=mentions_config,
            admin_snapshot_id=pins[mentions_config.admin_input_table].snapshot_id,
            schema=spark.table(manager.qualify("silver.flood_event_mention")).schema,
        ).cache()
        assert mentions.filter("NOT _evidence_valid").count() == 0
        found = (
            mentions.select(
                "document_id",
                "document_version",
                "mention_id",
                "evidence_start",
                "evidence_end",
                "evidence_text_hash",
                "evidence_text",
                "review_status",
                "place_text",
                "time_precision",
                "time_text",
                "casualties",
            )
            .limit(1001)
            .collect()
        )
        assert 0 < len(found) <= 1000
        statuses = {
            r["review_status"]: r["count"]
            for r in mentions.groupBy("review_status").count().collect()
        }
        mapping = docs.select(
            "document_id", "document_version", "article_key", "source_url"
        ).collect()
        assert manager.pin(spark, protected) == before
        assert (
            news_manager.pin(spark, ["bronze.news_article_raw", "meta.source_objects"]) == news_pins
        )
        report = {
            "status": "passed",
            "mode": "read-only-business-tables",
            "news_catalog": review,
            "documents": count,
            "mentions": len(found),
            "html_parser_version": parser_versions[0][0],
            "extractor_version": mentions_config.extractor_version,
            "mentions_with_raw_time": sum(bool(r.time_text) for r in found),
            "mention_statuses": statuses,
            "all_evidence_spans_valid": True,
            "main_snapshots_unchanged": True,
            "news_snapshots": {p.table: p.snapshot_id for p in news_pins},
            "main_snapshots": {p.table: p.snapshot_id for p in before},
            "independent_review_pending": True,
            "precision_recall_measured": False,
            "documents_for_review": [r.asDict() for r in mapping],
            "mentions_for_review": [r.asDict() for r in found],
        }
        store = SparkFileStore(spark)
        uri = "s3://flood-review-news-fulltext-20261116/review-silver/news-fulltext-20261116.json"
        store.put(uri, json.dumps(report, ensure_ascii=False).encode())
        print(
            f"PASS real news: {count} documents, {len(found)} mentions; exact evidence; no Silver publication",
            flush=True,
        )
    finally:
        if store:
            store.io.close()
        spark.stop()


if __name__ == "__main__":
    main()
