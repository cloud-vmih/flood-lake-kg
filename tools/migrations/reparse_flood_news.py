"""Reparse a bounded captured news batch with shared Bronze writer and audit."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from pyiceberg.expressions import In

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.news.archive import PARSER_VERSION, verified_article
from flashflood_data.pipelines.flood_events.news_ingest import TABLE, article_identity, bronze_row
from flashflood_data.pipelines.flood_events.normalize import digest
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.shared.spark.quality import quality_rows
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("/opt/flashflood"))
    parser.add_argument("--acquisition", type=Path, required=True)
    parser.add_argument("--catalog")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    settings = LakehouseSettings(_env_file=args.root / ".env", project_root=args.root)
    if args.catalog:
        settings = settings.model_copy(update={"polaris_catalog": args.catalog})
    catalog = load_polaris_catalog(settings)
    tables = IcebergTableStore(catalog)
    store = PyArrowS3ObjectStore.from_settings(settings)
    acquisition = json.loads(args.acquisition.read_text())
    records = [(args.root / r["path"]) for r in acquisition["results"] if r["status"] != "failed"]
    if not 1 <= len(records) <= 100:
        raise ValueError("reparse requires a bounded batch of 1..100 existing articles")
    prepared = [(p, verified_article(p, reextract=True)) for p in records]
    ids = [article_identity(r)[1] for _, r in prepared]
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate Raw objects in reparse batch")
    inventory = catalog.load_table(("meta", "source_objects"))
    pin = inventory.current_snapshot().snapshot_id
    raw = {
        r["object_id"]: r
        for r in inventory.scan(row_filter=In("object_id", ids)).to_arrow().to_pylist()
    }
    if set(raw) != set(ids):
        raise ValueError("all responses must already be available in Raw inventory")
    policy = load_quality_policy(args.root / "config/quality/bronze_flood_news.yaml")
    signature = digest([catalog.name, sorted(ids), pin, PARSER_VERSION, policy.policy_id])
    run_id = "news-reparse-" + signature
    rows = []
    for (_, record), oid in zip(prepared, ids, strict=True):
        source = raw[oid]
        if source["status"] != "available" or source["checksum"] != record["raw_checksum"]:
            raise ValueError("registered Raw differs from archive")
        if store.sha256(source["object_uri"].removeprefix("s3://")) != source["checksum"]:
            raise ValueError("Raw read-back checksum mismatch")
        row = bronze_row(record, object_id=oid, run_id=run_id)
        row["retrieved_at"] = source["retrieved_at"]
        rows.append(row)
    before = catalog.load_table(("bronze", "news_article_raw")).current_snapshot().snapshot_id
    audit = SparkAudit(MetaRecorder(tables))
    request = SparkAuditRequest(
        run_id,
        run_id,
        "flood_news_to_bronze",
        signature,
        digest([PARSER_VERSION, policy.policy_id]),
        policy.policy_id,
        PARSER_VERSION,
        (PinnedSnapshot("meta.source_objects", pin),),
        (TABLE,),
        datetime.now(UTC),
        input_object_ids=tuple(sorted(ids)),
    )
    audit.start(request)
    try:
        snapshot = tables.replace_objects_rows(("bronze", "news_article_raw"), ids, rows)
        findings = [
            QualityFinding("news_raw_integrity", "passed", "fatal", True, 0),
            QualityFinding("news_text_integrity", "passed", "fatal", True, 0),
            QualityFinding(
                "news_independent_review_pending", "failed", "warning", len(rows), len(rows)
            ),
        ]
        table = catalog.load_table(("bronze", "news_article_raw"))
        audit.finalize_success(
            request,
            [PublishedSnapshot(TABLE, snapshot, len(rows), len(list(table.scan().plan_files())))],
            quality_rows=quality_rows(
                findings, pipeline_run_id=run_id, dataset_id=TABLE, checked_at=datetime.now(UTC)
            ),
        )
    except Exception as error:
        try:
            audit.finalize_failure(request, "news_reparse_" + type(error).__name__.lower())
        except Exception as audit_error:  # noqa: BLE001 - preserve primary failure
            error.add_note(f"News reparse audit also failed: {audit_error}")
        raise
    assert tables.replace_objects_rows(("bronze", "news_article_raw"), ids, rows) == snapshot
    assert inventory.refresh().current_snapshot().snapshot_id == pin
    report = {
        "status": "passed",
        "catalog": catalog.name,
        "articles": len(rows),
        "parser_version": PARSER_VERSION,
        "before_snapshot": before,
        "bronze_snapshot_id": snapshot,
        "inventory_snapshot_unchanged": True,
        "inventory_snapshot_id": pin,
        "retry_snapshot_unchanged": True,
        "pipeline_run_id": run_id,
        "raw_objects_reused": len(ids),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
