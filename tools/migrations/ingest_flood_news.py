"""Publish captured full-text articles with shared Raw, Bronze and Meta services."""

import argparse
import gc
import json
from pathlib import Path

import pyarrow as pa

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.flood_events.news_ingest import ingest_article
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.storage.iceberg import SourceObjectInventory, load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("/opt/flashflood"))
    parser.add_argument("--acquisition", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--catalog")
    args = parser.parse_args()
    settings = LakehouseSettings(_env_file=args.root / ".env", project_root=args.root)
    if args.catalog:
        settings = settings.model_copy(update={"polaris_catalog": args.catalog})
    catalog = load_polaris_catalog(settings)
    protected = [
        "bronze.historical_event_raw",
        "bronze.admin_boundary_raw",
        "silver.dim_basin",
        "silver.source_document",
        "silver.flood_event_mention",
        "silver.observed_flood_event",
        "silver.event_evidence",
        "silver.event_basin",
    ]

    def snapshots():
        return {
            name: catalog.load_table(tuple(name.split("."))).current_snapshot().snapshot_id
            for name in protected
            if catalog.table_exists(tuple(name.split(".")))
        }

    before = snapshots()
    table_store = IcebergTableStore(catalog)
    inventory = SourceObjectInventory(catalog)
    store = PyArrowS3ObjectStore.from_settings(settings)
    meta = MetaRecorder(table_store)
    acquisition = json.loads(args.acquisition.read_text())
    successes = [r for r in acquisition["results"] if r["status"] != "failed"]
    report = {
        "status": "running",
        "catalog": catalog.name,
        "full_text_rows": len(successes),
        "failed_urls": [r for r in acquisition["results"] if r["status"] == "failed"],
        "objects": [],
        "independent_review_pending": True,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for i, record in enumerate(successes, 1):
        report["objects"].append(
            ingest_article(
                args.root / record["path"],
                catalog=catalog,
                tables=table_store,
                inventory=inventory,
                store=store,
                meta=meta,
                root=args.root,
            )
        )
        args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        gc.collect()
        pa.default_memory_pool().release_unused()
        print(f"PASS news Raw/Bronze {i}/{len(successes)}", flush=True)
    target = catalog.load_table(("bronze", "news_article_raw"))
    snapshot = target.current_snapshot().snapshot_id
    for record in successes:
        assert (
            ingest_article(
                args.root / record["path"],
                catalog=catalog,
                tables=table_store,
                inventory=inventory,
                store=store,
                meta=meta,
                root=args.root,
            )["status"]
            == "skipped"
        )
        gc.collect()
        pa.default_memory_pool().release_unused()
    assert target.refresh().current_snapshot().snapshot_id == snapshot
    assert snapshots() == before
    report.update(
        status="passed",
        bronze_snapshot_id=snapshot,
        retry_snapshot_unchanged=True,
        other_inputs_and_silver_unchanged=True,
    )
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(f"PASS {len(successes)} full-text articles in {catalog.name}; rerun skipped", flush=True)


if __name__ == "__main__":
    main()
