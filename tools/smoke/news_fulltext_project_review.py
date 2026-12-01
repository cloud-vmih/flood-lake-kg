"""Publish actual captured articles into Raw/Bronze in the existing review services."""

import gc
import json

import pyarrow as pa
from flood_events_project_review import (
    _CATALOG,
    _REPORT,
    _ROOT,
    input_snapshots,
    require_isolated,
    review_catalog,
)

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.flood_events.news_ingest import ingest_article
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.storage.iceberg import SourceObjectInventory, load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    require_isolated()
    settings = LakehouseSettings(_env_file=_ROOT / ".env", project_root=_ROOT)
    main_catalog = load_polaris_catalog(settings)
    before = input_snapshots(main_catalog)
    catalog = review_catalog(settings)
    tables = IcebergTableStore(catalog)
    inventory = SourceObjectInventory(catalog)
    store = PyArrowS3ObjectStore.from_settings(settings)
    meta = MetaRecorder(tables)
    acquisition = json.loads(
        (_ROOT / "dataset/news_crawl/fulltext-pilot-20261116/acquisition.json").read_text()
    )
    successful = [r for r in acquisition["results"] if r["status"] != "failed"]
    kwargs = {
        "catalog": catalog,
        "tables": tables,
        "inventory": inventory,
        "store": store,
        "meta": meta,
        "root": _ROOT,
    }
    results = []
    for i, item in enumerate(successful, 1):
        local = _ROOT / item["path"]
        results.append(ingest_article(local, **kwargs))
        gc.collect()
        pa.default_memory_pool().release_unused()
        print(f"PASS Raw/Bronze {i}/{len(successful)}", flush=True)
    target = catalog.load_table(("bronze", "news_article_raw"))
    first = target.current_snapshot().snapshot_id
    parsed = target.scan().to_arrow().to_pylist()
    assert len(parsed) == len(successful) and all(r["triage_status"] == "review" for r in parsed)
    for record in successful:
        assert ingest_article(_ROOT / record["path"], **kwargs)["status"] == "skipped"
        gc.collect()
        pa.default_memory_pool().release_unused()
    assert target.refresh().current_snapshot().snapshot_id == first
    assert before == input_snapshots(main_catalog)
    report = {
        "status": "passed",
        "catalog": _CATALOG,
        "full_text_rows": len(parsed),
        "failed_urls": [r for r in acquisition["results"] if r["status"] == "failed"],
        "bronze_snapshot_id": first,
        "retry_snapshot_unchanged": True,
        "main_inputs_unchanged": True,
        "independent_review_pending": True,
        "objects": results,
    }
    path = _REPORT.parent / "news-fulltext-review.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(
        f"PASS {len(parsed)} real full-text rows; retry unchanged; main inputs unchanged",
        flush=True,
    )


if __name__ == "__main__":
    main()
