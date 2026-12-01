"""Exercise historical Landing/Bronze on existing Compose services, in a review catalog."""

import json
from pathlib import Path

from flood_events_project_review import (
    _CATALOG,
    _REPORT,
    _ROOT,
    input_snapshots,
    require_isolated,
    review_catalog,
    rows,
)

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.flood_events.historical_ingest import (
    HistoricalEventIngest,
    build_historical_ingest,
)
from flashflood_data.storage.iceberg import load_polaris_catalog


def main():
    require_isolated()
    if "historical_ingest" not in _CATALOG:
        raise ValueError("use a dedicated historical-ingest review ID")
    settings = LakehouseSettings(_env_file=None, project_root=_ROOT)
    main_catalog = load_polaris_catalog(settings)
    before = input_snapshots(main_catalog)
    main_inventory_before = (
        main_catalog.load_table(("meta", "source_objects")).current_snapshot().snapshot_id
    )
    catalog = review_catalog(settings)
    service = build_historical_ingest(_ROOT, catalog_name=_CATALOG)
    landed = service.land(run_id="historical-review-land")
    original_qualities = service.meta.record_qualities
    failure = {"pending": True}

    def fail_once(records):
        if failure["pending"]:
            failure["pending"] = False
            raise OSError("injected real post-commit historical audit failure")
        return original_qualities(records)

    service.meta.record_qualities = fail_once
    try:
        service.bronze(landed["object_id"], run_id="historical-review-audit-failure")
    except OSError:
        pass
    else:
        raise AssertionError("audit failure injection did not run; use a fresh review ID")
    service.meta.record_qualities = original_qualities
    committed = (
        catalog.load_table(("bronze", "historical_event_raw")).current_snapshot().snapshot_id
    )
    repaired = service.bronze(landed["object_id"], run_id="historical-review-repair")
    assert repaired["snapshot_id"] == committed
    retry_raw = service.land(run_id="historical-review-land-retry")
    assert (
        retry_raw["raw_reused"]
        and retry_raw["inventory_snapshot_id"] == landed["inventory_snapshot_id"]
    )
    assert (
        service.bronze(landed["object_id"], run_id="historical-review-no-op")["status"] == "skipped"
    )
    actual = rows(catalog, "bronze.historical_event_raw")
    assert len(actual) == 32 and repaired["non_event_rows"] == 2
    source_object = service.inventory.available_objects(
        service.config.source_id, object_ids=[landed["object_id"]]
    )[0]
    raw_key = source_object.object_uri.removeprefix("s3://")
    assert service.objects.sha256(raw_key) == landed["checksum"]
    # Corrupt only the temporary download. The immutable Raw bytes stay intact.
    probe = HistoricalEventIngest(
        root=_ROOT,
        config=service.config.model_copy(update={"parser_version": "integrity-probe"}),
        inventory=service.inventory,
        object_store=service.objects,
        table_store=service.tables,
        meta=service.meta,
    )
    original_download = service.objects.download

    def corrupt_download(key, local):
        original_download(key, local)
        Path(local).write_bytes(b"corrupt local download")

    probe.objects.download = corrupt_download
    try:
        probe.bronze(landed["object_id"], run_id="historical-review-integrity-probe")
    except ValueError as error:
        assert "checksum" in str(error)
    else:
        raise AssertionError("corrupt download did not block publication")
    finally:
        probe.objects.download = original_download
    assert (
        catalog.load_table(("bronze", "historical_event_raw")).current_snapshot().snapshot_id
        == committed
    )
    assert service.objects.sha256(raw_key) == landed["checksum"]
    assert before == input_snapshots(main_catalog)
    rejected = rows(catalog, "quarantine.rejected_objects")
    assert any(
        r["object_id"] == landed["object_id"] and r["rule_id"] == "historical_raw_integrity"
        for r in rejected
    )
    assert (
        main_inventory_before
        == main_catalog.load_table(("meta", "source_objects")).current_snapshot().snapshot_id
    )
    report = {
        "status": "passed",
        "catalog": _CATALOG,
        "object_id": landed["object_id"],
        "parser_version": service.parser_version,
        "source_rows": len(actual),
        "non_event_rows": 2,
        "snapshot_id": committed,
        "raw_retry_reused": True,
        "bronze_retry_skipped": True,
        "audit_repair_snapshot_unchanged": True,
        "corrupt_download_blocked": True,
        "raw_bytes_unchanged": True,
        "corrupt_object_quarantined": True,
        "main_catalog_unchanged": True,
    }
    (_REPORT.parent / "historical-ingest-review.json").write_text(
        json.dumps(report, indent=2) + "\n"
    )
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
