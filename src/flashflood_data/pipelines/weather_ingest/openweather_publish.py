"""Publish a bounded batch of archived OpenWeather captures into the lakehouse."""

import hashlib
import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from flashflood_data.pipelines.silver_weather.openweather import (
    MonitoringPoint,
    aggregate_minute_forecasts,
)
from flashflood_data.pipelines.weather_ingest.openweather import Capture
from flashflood_data.shared.contracts import SourceObjectRow
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.storage.iceberg import SourceObjectInventory
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectPublisher

BRONZE_KEY = ("location_id", "forecast_revision_id", "valid_start")
MAPPING_KEY = ("basin_id", "basin_version", "sampling_version", "location_id")
SILVER_KEY = (*MAPPING_KEY[:3], "forecast_set_id", "valid_start")


def _archive(publisher, capture, run_id, prefix):
    base = f"{prefix}/{capture.object_id}"
    source_uri = capture.source_uri
    with TemporaryDirectory(prefix="openweather-publish-") as work:
        payload_path = Path(work) / "response.json"
        payload_path.write_bytes(capture.raw)
        payload = publisher.publish_file(
            payload_path, final_key=f"{base}/response.json",
            run_id=run_id, media_type="application/json",
        )
        manifest_path = Path(work) / "manifest.json"
        manifest_path.write_text(json.dumps({
            "object_id": capture.object_id,
            "request_id": capture.request_id,
            "location_id": capture.location_id,
            "retrieved_at": capture.retrieved_at.astimezone(UTC).isoformat(),
            "source_uri": source_uri,
            **({"source_id": capture.source_id, "source_version": capture.source_version,
                "product": capture.product} if capture.source_id == "tomorrow_io" else {}),
            "object_uri": payload.object_uri,
            "checksum": payload.checksum,
        }, sort_keys=True), encoding="utf-8")
        manifest = publisher.publish_file(
            manifest_path, final_key=f"{base}/manifest.json",
            run_id=run_id, media_type="application/json",
        )
    return SourceObjectRow(
        object_id=capture.object_id, asset_id=capture.request_id,
        source_id=capture.source_id, source_version=capture.source_version, source_type="dynamic",
        product=capture.product, object_uri=payload.object_uri, manifest_uri=manifest.object_uri,
        media_type=payload.media_type, size_bytes=payload.size_bytes, checksum=payload.checksum,
        source_uri=source_uri, retrieved_at=capture.retrieved_at,
        first_seen_at=capture.retrieved_at, ingest_run_id=run_id,
        selection_json=json.dumps({"location_id": capture.location_id}),
    )


def _physical_row(row):
    return {
        key: datetime.fromisoformat(value)
        if key in {"valid_start", "valid_end", "retrieved_at"} else value
        for key, value in row.items()
        if key != "as_of_time"
    }


def _write_rows(store, table, keys, rows):
    # Bound each Iceberg key predicate for a manual batch spanning many basins.
    for start in range(0, len(rows), 256):
        snapshot = store.upsert_keyed_rows(table, keys, rows[start:start + 256])
    return snapshot


def validate_mapping_version(store, mapping, point_rows):
    """Require a new sampling version when published points change."""
    for key in {tuple(row[name] for name in MAPPING_KEY[:3]) for row in point_rows}:
        scope = dict(zip(MAPPING_KEY[:3], key, strict=True))
        existing = store.get_keyed_rows(mapping, scope, create_if_missing=False)
        planned = [row for row in point_rows if all(row[k] == v for k, v in scope.items())]
        if existing and existing != planned:
            by_location = {row["location_id"]: row for row in existing}
            if any(by_location.get(row["location_id"], row) != row for row in planned) or (
                set(by_location) - {row["location_id"] for row in planned}
            ):
                raise ValueError(f"mapping changed for {key}; use a new sampling_version")


def publish_point_forecasts(
    captures: list[Capture],
    points: list[MonitoringPoint],
    *,
    as_of: datetime,
    valid_start: datetime,
    valid_end: datetime,
    min_coverage: float,
    store: IcebergTableStore,
    publisher: ObjectPublisher,
    smoke_namespace: str | None = None,
):
    """Archive inputs and publish Bronze, Silver and run evidence with keyed writes."""
    products = {(capture.source_id, capture.interval_minutes) for capture in captures}
    if len(products) != 1:
        raise ValueError("provide captures from one provider and forecast interval per batch")
    source_id, interval_minutes = products.pop()
    resolution = "minutely" if interval_minutes == 1 else "15min"
    bronze_name = (
        "tomorrow_1min_forecast" if source_id == "tomorrow_io"
        else f"openweather_{resolution}_forecast"
    )
    if source_id == "tomorrow_io":
        resolution = "1min"
    bronze = (smoke_namespace or "bronze", bronze_name)
    mapping = (smoke_namespace or "silver", "basin_monitoring_point")
    silver = (smoke_namespace or "silver", f"basin_{resolution}_forecast")
    meta_namespace = smoke_namespace or "meta"
    options = {"as_of": as_of, "valid_start": valid_start, "valid_end": valid_end,
                   "min_coverage": min_coverage, "interval_minutes": interval_minutes}
    captures = list({capture.object_id: capture for capture in captures}.values())
    if not captures:
        raise ValueError("at least one capture is required")
    if any(point.sampling_version == "fixture" for point in points) and not smoke_namespace:
        raise ValueError("fixture mapping requires a smoke namespace")
    # Validate the mapping and the time window before making any lakehouse writes.
    aggregate_minute_forecasts([], points, **options)
    point_rows = [point.model_dump() for point in points]
    validate_mapping_version(store, mapping, point_rows)

    run_id = f"{source_id}-{uuid4().hex}"
    meta = MetaRecorder(store, meta_namespace)
    run = {
        "pipeline_run_id": run_id,
        "job_name": f"{source_id}_raw_to_silver",
        "config_hash": hashlib.sha256(json.dumps(
            [point_rows, options], default=str, sort_keys=True,
        ).encode()).hexdigest(),
        "started_at": datetime.now(UTC),
        "status": "running",
        "retry_count": 0,
        "published_at": None,
        "input_row_count": len(captures),
    }
    meta.record_run(run)
    try:
        product_prefix = "one_call_4" if source_id == "openweather" else captures[0].product
        prefix = f"{source_id}/{smoke_namespace or product_prefix}"
        archive = [_archive(publisher, capture, run_id, prefix) for capture in captures]
        inventory = SourceObjectInventory(store.catalog, (meta_namespace, "source_objects"))
        inventory.register_many(archive)

        revisions = {}
        for capture in captures:
            raw = publisher.read_existing(f"{prefix}/{capture.object_id}/response.json")
            if hashlib.sha256(raw).hexdigest() != capture.checksum:
                raise ValueError(f"archived capture checksum mismatch: {capture.object_id}")
            try:
                rows = capture.parse(raw)
            except (TypeError, ValueError) as exc:
                meta.record_quality(
                    pipeline_run_id=run_id, dataset_id=".".join(bronze),
                    rule_id="minute_timeline_contract", scope_key=capture.object_id,
                    check_phase="pre_commit", status="failed", severity="reject",
                    checked_at=datetime.now(UTC),
                    observed_value_json=json.dumps({"error": type(exc).__name__}),
                )
                raise
            first = rows[0]
            key = first["location_id"], first["forecast_revision_id"]
            order = first["retrieved_at"], first["object_id"]
            if key not in revisions or order < revisions[key][0]:
                revisions[key] = order, rows

        selected = []
        for key, (order, rows) in sorted(revisions.items()):
            scope = dict(zip(BRONZE_KEY[:2], key, strict=True))
            existing = store.get_keyed_rows(bronze, scope)
            if existing and (existing[0]["retrieved_at"].isoformat(),
                             existing[0]["object_id"]) <= order:
                rows = [
                    {field: value.isoformat() if isinstance(value, datetime) else value
                     for field, value in row.items()} for row in existing
                ]
            selected.append(rows)
        bronze_snapshot = _write_rows(
            store, bronze, BRONZE_KEY,
            [_physical_row(row) for rows in selected for row in rows],
        )
        mapping_snapshot = _write_rows(store, mapping, MAPPING_KEY, point_rows)
        silver_rows = aggregate_minute_forecasts(selected, points, **options)
        physical = [_physical_row(row) for row in silver_rows]
        for row in physical:
            row["forecast_revision_refs"] = json.dumps(row["forecast_revision_refs"])
        silver_snapshot = _write_rows(store, silver, SILVER_KEY, physical)
        now = datetime.now(UTC)
        counts = Counter(row["quality_status"] for row in silver_rows)
        incomplete = counts["PARTIAL"] + counts["NO_DATA"]
        meta.record_quality(
            pipeline_run_id=run_id, dataset_id=".".join(silver), rule_id="point_coverage",
            status="failed" if incomplete else "passed", severity="warning",
            checked_at=now, failed_row_count=incomplete, observed_value_json=json.dumps(counts),
            snapshot_table=".".join(silver), snapshot_id=silver_snapshot,
        )
        for table, snapshot, status in (
            (bronze, bronze_snapshot, "passed"),
            (mapping, mapping_snapshot, "passed"),
            (silver, silver_snapshot, "warning" if incomplete else "passed"),
        ):
            meta.record_snapshot_ref(
                pipeline_run_id=run_id, table_name=".".join(table),
                iceberg_snapshot_id=snapshot, role="output", quality_status=status,
                created_at=now,
            )
        meta.record_lineages([
            {"pipeline_run_id": run_id, "input_object_id": rows[0]["object_id"],
                 "output_table": ".".join(bronze), "output_snapshot_id": bronze_snapshot,
                 "transform_role": "parse", "created_at": now}
            for rows in selected
        ] + [
            {"pipeline_run_id": run_id, "input_table": ".".join(table), "input_snapshot_id": snapshot,
                 "output_table": ".".join(silver), "output_snapshot_id": silver_snapshot,
                 "transform_role": "aggregate", "created_at": now}
            for table, snapshot in ((bronze, bronze_snapshot), (mapping, mapping_snapshot))
        ])
        run.update(
            status="succeeded_with_warning" if incomplete else "succeeded",
            finished_at=now, published_at=now, output_row_count=len(silver_rows),
            quality_result_json=json.dumps(counts),
        )
    except (RuntimeError, OSError, ValueError, TypeError, KeyError) as exc:
        run.update(status="failed", finished_at=datetime.now(UTC), error_code=type(exc).__name__)
        meta.record_run(run)
        raise
    meta.record_run(run)
    return {"pipeline_run_id": run_id, "status": run["status"], "quality": dict(counts),
            "snapshots": dict(zip(
                map(".".join, (bronze, mapping, silver)),
                (bronze_snapshot, mapping_snapshot, silver_snapshot), strict=True,
            ))}


# Keep the historical entry point available for existing local callers.
publish_openweather = publish_point_forecasts
