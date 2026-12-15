"""Publish pilot basin forecasts from an archived Tomorrow.io Bronze snapshot."""

import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from pyiceberg.expressions import And, GreaterThanOrEqual, In, LessThanOrEqual

from flashflood_data.pipelines.silver_weather.openweather import aggregate_minute_forecasts
from flashflood_data.pipelines.weather_ingest.openweather_publish import (
    MAPPING_KEY,
    SILVER_KEY,
    _physical_row,
    _write_rows,
    validate_mapping_version,
)
from flashflood_data.shared.metadata.service import MetaRecorder


def publish_basin_forecast(
    store, points, *, namespace, as_of, valid_start, valid_end, min_coverage,
):
    """Pin Bronze, aggregate each minute, and publish versioned pilot tables."""
    if not re.fullmatch(r"smoke_[a-z0-9_]+", namespace):
        raise ValueError("pilot mapping requires a smoke_* namespace")
    if not points:
        raise ValueError("at least one monitoring point is required")
    options = {
        "as_of": as_of, "valid_start": valid_start, "valid_end": valid_end,
        "min_coverage": min_coverage,
    }
    started = datetime.now(UTC)
    aggregate_minute_forecasts([], points, **options)
    bronze = (namespace, "tomorrow_1min_forecast")
    mapping = (namespace, "basin_monitoring_point")
    silver = (namespace, "basin_1min_forecast")
    point_rows = [point.model_dump() for point in points]
    validate_mapping_version(store, mapping, point_rows)

    table = store.catalog.load_table(bronze)
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise ValueError("Bronze has no forecast snapshot")
    # A pilot forecast is valid for an hour. Do not substitute a stale revision.
    source = table.scan(
        snapshot_id=snapshot.snapshot_id,
        row_filter=And(
            In("location_id", {point.location_id for point in points}),
            GreaterThanOrEqual("retrieved_at", as_of - timedelta(hours=1)),
            LessThanOrEqual("retrieved_at", as_of),
        ),
    ).to_arrow().to_pylist()
    revisions = defaultdict(list)
    for row in source:
        key = row["location_id"], row["forecast_revision_id"]
        revisions[key].append({
            field: value.isoformat() if isinstance(value, datetime) else value
            for field, value in row.items()
        })
    rows = aggregate_minute_forecasts(list(revisions.values()), points, **options)
    physical = [
        {**_physical_row(row), "forecast_revision_refs": json.dumps(row["forecast_revision_refs"])}
        for row in rows
    ]
    mapping_snapshot = _write_rows(store, mapping, MAPPING_KEY, point_rows)
    silver_snapshot = _write_rows(store, silver, SILVER_KEY, physical)

    meta = MetaRecorder(store, namespace)
    run_id = f"tomorrow-silver-{uuid4().hex}"
    now = datetime.now(UTC)
    output_table = ".".join(silver)
    counts = Counter(row["quality_status"] for row in rows)
    incomplete = counts["PARTIAL"] + counts["NO_DATA"]
    versions = {point.sampling_version for point in points}
    for input_table, input_snapshot in ((bronze, snapshot.snapshot_id), (mapping, mapping_snapshot)):
        meta.record_lineage(
            pipeline_run_id=run_id, input_table=".".join(input_table),
            input_snapshot_id=input_snapshot, output_table=output_table,
            output_snapshot_id=silver_snapshot, transform_role="aggregate",
            mapping_version=next(iter(versions)) if len(versions) == 1 else None,
            created_at=now,
        )
    meta.record_snapshot_ref(
        pipeline_run_id=run_id, table_name=output_table,
        iceberg_snapshot_id=silver_snapshot, role="output",
        quality_status="warning" if incomplete else "passed", created_at=now,
    )
    meta.record_run({
        "pipeline_run_id": run_id, "job_name": "tomorrow_bronze_to_silver",
        "config_hash": hashlib.sha256(json.dumps(
            [point_rows, options], default=str, sort_keys=True,
        ).encode()).hexdigest(),
        "started_at": started, "finished_at": now, "published_at": now,
        "status": "succeeded_with_warning" if incomplete else "succeeded",
        "retry_count": 0, "input_row_count": len(source), "output_row_count": len(rows),
        "quality_result_json": json.dumps(counts),
    })
    return {
        "pipeline_run_id": run_id, "bronze_snapshot_id": snapshot.snapshot_id,
        "mapping_snapshot_id": mapping_snapshot, "silver_snapshot_id": silver_snapshot,
        "rows": len(rows), "quality": dict(counts),
    }
