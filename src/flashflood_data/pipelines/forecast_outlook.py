"""Archive experimental IFS basin and Tomorrow.io point comparisons for replay."""

import argparse
import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from math import fsum, isfinite

import httpx
from pydantic import TypeAdapter

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.live.threshold_policy import read_reference
from flashflood_data.pipelines.silver_weather.openweather import MonitoringPoint
from flashflood_data.serving.live.forecast_outlook import comparison, point_outlook, screening
from flashflood_data.serving.trino import TrinoReader, TrinoTableMissing, sql_text, weather_snapshot
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore

JOB = "gold_forecast_rainfall_outlook"
TABLE = ("gold", "forecast_rainfall_outlook")
SILVER = "silver.basin_weather_value"
BRONZE = "bronze.tomorrow_1min_forecast"
POLICY = "rainfall-outlook-pdir-reference-v1"
HOUR = timedelta(hours=1)


def _digest(value):
    return sha256(json.dumps(value, sort_keys=True, default=datetime.isoformat).encode()).hexdigest()


def _time(value):
    return f"from_iso8601_timestamp({sql_text(value.isoformat())})"


def _read_ifs(trino, snapshot, reference, cutoff):
    return trino.query(f"""
        SELECT basin_id, basin_version, source_slice_id, source_revision, value, valid_coverage_fraction,
            to_iso8601(model_run_time) AS model_run_time, to_iso8601(available_at) AS available_at,
            to_iso8601(window_start) AS window_start, to_iso8601(window_end) AS window_end
        FROM lakehouse.{SILVER} FOR VERSION AS OF {snapshot}
        WHERE basin_version = {sql_text(reference["basin_version"])}
          AND source_id = 'ifs_openmeteo' AND source_product = 'ecmwf_ifs'
          AND variable = 'precipitation' AND unit = 'mm' AND value_kind = 'interval_sum'
          AND model_run_time <= available_at AND model_run_time <= window_start
          AND available_at <= least(window_end, {_time(cutoff)})
          AND window_start >= {_time(cutoff - 30 * HOUR)}
          AND window_end <= {_time(cutoff + 24 * HOUR)}
          AND window_end = date_add('hour', 1, window_start)
    """, max_rows=200_000)


def _rows_ifs(readings, reference):
    cycles = defaultdict(dict)
    for row in readings:
        basin = row["basin_id"]
        if basin not in reference["thresholds"]:
            continue
        cycle, end, available = (datetime.fromisoformat(row[field]) for field in
                                 ("model_run_time", "window_end", "available_at"))
        versions = cycles[basin, cycle]
        rank = (available, row["source_revision"], row["source_slice_id"])
        if end not in versions or rank > versions[end][0]:
            versions[end] = (rank, row)

    for (basin, cycle), windows in cycles.items():
        for end in sorted(windows):
            for hours in (1, 3, 6):
                start = end - hours * HOUR
                slots = [windows.get(end - offset * HOUR) for offset in range(hours)]
                if start < cycle or any(slot is None for slot in slots):
                    continue
                available = max(slot[0][0] for slot in slots)
                values = [slot[1]["value"] for slot in slots]
                coverage = min(slot[1]["valid_coverage_fraction"] for slot in slots)
                valid = all(value is not None and isfinite(value) and value >= 0 for value in values)
                rainfall = fsum(values) if valid else None
                result = comparison(reference, basin, hours, rainfall,
                                    screening(reference, reference["basin_version"], start, end))
                if valid and not reference["minimum_weather_coverage"] <= coverage <= 1:
                    result = {"status": "INSUFFICIENT_COVERAGE", "threshold_mm": None, "exceeds": None}
                yield {
                    "scope_id": reference["scope_id"], "source_id": "ifs_openmeteo", "basin_id": basin,
                    "basin_version": reference["basin_version"], "model_run_time": cycle,
                    "available_at": available, "window_start": start, "window_end": end,
                    "window_hours": hours, "coverage_fraction": coverage, "rainfall_mm": rainfall,
                    "source_revisions": [f"{slot[1]['source_slice_id']}:{slot[1]['source_revision']}" for slot in slots],
                    **result,
                }


def _point_rows(trino, reference, settings, cutoff):
    points = TypeAdapter(list[MonitoringPoint]).validate_json(
        (settings.project_root / "config/pipelines/weather/tomorrow_sonla_pilot_points.json").read_bytes()
    )
    points_by_id = defaultdict(list)
    for point in points:
        points_by_id[point.location_id].append(point)
    if not points_by_id:
        return None, []
    try:
        snapshots = trino.query('SELECT snapshot_id FROM lakehouse.bronze."tomorrow_1min_forecast$snapshots" '
                                'ORDER BY committed_at DESC LIMIT 1', max_rows=1)
    except TrinoTableMissing:
        return None, []
    if not snapshots:
        return None, []
    snapshot = int(snapshots[0]["snapshot_id"])
    observations = trino.query(f"""
        SELECT location_id, forecast_revision_id, rainfall_mm, quality_status,
            to_iso8601(valid_start) AS valid_start, to_iso8601(valid_end) AS valid_end,
            to_iso8601(retrieved_at) AS retrieved_at
        FROM lakehouse.{BRONZE} FOR VERSION AS OF {snapshot}
        WHERE retrieved_at > {_time(cutoff - 24 * HOUR)} AND retrieved_at <= {_time(cutoff)}
          AND location_id IN ({", ".join(sql_text(id_) for id_ in points_by_id)})
    """, max_rows=100_000)
    revisions = defaultdict(list)
    for row in observations:
        revisions[row["location_id"], row["forecast_revision_id"]].append(row)
    rows = []
    for (location, revision), forecast in revisions.items():
        available = max(datetime.fromisoformat(row["retrieved_at"]) for row in forecast)
        start = min(datetime.fromisoformat(row["valid_start"]) for row in forecast).isoformat()
        for point in points_by_id[location]:
            result = point_outlook({"window_start": start, "forecast": forecast}, point, reference, available)
            rows.append({
                "scope_id": "sonla-pilot", "source_id": "tomorrow_io", "basin_id": point.basin_id,
                "basin_version": point.basin_version, "location_id": location,
                "sampling_version": point.sampling_version,
                "available_at": available, "window_start": datetime.fromisoformat(result["window_start"]),
                "window_end": datetime.fromisoformat(result["window_end"]), "window_hours": 1,
                "source_revisions": [revision], "coverage_fraction": result["valid_minutes"] / 60,
                **{key: result[key] for key in ("rainfall_mm", "status", "threshold_mm", "exceeds")},
            })
    return snapshot, rows


def archive_outlook(trino, store, settings, *, cutoff, run_id):
    reference = read_reference(settings.project_root)
    silver = weather_snapshot(trino)
    ifs = list(_rows_ifs(_read_ifs(trino, silver, reference, cutoff), reference)) if silver else []
    bronze, points = _point_rows(trino, reference, settings, cutoff)
    rows = [*ifs, *points]
    store.ensure_table(TABLE)
    if not rows:
        return {"status": "no_data", "ifs_rows": 0, "point_rows": 0}
    for row in rows:
        row["reference_version"] = reference["version"]
        row["policy_version"] = POLICY
        row["outlook_id"] = _digest(row)
    meta = MetaRecorder(store)
    started = datetime.now(UTC)
    audit = {
        "pipeline_run_id": JOB + "-" + _digest(run_id), "orchestrator_run_id": run_id,
        "job_name": JOB, "config_hash": reference["reference_sha256"], "started_at": started,
        "status": "running", "retry_count": 0, "published_at": None,
    }
    meta.record_run(audit)
    try:
        snapshot = store.upsert_keyed_rows(TABLE, ("outlook_id",), rows)
        finished = datetime.now(UTC)
        refs = [(table, id_) for table, id_ in ((SILVER, silver if ifs else None),
                                                (BRONZE, bronze if points else None)) if id_ is not None]
        output = ".".join(TABLE)
        meta.record_snapshot_refs([
            {"pipeline_run_id": audit["pipeline_run_id"], "table_name": table,
             "iceberg_snapshot_id": id_, "role": role, "quality_status": "warning",
             "created_at": finished}
            for table, id_, role in [(name, number, "input") for name, number in refs]
            + [(output, snapshot, "output")]
        ])
        meta.record_lineages([
            {"pipeline_run_id": audit["pipeline_run_id"], "input_table": table, "input_snapshot_id": id_,
             "output_table": output, "output_snapshot_id": snapshot, "transform_role": "derive",
             "mapping_version": POLICY, "created_at": finished}
            for table, id_ in refs
        ])
        audit.update(status="succeeded_with_warning", finished_at=finished,
                     published_at=finished, output_row_count=len(rows))
        meta.record_run(audit)
    except Exception as error:
        audit.update(status="failed", finished_at=datetime.now(UTC),
                     published_at=None, error_code=type(error).__name__)
        meta.record_run(audit)
        raise
    return {"status": "experimental", "snapshot_id": snapshot, "ifs_rows": len(ifs), "point_rows": len(points)}


def run(trino_url, cutoff, run_id):
    settings = LakehouseSettings()
    with httpx.Client(base_url=trino_url, headers={"X-Trino-User": "forecast-outlook"}) as client:
        return archive_outlook(TrinoReader(client, query_timeout=90),
                               IcebergTableStore(load_polaris_catalog(settings)), settings,
                               cutoff=cutoff, run_id=run_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-url", default="http://127.0.0.1:8083")
    parser.add_argument("--as-of", type=datetime.fromisoformat)
    options = parser.parse_args()
    now = datetime.now(UTC)
    cutoff = options.as_of or now
    if cutoff.utcoffset() is None or cutoff > now:
        parser.error("--as-of must be timezone-aware and no later than now")
    print(json.dumps(run(options.trino_url, cutoff, f"manual-{cutoff.isoformat()}")))
