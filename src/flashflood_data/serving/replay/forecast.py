"""Point-in-time forecast comparisons for an immutable historical timeline."""

from collections import defaultdict
from datetime import datetime, timedelta
from math import fsum, isfinite

from neo4j import Query, RoutingControl
from neo4j.exceptions import DriverError, Neo4jError

from flashflood_data.serving.live.forecast_outlook import comparison, reference_data, screening
from flashflood_data.serving.trino import (
    ServingUnavailable,
    TrinoTableMissing,
    sql_text,
    weather_snapshot,
)

_HOUR = timedelta(hours=1)
_TABLE = "silver.basin_weather_value"
_SOURCE = {"ifs_openmeteo": "ifs", "gfs_surface": "gfs"}
# Scheduled availability assumptions for a backfill, never stored as provider timestamps.
_DELAY = {"ifs": timedelta(hours=7), "gfs": timedelta(hours=4)}
_HORIZON = {"ifs": 360, "gfs": 12}


def _timestamp(value):
    return f"from_iso8601_timestamp({sql_text(value.isoformat())})"


def _snapshot(reader, pinned):
    if pinned is None:
        return weather_snapshot(reader)
    rows = reader.query(
        f"""
        SELECT 1 FROM lakehouse.meta.table_snapshot_ref ref
        JOIN lakehouse.meta.pipeline_runs run ON run.pipeline_run_id=ref.pipeline_run_id
        WHERE ref.table_name IN ('{_TABLE}','flood_lakehouse.{_TABLE}')
          AND ref.role='output' AND ref.iceberg_snapshot_id={pinned}
          AND run.status IN ('succeeded','succeeded_with_warning')
        LIMIT 1
        """,
        max_rows=1,
    )
    if not rows:
        raise ServingUnavailable("Replay forecast snapshot has no successful audit")
    return pinned


def _read(reader, snapshot, basin_version, basin, first, last, hours, latest_cutoff, availability):
    actual_cutoff = (
        f"AND available_at <= {_timestamp(latest_cutoff)}" if availability == "recorded" else ""
    )
    return reader.query(
        f"""
        SELECT source_id, source_product, source_cycle_id, source_grid_version,
          source_slice_id, source_revision, value, valid_coverage_fraction,
          to_iso8601(model_run_time) AS model_run_time, to_iso8601(available_at) AS available_at,
          to_iso8601(window_end) AS window_end
        FROM lakehouse.{_TABLE} FOR VERSION AS OF {snapshot}
        WHERE basin_id={sql_text(basin)} AND basin_version={sql_text(basin_version)}
          AND (
            (source_id='ifs_openmeteo' AND source_product='ecmwf_ifs' AND variable='precipitation')
            OR (source_id='gfs_surface' AND source_product='noaa_gfs_surface_flux' AND variable='surface_runoff')
          )
          AND unit='mm' AND value_kind='interval_sum'
          AND window_end=date_add('hour',1,window_start)
          AND window_end > {_timestamp(first - hours * _HOUR)} AND window_end <= {_timestamp(last)}
          AND model_run_time <= window_start
          AND model_run_time >= {_timestamp(first - max(_HORIZON.values()) * _HOUR)}
          AND model_run_time <= {_timestamp(latest_cutoff)}
          AND available_at >= model_run_time {actual_cutoff}
        """,
        max_rows=30_000,
    )


def _cycles(rows, minimum_coverage):
    sources = defaultdict(dict)
    for row in rows:
        value, coverage = row["value"], row["valid_coverage_fraction"]
        if (
            value is None
            or not isfinite(value)
            or value < 0
            or not minimum_coverage <= coverage <= 1
        ):
            continue
        source = _SOURCE[row["source_id"]]
        cycle = datetime.fromisoformat(row["model_run_time"])
        end = datetime.fromisoformat(row["window_end"])
        if not 0 < (end - cycle) / _HOUR <= _HORIZON[source]:
            continue
        key = (cycle, row["source_cycle_id"], row["source_grid_version"], row["source_revision"])
        window = sources[source].setdefault(key, {})
        if end in window:
            raise ServingUnavailable("Replay forecast has duplicate slices within a revision")
        window[end] = row
    return sources


def _forecast(cycles, source, target, hours, cutoff, availability, reference, basin, context):
    start = target - hours * _HOUR
    ends = [start + step * _HOUR for step in range(1, hours + 1)]
    best = None
    best_rank = None
    for (cycle, cycle_id, grid, revision), windows in cycles.get(source, {}).items():
        if cycle > start or any(end not in windows for end in ends):
            continue
        selected = [windows[end] for end in ends]
        recorded = max(datetime.fromisoformat(row["available_at"]) for row in selected)
        if recorded <= cutoff:
            available = recorded
            basis = "recorded"
        elif availability == "estimated" and cycle + _DELAY[source] <= cutoff:
            available = cycle + _DELAY[source]
            basis = "estimated"
        else:
            continue
        # A later downloaded revision cannot replace an already recorded forecast for the same cycle.
        # In an archive reconstruction prefer the first local revision of that cycle.
        rank = (
            cycle,
            basis == "recorded",
            recorded.timestamp() if basis == "recorded" else -recorded.timestamp(),
            grid,
            revision,
        )
        if best_rank is not None and rank <= best_rank:
            continue
        best_rank = rank
        best = (cycle, cycle_id, grid, available, recorded, basis, selected)
    if best is None:
        return None
    cycle, cycle_id, grid, available, recorded, basis, selected = best
    value = fsum(row["value"] for row in selected)
    status = screening(reference, context["basin_version"], start, target)
    if reference and reference["scope_id"] != context["scope_id"]:
        status = "NO_REFERENCE"
    threshold = None
    if source == "ifs":
        check = comparison(reference, basin, hours, value, status)
        threshold, status = check["threshold_mm"], check["status"]
    elif status == "EXPERIMENTAL":
        profile = reference["profiles"].get("runoff_3h_mm")
        if hours == 3 and list(profile or ()) == [
            selected[0]["source_id"],
            selected[0]["source_product"],
            grid,
        ]:
            threshold = reference["thresholds"].get(basin, {}).get("runoff_3h_mm")
        if threshold is None:
            status = "NO_REFERENCE"
    return {
        "value_mm": value,
        "threshold_mm": threshold,
        "exceeds": value >= threshold if threshold is not None else None,
        "status": status,
        "reference_version": reference.get("version") if threshold is not None else None,
        "model_run_time": cycle.isoformat(),
        "available_at": available.isoformat(),
        "recorded_available_at": recorded.isoformat(),
        "availability_basis": basis,
        "lead_hours": (target - cycle) / _HOUR,
        "source_cycle_id": cycle_id,
        "source_revisions": [
            f"{row['source_slice_id']}:{row['source_revision']}" for row in selected
        ],
        "coverage": min(row["valid_coverage_fraction"] for row in selected),
    }


def _graph(driver, context, basin):
    version = context["graph_version"]
    if driver is None:
        return {"status": "UNAVAILABLE", "graph_version": version}
    query = """
        MATCH (:KG_GRAPH_VERSION {graph_version:$version, scope_id:$scope, status:'READY'})
        MATCH (b:BasinNode {graph_version:$version, basin_id:$basin})
        CALL (b) {
          OPTIONAL MATCH (b)<-[:LOCATED_IN {graph_version:$version}]-(f:FacilityNode {graph_version:$version})
          RETURN count(DISTINCT f) AS facilities
        }
        CALL (b) {
          OPTIONAL MATCH (b)<-[:INTERSECTS {graph_version:$version}]-(r:RoadEdgeNode {graph_version:$version})
          RETURN count(DISTINCT r) AS road_edges
        }
        RETURN facilities, road_edges
        LIMIT 1
    """
    try:
        rows, _, _ = driver.execute_query(
            Query(query, timeout=5),
            version=version,
            scope=context["scope_id"],
            basin=basin,
            routing_=RoutingControl.READ,
        )
        if rows:
            return {
                "status": "OK",
                "graph_version": version,
                "facilities": rows[0]["facilities"],
                "road_edges": rows[0]["road_edges"],
            }
    except (DriverError, Neo4jError):
        pass
    return {"status": "UNAVAILABLE", "graph_version": version}


def replay_forecast(repository, timeline, basin, *, hours, lead, availability, pinned, driver):
    run = timeline["run"]
    context = run["exposure_context"]
    if (
        context.get("scope_id") != run["spatial_scope_id"]
        or not context.get("basin_version")
        or not context.get("graph_version")
    ):
        raise ServingUnavailable("Replay forecast requires the pinned basin and graph versions")
    times = [datetime.fromisoformat(slot["slot_time"]) for slot in timeline["slots"]]
    try:
        snapshot = _snapshot(repository.trino, pinned)
    except TrinoTableMissing:
        if pinned is not None:
            raise
        snapshot = None
    reference = reference_data()
    rows = (
        _read(
            repository.trino,
            snapshot,
            context["basin_version"],
            basin,
            times[0],
            times[-1],
            hours,
            times[-1] - lead * _HOUR,
            availability,
        )
        if snapshot
        else []
    )
    cycles = _cycles(rows, reference.get("minimum_weather_coverage", 0.8))
    slots = []
    for slot, target in zip(timeline["slots"], times, strict=True):
        cutoff = target - lead * _HOUR
        slots.append(
            {
                "slot_index": slot["slot_index"],
                "slot_time": slot["slot_time"],
                "cutoff": cutoff.isoformat(),
                **{
                    source: _forecast(
                        cycles,
                        source,
                        target,
                        hours,
                        cutoff,
                        availability,
                        reference,
                        basin,
                        context,
                    )
                    for source in ("ifs", "gfs")
                },
            }
        )
    return {
        "replay_run_id": run["replay_run_id"],
        "basin_id": basin,
        "weather_snapshot_id": str(snapshot) if snapshot else None,
        "window_hours": hours,
        "lead_hours": lead,
        "availability": availability,
        "kg": _graph(driver, context, basin)
        if any(
            row[source] and row[source]["exceeds"] is not None
            for row in slots
            for source in ("ifs", "gfs")
        )
        else {"status": "NO_FORECAST", "graph_version": context["graph_version"]},
        "slots": slots,
    }
