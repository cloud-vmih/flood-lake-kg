"""Resolve Crossing inputs from successful Road and River publication evidence."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, BooleanExpression, EqualTo, In, IsNull, NotEqualTo, Or
from pyiceberg.table import Table

from flashflood_data.pipelines.silver_crossings.config import CrossingsConfig
from flashflood_data.pipelines.silver_crossings.models import (
    BASIN_INPUT,
    OSM_INPUT,
    RIVER_INPUT,
    ROAD_INPUT,
    VERSION_FIELDS,
    CrossingInputBundle,
    validate_input_schema,
)
from flashflood_data.pipelines.silver_river.pipeline import JOB_NAME as RIVER_JOB
from flashflood_data.pipelines.silver_river.pipeline import RIVER_OUTPUTS
from flashflood_data.pipelines.silver_road.pipeline import JOB_NAME as ROAD_JOB
from flashflood_data.pipelines.silver_road.pipeline import OUTPUTS as ROAD_OUTPUTS
from flashflood_data.shared.spark.models import PinnedSnapshot

_RUNS = "meta.pipeline_runs"
_REFS = "meta.table_snapshot_ref"
_SUCCESS = ("succeeded", "succeeded_with_warning")
_TYPES = {"timestamptz": "timestamp"}


@dataclass(frozen=True)
class _AuditRun:
    run_id: str
    published_at: datetime
    metrics_json: str | None

    def metrics(self) -> Mapping[str, Any]:
        try:
            value = json.loads(self.metrics_json or "{}")
        except ValueError as error:
            raise ValueError(f"invalid metrics_json for run {self.run_id}") from error
        if not isinstance(value, dict):
            raise TypeError(f"run {self.run_id} metrics_json must be an object")
        return value


def _table(catalog: Catalog, name: str) -> Table:
    try:
        return catalog.load_table(tuple(name.split(".")))
    except NoSuchTableError as error:
        raise ValueError(f"Crossing input or audit table is missing: {name}") from error


def _runs(catalog: Catalog, job: str) -> list[_AuditRun]:
    rows = (
        _table(catalog, _RUNS)
        .scan(
            row_filter=And(
                EqualTo("job_name", job),
                In("status", _SUCCESS),
            ),
            selected_fields=("pipeline_run_id", "published_at", "metrics_json"),
        )
        .to_arrow()
        .to_pylist()
    )
    runs = []
    for row in rows:
        published = row["published_at"]
        run_id = row["pipeline_run_id"]
        if not isinstance(published, datetime) or published.utcoffset() is None:
            raise ValueError(f"run {run_id} requires a timezone-aware publication time")
        runs.append(_AuditRun(run_id, published, row["metrics_json"]))
    return runs


def _latest(candidates: Iterable[_AuditRun], label: str) -> _AuditRun:
    runs = sorted(candidates, key=lambda run: run.published_at, reverse=True)
    if not runs:
        raise ValueError(f"no successful audited {label} run has a selectable version")
    if len(runs) > 1 and runs[0].published_at == runs[1].published_at:
        raise ValueError(f"ambiguous {label} runs with equal publication time")
    return runs[0]


def _metadata(run: _AuditRun, metrics: Mapping[str, Any]) -> Mapping[str, Any]:
    metadata = metrics.get("build_metadata", {})
    if not isinstance(metadata, dict):
        raise TypeError(f"run {run.run_id} build_metadata must be an object")
    return metadata


def _version(run: _AuditRun, metadata: Mapping[str, Any], name: str) -> str:
    value = metadata.get(name)
    if not isinstance(value, str) or not value or value.strip() != value:
        raise ValueError(f"run {run.run_id} lacks a valid {name} in build_metadata")
    return value


def _refs(
    catalog: Catalog,
    run: _AuditRun,
    metrics: Mapping[str, Any],
    outputs: tuple[str, ...],
    inputs: tuple[str, ...] = (),
) -> dict[str, tuple[PinnedSnapshot, Table]]:
    rows = (
        _table(catalog, _REFS)
        .scan(
            row_filter=And(
                EqualTo("pipeline_run_id", run.run_id),
                In("quality_status", ("passed", "warning")),
            ),
            selected_fields=("table_name", "iceberg_snapshot_id", "role", "created_at"),
        )
        .to_arrow()
        .to_pylist()
    )
    declared_outputs = metrics.get("output_snapshots", {})
    if not isinstance(declared_outputs, dict):
        raise TypeError(f"run {run.run_id} output_snapshots must be an object")
    pins = {}
    for role, names in (("output", outputs), ("input", inputs)):
        for name in names:
            matching = [row for row in rows if row["table_name"] == name and row["role"] == role]
            # A repair retains older refs and declares the outputs it touched.
            if role == "output" and name in declared_outputs:
                expected = declared_outputs[name]
                matching = [row for row in matching if row["iceberg_snapshot_id"] == expected]
                if not matching:
                    raise ValueError(f"run {run.run_id} output snapshot mismatch for {name}")
            elif role == "output" and matching:
                latest = max(row["created_at"] for row in matching)
                matching = [row for row in matching if row["created_at"] == latest]
            snapshots = {row["iceberg_snapshot_id"] for row in matching}
            if len(snapshots) != 1:
                raise ValueError(
                    f"run {run.run_id} requires one audited {role} snapshot for {name}"
                )
            (snapshot_id,) = snapshots
            pin = PinnedSnapshot(name, snapshot_id)
            table = _table(catalog, name)
            if table.snapshot_by_id(pin.snapshot_id) is None:
                raise ValueError(
                    f"run {run.run_id} audited {name} snapshot {pin.snapshot_id} is missing or expired"
                )
            pins[name] = pin, table
    return pins


def _live_snapshot(table: Table, name: str) -> int:
    current = table.current_snapshot()
    if current is None:
        raise ValueError(f"{name} has no live snapshot")
    return current.snapshot_id


def _has_rows(
    table: Table,
    snapshot_id: int,
    field: str,
    row_filter: BooleanExpression,
) -> bool:
    return (
        table.scan(
            snapshot_id=snapshot_id, selected_fields=(field,), row_filter=row_filter, limit=1
        )
        .to_arrow()
        .num_rows
        > 0
    )


def _validate_pin_schema(table: Table, pin: PinnedSnapshot) -> None:
    fields = table.scan(snapshot_id=pin.snapshot_id).projection().fields
    actual = {
        field.name: _TYPES.get(str(field.field_type), str(field.field_type)) for field in fields
    }
    validate_input_schema(pin.table, actual)


def _validate_pin(table: Table, pin: PinnedSnapshot, version: str, crs: str) -> None:
    _validate_pin_schema(table, pin)
    field = VERSION_FIELDS[pin.table]
    rows = EqualTo(field, version)
    if pin.table == BASIN_INPUT:
        rows = And(rows, IsNull("valid_to"))
    if not _has_rows(table, pin.snapshot_id, field, rows):
        raise ValueError(
            f"{pin.table} version {version} has no rows in pinned snapshot {pin.snapshot_id}"
        )
    invalid_crs = And(rows, Or(IsNull("crs"), NotEqualTo("crs", crs)))
    if _has_rows(table, pin.snapshot_id, field, invalid_crs):
        raise ValueError(
            f"{pin.table} version {version} in snapshot {pin.snapshot_id} requires {crs}"
        )


def _select_river(catalog: Catalog, config: CrossingsConfig) -> tuple[_AuditRun, str]:
    river = _table(catalog, RIVER_INPUT)
    current = _live_snapshot(river, RIVER_INPUT)
    approvals = {
        entry.pipeline_run_id: entry.river_version for entry in config.legacy_river_versions
    }
    candidates = []
    versions = {}
    for run in _runs(catalog, RIVER_JOB):
        metrics = run.metrics()
        metadata = _metadata(run, metrics)
        version = (
            _version(run, metadata, "river_version")
            if "river_version" in metadata
            else approvals.get(run.run_id)
        )
        if version is not None and _has_rows(
            river, current, "river_version", EqualTo("river_version", version)
        ):
            versions[run.run_id] = version
            candidates.append(run)
    if not candidates:
        raise ValueError(
            "no audited River core run has a live version declared or approved in config"
        )
    run = _latest(candidates, "River core")
    return run, versions[run.run_id]


def discover_crossing_inputs(catalog: Catalog, config: CrossingsConfig) -> CrossingInputBundle:
    """Read production audit and snapshot metadata without changing the catalog."""
    road_run = _latest(_runs(catalog, ROAD_JOB), "Road")
    road_metrics = road_run.metrics()
    road_metadata = _metadata(road_run, road_metrics)
    road_version = _version(road_run, road_metadata, "road_version")
    basin_version = _version(road_run, road_metadata, "basin_version")
    routing_aoi_version = road_metadata.get("routing_aoi_version")
    if config.network_scope == "routing" and routing_aoi_version is None:
        raise ValueError("Latest published Road run has no pinned routing AOI")
    road_inputs = (BASIN_INPUT, OSM_INPUT) if config.include_osm_waterways else (BASIN_INPUT,)
    road_refs = _refs(catalog, road_run, road_metrics, ROAD_OUTPUTS, road_inputs)
    road_pin, road = road_refs[ROAD_INPUT]
    basin_pin, basin = road_refs[BASIN_INPUT]
    _validate_pin(road, road_pin, road_version, config.target_crs)
    _validate_pin(basin, basin_pin, basin_version, config.target_crs)
    if not _has_rows(
        road,
        _live_snapshot(road, ROAD_INPUT),
        "road_version",
        EqualTo("road_version", road_version),
    ):
        raise ValueError(f"{ROAD_INPUT} version {road_version} is absent from the live table")

    river_run, river_version = _select_river(catalog, config)
    river_refs = _refs(catalog, river_run, river_run.metrics(), RIVER_OUTPUTS)
    river_pin, river = river_refs[RIVER_INPUT]
    _validate_pin(river, river_pin, river_version, config.target_crs)
    snapshots = (road_pin, river_pin, basin_pin)
    if config.include_osm_waterways:
        osm_pin, osm = road_refs[OSM_INPUT]
        _validate_pin_schema(osm, osm_pin)
        snapshots = (*snapshots, osm_pin)
    return CrossingInputBundle(
        snapshots,
        road_version,
        river_version,
        basin_version,
        road_run.run_id,
        river_run.run_id,
        routing_aoi_version,
    )
