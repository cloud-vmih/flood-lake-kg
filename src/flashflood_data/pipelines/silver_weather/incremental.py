"""Plan exact Bronze revision groups and ERA5 differencing dependencies in UTC."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from hashlib import sha256

from flashflood_data.pipelines.silver_weather.normalize import _ERA5_FLUX
from flashflood_data.pipelines.silver_weather.pipeline import ALGORITHM_VERSION
from flashflood_data.shared.spark.models import BuildSignature, PinnedSnapshot
from flashflood_data.shared.spark.publish import TimestampMergeScope

INCREMENTAL_JOB_NAME = "silver_weather_incremental"
_TEXT = (
    "source_id",
    "source_product",
    "source_grid_version",
    "spatial_scope_id",
    "source_cycle_id",
    "variable",
    "vertical_level",
)
_TIMESTAMPS = ("valid_time", "window_start", "window_end", "model_run_time")
_HOUR = timedelta(hours=1)
_UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10.


def _time(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162 - Spark Python 3.10
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("weather change requires a timezone-aware timestamp")
    return value.astimezone(_UTC)


def _iso(value):
    return _time(value).isoformat().replace("+00:00", "Z")


def _canonical(group):
    row = {}
    for name in _TEXT:
        value = group.get(name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"invalid weather change group field {name}")
        row[name] = value
    if row["source_id"] not in {"gsmap", "era5_land", "ifs_openmeteo", "pdir_now", "gfs_surface"}:
        raise ValueError("unsupported weather change source")
    for name in _TIMESTAMPS:
        value = group.get(name)
        row[name] = None if name == "model_run_time" and value is None else _iso(value)
    if (
        _time(row["window_start"]) > _time(row["window_end"])
        or row["valid_time"] != row["window_end"]
    ):
        raise ValueError("weather change has inconsistent valid_time/window")
    return row


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _targets(group):
    time = _time(group["valid_time"])
    yield time
    if group["source_id"] == "era5_land" and group["variable"] in _ERA5_FLUX:
        successor = time + _HOUR
        if successor.hour != 1:
            yield successor


def plan_delta_scopes(groups: Iterable[Mapping]) -> dict[str, dict]:
    """Split changed anchors by target month, including the cross-month ERA5 successor."""
    months = defaultdict(dict)
    for raw in groups:
        group = _canonical(raw)
        for target in _targets(group):
            months[target.strftime("%Y-%m")][_json(group)] = group
    return {
        month: {"batch_month": month, "groups": [rows[key] for key in sorted(rows)]}
        for month, rows in sorted(months.items())
    }


def encode_delta_scope(scope: Mapping) -> str:
    month = scope["batch_month"]
    canonical = plan_delta_scopes(scope["groups"]).get(month)
    if canonical is None or len(canonical["groups"]) != len(scope["groups"]):
        raise ValueError("invalid delta scope group membership for batch_month")
    return _json(canonical)


def decode_delta_scope(payload: str) -> dict:
    scope = json.loads(payload)
    return json.loads(encode_delta_scope(scope))


def build_delta_signature(snapshots: Sequence[PinnedSnapshot], config_hash: str, scope) -> str:
    return BuildSignature.create(
        snapshots=snapshots,
        config_hash=config_hash,
        policy_id=sha256(encode_delta_scope(scope).encode()).hexdigest(),
        algorithm_version=f"{ALGORITHM_VERSION}-incremental-v1",
        contract_version="1",
    ).value


def delta_selectors(scope) -> list[dict]:
    """An omitted field matches all revisions of that dimension for a dependency.

    Each anchor is exact. For cumulative ERA5, look up its neighbor without
    fixing the monthly cycle (the normalizer still validates compatibility).
    Rain preference compares only the exact hourly window and scope, across
    products/grids. A read-only predecessor never becomes an output by itself.
    """
    selectors = {}
    month = scope["batch_month"]

    def add(fields, output):
        key = _json(fields)
        selectors[key] = {
            **fields,
            "is_output": output or (key in selectors and selectors[key]["is_output"]),
        }

    def era_at(fields, time, output):
        add({**fields, "valid_time": _iso(time)}, output)
        if output and time.hour != 1:
            add({**fields, "valid_time": _iso(time - _HOUR)}, False)

    def rain_at(group, time):
        window = {
            "spatial_scope_id": group["spatial_scope_id"],
            "vertical_level": group["vertical_level"],
        }
        add(
            {
                **window,
                "source_id": "gsmap",
                "variable": "precipitation",
                "valid_time": _iso(time),
                "window_start": _iso(time - _HOUR),
                "window_end": _iso(time),
            },
            True,
        )
        era_at({**window, "source_id": "era5_land", "variable": "total_precipitation"}, time, True)

    for group in scope["groups"]:
        # Retain the exact anchor as evidence even for a successor in the next month.
        add(group, group["valid_time"][:7] == month)
        for time in _targets(group):
            if time.strftime("%Y-%m") != month:
                continue
            anchor = time == _time(group["valid_time"])
            if group["source_id"] == "gfs_surface" and time - _time(group["window_start"]) > _HOUR:
                predecessor = _iso(time - _HOUR)
                add({**group, "valid_time": predecessor, "window_end": predecessor}, False)
            if group["source_id"] == "era5_land" and group["variable"] in _ERA5_FLUX:
                fields = {
                    key: group[key]
                    for key in (
                        "source_id",
                        "source_product",
                        "source_grid_version",
                        "spatial_scope_id",
                        "variable",
                        "vertical_level",
                    )
                }
                if anchor:
                    if time.hour != 1:
                        add({**fields, "valid_time": _iso(time - _HOUR)}, False)
                else:
                    era_at(fields, time, True)
                if group["variable"] == "total_precipitation":
                    rain_at(group, time)
            if (
                group["source_id"] == "gsmap"
                and group["variable"] == "precipitation"
                and time == time.replace(minute=0, second=0, microsecond=0)
                and _time(group["window_start"]) == time - _HOUR
            ):
                rain_at(group, time)
    return [selectors[key] for key in sorted(selectors)]


def delta_merge_scope(scope) -> TimestampMergeScope:
    times = [_time(s["valid_time"]) for s in delta_selectors(scope) if s["is_output"]]
    return TimestampMergeScope("valid_time", min(times), max(times) + timedelta(microseconds=1))


def filter_delta_slices(spark, weather, scope):
    """Push literal filters into Iceberg, then match exact keys with a bounded broadcast join."""
    from pyspark.sql import Window
    from pyspark.sql import functions as f

    selectors = delta_selectors(scope)
    by_source = defaultdict(list)
    for row in selectors:
        by_source[row["source_id"]].append(row)
    pushdown = f.lit(False)
    for source, rows in by_source.items():
        times = {_time(r["valid_time"]) for r in rows}
        predicate = (
            (f.col("source_id") == source)
            & f.col("valid_time").isin(sorted(times))
            & f.col("variable").isin(sorted({r["variable"] for r in rows}))
        )
        for field in (
            "source_product",
            "source_cycle_id",
            "source_grid_version",
            "spatial_scope_id",
        ):
            if all(field in r for r in rows):
                predicate &= f.col(field).isin(sorted({r[field] for r in rows}))
        pushdown |= predicate
    keys = (*_TEXT, *_TIMESTAMPS)
    # A GFS predecessor has an exact cycle for differencing, but may be
    # outside this month's set of changed anchors.
    anchors = [_json(_canonical(group)) for group in scope["groups"]]
    anchor_keys = {payload: sha256(payload.encode()).hexdigest() for payload in anchors}
    schema = ", ".join(f"{k} {'timestamp' if k in _TIMESTAMPS else 'string'}" for k in keys)
    schema += ", exact_model_run boolean, is_output boolean, anchor_key string"
    records = []
    for row in selectors:
        values = tuple(
            _time(row[k]) if k in _TIMESTAMPS and row.get(k) is not None else row.get(k)
            for k in keys
        )
        exact = "model_run_time" in row
        anchor_key = (
            anchor_keys.get(_json({key: row[key] for key in keys})) if exact else None
        )
        records.append((*values, exact, row["is_output"], anchor_key))
    patterns = f.broadcast(spark.createDataFrame(records, schema)).alias("s")
    bronze = weather.filter(pushdown).alias("b")
    joined = f.lit(True)
    for key in keys:
        left, right = f.col(f"b.{key}"), f.col(f"s.{key}")
        if key in ("source_id", "valid_time", "variable"):
            joined &= left == right
        elif key == "model_run_time":
            joined &= ~f.col("s.exact_model_run") | left.eqNullSafe(right)
        else:
            joined &= right.isNull() | (left == right)
    matched = bronze.join(patterns, joined).select("b.*", "s.is_output", "s.anchor_key")
    # An anchor can also be a neighbor or precipitation preference candidate.
    order = Window.partitionBy("slice_id").orderBy(
        f.col("is_output").desc(), f.col("anchor_key").desc()
    )
    return matched.withColumn("_rank", f.row_number().over(order)).filter("_rank = 1").drop("_rank")
