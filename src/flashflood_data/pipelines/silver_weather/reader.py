"""Read version-pinned Bronze weather and Silver spatial inputs for one build."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from flashflood_data.pipelines.silver_weather.config import WeatherAggregationConfig
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager


@dataclass(frozen=True)
class WeatherSilverInputs:
    """Lazy frames backed by the exact Iceberg snapshots in ``snapshots``."""

    weather: Any
    grid: Any
    basins: Any
    existing_weights: Any | None
    snapshots: tuple[PinnedSnapshot, ...]
    source_objects: Any = None


def read_weather_silver_inputs(
    spark: Any,
    snapshot_manager: SparkSnapshotManager,
    config: WeatherAggregationConfig,
) -> WeatherSilverInputs:
    """Pin all available inputs once, then read only those immutable versions.

    The weight table is optional on the first build. Its absence means every
    grid/basin/version combination must be computed by the later pipeline step.
    """
    mandatory = (
        config.weather_table,
        config.grid_table,
        config.basin_table,
        config.source_object_table,
    )
    has_weights = spark.catalog.tableExists(snapshot_manager.qualify(config.weight_table))
    tables = (*mandatory, config.weight_table) if has_weights else mandatory
    try:
        snapshots = snapshot_manager.pin(spark, tables)
    except ValueError as error:
        # An Iceberg table may have been created before its first commit. It
        # exists in the catalog but has no readable snapshot yet.
        if not has_weights or str(error) != (
            f"Iceberg input table has no snapshot: {config.weight_table}"
        ):
            raise
        has_weights = False
        tables = mandatory
        snapshots = snapshot_manager.pin(spark, tables)
    by_table = {snapshot.table: snapshot for snapshot in snapshots}
    if set(by_table) != set(tables):
        raise ValueError("pinned weather inputs do not match the requested tables")

    def read(table: str) -> Any:
        return snapshot_manager.read(spark, by_table[table])

    return WeatherSilverInputs(
        weather=read(config.weather_table),
        grid=read(config.grid_table),
        basins=read(config.basin_table),
        source_objects=read(config.source_object_table),
        existing_weights=read(config.weight_table) if has_weights else None,
        snapshots=snapshots,
    )


def read_active_weather_observations(spark, snapshot_manager, output_snapshot,
                                     result_manifest, config):
    """Read active observations from a successful monthly manifest and pinned output.

    Superseded historical rows remain in Iceberg; this consumer applies the
    durable selected slice set and current GSMaP policy before returning values.
    Evidence downloads execute in bounded parts on Spark workers, with checksum
    verification and no S3A/PyArrow dependency in the thin Spark image.
    """
    from flashflood_data.pipelines.silver_weather.evidence import (
        evidence_connection,
        fetch_evidence_part,
    )
    from flashflood_data.pipelines.silver_weather.pipeline import ALGORITHM_VERSION
    from flashflood_data.pipelines.silver_weather.preference import prefer_gsmap
    from flashflood_data.pipelines.silver_weather.revisions import active_weather_observations

    evidence = result_manifest.get("selection_evidence") or {}
    algorithm_version = result_manifest.get("algorithm_version")
    if (algorithm_version not in (ALGORITHM_VERSION, "weather-normalize-aggregate-v4-coverage") or
            evidence.get("algorithm_version") != algorithm_version):
        raise ValueError("weather selection evidence algorithm mismatch")
    if evidence.get("build_signature") != result_manifest.get("build_signature"):
        raise ValueError("weather selection evidence signature mismatch")
    if not any(row.get("table") == output_snapshot.table and
               row.get("snapshot_id") == output_snapshot.snapshot_id
               for row in result_manifest.get("outputs", ())):
        raise ValueError("weather output snapshot differs from selection manifest")
    parts = evidence.get("selected_slices_parts")
    if not isinstance(parts, list) or not evidence.get("build_signature"):
        raise ValueError("weather selection evidence is incomplete")
    if not parts:
        count = evidence.get("coverage_gap_count", 0)
        if type(count) is not int or count <= 0 or not any(
            row.get("table") == "quarantine.rejected_rows"
            for row in result_manifest.get("outputs", ())
        ):
            raise ValueError("weather selection evidence is incomplete")
        return snapshot_manager.read(spark, output_snapshot).limit(0)
    connection = evidence_connection()
    lines = spark.sparkContext.parallelize(parts, len(parts)).flatMap(
        lambda part: fetch_evidence_part(part, connection)
    )
    selected = spark.read.json(lines).filter("NOT is_dependency")
    observations = snapshot_manager.read(spark, output_snapshot)
    active = active_weather_observations(observations, selected)
    return prefer_gsmap(spark, active, active.limit(0), config)
