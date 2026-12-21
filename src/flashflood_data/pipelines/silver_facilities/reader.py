"""Read the exact Iceberg snapshots and authoritative OSM revision for facilities."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from flashflood_data.pipelines.silver_facilities.config import FacilitiesConfig
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_REQUIRED_SNAPSHOTS = {
    "bronze.osm_feature_raw",
    "meta.source_objects",
    "silver.dim_basin",
}


@dataclass(frozen=True)
class FacilityInputs:
    """Bounded input frames selected from the snapshots pinned by the caller."""

    osm: Any
    basins: Any
    snapshots: tuple[PinnedSnapshot, ...]
    source_object_ids: tuple[str, ...]


def _snapshot_map(request: SparkApplicationRequest) -> dict[str, PinnedSnapshot]:
    snapshots = {item.table: item for item in request.snapshots}
    if len(snapshots) != len(request.snapshots) or set(snapshots) != _REQUIRED_SNAPSHOTS:
        raise ValueError("facilities request must pin OSM, source_objects, and basin snapshots exactly")
    return snapshots


def _authoritative_objects(
    source_objects: Any,
    source_id: str,
    bronze_object_ids: tuple[str, ...] | None = None,
) -> tuple[str, ...]:
    """Return the newest available source object, rejecting ambiguous top revisions.

    Provider publication time is preferred; acquisition availability and then
    retrieval time provide deterministic fallbacks. Object IDs/checksums are never
    used to break a revision tie.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    candidates = source_objects.where(
        (F.col("source_id") == source_id) & (F.col("status") == "available")
    )
    if bronze_object_ids is not None:
        if not bronze_object_ids:
            raise ValueError("pinned OSM Bronze snapshot contains no source objects")
        candidates = candidates.where(F.col("object_id").isin(*bronze_object_ids))
    candidates = (
        candidates
        .withColumn(
            "_revision_time",
            F.coalesce(
                F.try_to_timestamp("provider_issued_at"),
                F.try_to_timestamp("available_at"),
                F.col("retrieved_at"),
                F.col("first_seen_at"),
            ),
        )
    )
    if candidates.where(F.col("_revision_time").isNull()).limit(1).count():
        raise ValueError("OSM source revision has no usable publication or ingest time")
    window = Window.orderBy(F.col("_revision_time").desc())
    ranked = candidates.withColumn("_revision_rank", F.dense_rank().over(window))
    newest = ranked.where(F.col("_revision_rank") == 1).select("object_id").distinct()
    object_ids = tuple(sorted(str(row["object_id"]) for row in newest.collect()))
    if not object_ids:
        raise ValueError(f"no available source object for configured OSM source {source_id}")
    if len(object_ids) != 1:
        raise ValueError("multiple OSM objects share the newest revision; authority is ambiguous")
    return object_ids


def read_facility_inputs(
    spark: Any,
    request: SparkApplicationRequest,
    config: FacilitiesConfig,
    *,
    catalog_name: str,
) -> FacilityInputs:
    """Read Bronze OSM and Silver basin at exactly the snapshots in the request."""
    from pyspark.sql import functions as F

    pinned = _snapshot_map(request)
    manager = SparkSnapshotManager(catalog_name)
    osm_table = manager.read(spark, pinned["bronze.osm_feature_raw"])
    source_table = manager.read(spark, pinned["meta.source_objects"])
    basin_table = manager.read(spark, pinned["silver.dim_basin"])

    bronze_object_ids = tuple(
        str(row["object_id"])
        for row in osm_table.select("object_id").distinct().collect()
        if row["object_id"] is not None
    )
    object_ids = _authoritative_objects(
        source_table,
        config.osm_source_id,
        bronze_object_ids=bronze_object_ids,
    )
    selected_sources = (
        source_table.where(
            (F.col("source_id") == config.osm_source_id)
            & F.col("object_id").isin(*object_ids)
            & (F.col("status") == "available")
        )
        .select(
            F.col("object_id").alias("source_object_id"),
            F.col("retrieved_at").alias("source_retrieved_at"),
        )
    )
    selected_osm = (
        osm_table.join(
            selected_sources,
            osm_table.object_id == selected_sources.source_object_id,
            "inner",
        )
        .drop("source_object_id")
    )
    return FacilityInputs(
        osm=selected_osm,
        basins=basin_table,
        snapshots=tuple(sorted(pinned.values())),
        source_object_ids=object_ids,
    )
