"""Pinned Bronze/Meta reads and lazy document preparation; no driver row collect."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_INPUTS = {"bronze.news_article_raw", "bronze.historical_event_raw"}


def read_document_inputs(
    spark: Any, snapshots: Sequence[PinnedSnapshot], *, catalog_name: str
) -> dict[str, Any]:
    tables = [item.table for item in snapshots]
    if (
        len(set(tables)) != len(tables)
        or "meta.source_objects" not in tables
        or not set(tables) & _INPUTS
        or set(tables) - _INPUTS - {"meta.source_objects"}
    ):
        raise ValueError(
            "document inputs require unique Bronze and pinned meta.source_objects snapshots"
        )
    manager = SparkSnapshotManager(catalog_name)
    return {item.table: manager.read(spark, item) for item in snapshots}


def attach_source_provenance(
    bronze: Mapping[str, object], source_object: Mapping[str, object] | None
) -> dict[str, object]:
    if not source_object or source_object.get("object_id") != bronze.get("object_id"):
        raise ValueError("Bronze object is missing pinned inventory provenance")
    if source_object.get("_object_count", 1) != 1:
        raise ValueError("duplicate source object inventory identity")
    if source_object.get("status") != "available":
        raise ValueError("source object is not available")
    source_id = source_object.get("source_id")
    if not isinstance(source_id, str) or not source_id.strip():
        raise ValueError("inventory source_id is required")
    if bronze.get("source_id") is not None and bronze["source_id"] != source_id:
        raise ValueError("Bronze source_id conflicts with pinned inventory")
    return {
        **bronze,
        "source_id": source_id,
        "retrieved_at": bronze.get("retrieved_at") or source_object.get("retrieved_at"),
        "provider_issued_at": bronze.get("provider_issued_at")
        or source_object.get("provider_issued_at"),
    }


def join_source_provenance(bronze: Any, inventory: Any):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    fields = ("object_id", "source_id", "status", "retrieved_at", "provider_issued_at")
    meta = (
        inventory.select(*fields)
        .withColumn("_object_count", F.count("*").over(Window.partitionBy("object_id")))
        .alias("meta")
    )
    raw = bronze.alias("bronze")
    return raw.join(meta, F.col("bronze.object_id") == F.col("meta.object_id"), "left").select(
        F.struct(*[F.col("bronze." + name).alias(name) for name in bronze.columns]).alias(
            "_bronze"
        ),
        F.struct(*[F.col("meta." + name).alias(name) for name in (*fields, "_object_count")]).alias(
            "_source_object"
        ),
    )


def build_source_document_frame(
    spark: Any, snapshots: Sequence[PinnedSnapshot], *, catalog_name: str, policy=None
):
    """Return current candidates; preserving/demoting persisted revisions belongs to publisher."""
    from flashflood_data.pipelines.flood_events.document_revision import (
        select_current_document_frame,
    )
    from flashflood_data.pipelines.flood_events.normalize import normalize_document_frame

    inputs = read_document_inputs(spark, snapshots, catalog_name=catalog_name)
    inventory = inputs["meta.source_objects"]
    candidates = None
    for table, kind in (
        ("bronze.news_article_raw", "news"),
        ("bronze.historical_event_raw", "historical"),
    ):
        if table in inputs:
            frame = normalize_document_frame(
                join_source_provenance(inputs[table], inventory), document_type=kind
            )
            candidates = frame if candidates is None else candidates.unionByName(frame)
    current = select_current_document_frame(candidates, policy)
    return current.drop("_provider_issued_at", "_published_at", "_retrieved_at", "_triage_status")
