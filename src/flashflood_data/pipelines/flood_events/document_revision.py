"""Versioned revision policy; production ranking uses lazy Spark windows.

The iterable selector is a small-fixture oracle, never the production Bronze reader.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

_UTC = timezone.utc  # noqa: UP017 - Spark image currently uses Python 3.10


@dataclass(frozen=True)
class DocumentRevisionPolicy:
    version: str = "v1"
    time_fields: tuple[str, ...] = ("provider_issued_at", "published_at", "retrieved_at")

    def __post_init__(self):
        allowed = {"provider_issued_at", "published_at", "retrieved_at"}
        if (
            not self.version.strip()
            or not self.time_fields
            or len(set(self.time_fields)) != len(self.time_fields)
            or not set(self.time_fields) <= allowed
        ):
            raise ValueError("revision policy needs a version and unique supported time fields")


def utc_timestamp(value: object, *, required: bool = False) -> datetime | None:
    if value is None:
        if required:
            raise ValueError("retrieved_at is required")
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162 - Python 3.10 Spark image
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("document timestamps must have a timezone")
    return value.astimezone(_UTC)


def identity_text(row: Mapping[str, object], field: str) -> str:
    value = row.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"document {field} is required")
    return value.strip()


def revision_group(row: Mapping[str, object]) -> tuple[str, str, str]:
    kind = identity_text(row, "document_type")
    if kind not in {"news", "historical"}:
        raise ValueError("unsupported document_type")
    identity = "article_key" if kind == "news" else "source_record_id"
    return kind, identity_text(row, "source_id"), identity_text(row, identity)


def eligible(row: Mapping[str, object]) -> bool:
    return row.get("quality_status") in {"passed", "warning"} and (
        row.get("document_type") != "news" or row.get("triage_status") != "reject"
    )


def revision_rank(row: Mapping[str, object], policy: DocumentRevisionPolicy) -> tuple:
    times = [utc_timestamp(row.get(field)) for field in policy.time_fields]
    utc_timestamp(row.get("retrieved_at"), required=True)
    minimum = datetime.min.replace(tzinfo=_UTC)
    return (
        *((value is not None, value or minimum) for value in times),
        identity_text(row, "object_id"),
    )


def select_current_document_revisions(
    news_rows: Iterable[Mapping[str, object]],
    historical_rows: Iterable[Mapping[str, object]],
    policy: DocumentRevisionPolicy | None = None,
) -> list[dict[str, object]]:
    policy = policy or DocumentRevisionPolicy()
    groups: dict[tuple, dict[str, object]] = {}
    seen: dict[tuple, str] = {}
    for kind, rows in (("news", news_rows), ("historical", historical_rows)):
        for raw in rows:
            row = {**raw, "document_type": kind}
            if not eligible(row):
                continue
            key = revision_group(row)
            rank = revision_rank(row, policy)
            payload = json.dumps(
                {k: v for k, v in row.items() if k != "ingest_run_id"},
                sort_keys=True,
                default=str,
                ensure_ascii=False,
            )
            if (*key, rank) in seen and seen[(*key, rank)] != payload:
                raise ValueError("conflicting rows for the same document revision rank")
            seen[(*key, rank)] = payload
            if key not in groups or rank > revision_rank(groups[key], policy):
                groups[key] = row
    return [groups[key] for key in sorted(groups)]


def select_current_document_frame(frame: Any, policy: DocumentRevisionPolicy | None = None):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    policy = policy or DocumentRevisionPolicy()
    selected = frame.filter(F.col("quality_status").isin("passed", "warning")).filter(
        (F.col("document_type") != "news")
        | (F.coalesce(F.col("_triage_status"), F.lit("keep")) != "reject")
    )
    time_columns = ["_" + name for name in policy.time_fields]
    selected = selected.withColumn("_candidate_hash", F.sha2(F.to_json(F.struct("*")), 256))
    window = Window.partitionBy("document_id").orderBy(
        *[F.col(name).desc_nulls_last() for name in time_columns],
        F.col("object_id").desc(),
        F.col("_candidate_hash").desc(),
    )
    conflicts = Window.partitionBy("document_id", *time_columns, "object_id")
    selected = selected.withColumn("_min_version", F.min("document_version").over(conflicts))
    selected = selected.withColumn("_max_version", F.max("document_version").over(conflicts))
    selected = selected.withColumn(
        "document_version",
        F.when(F.col("_min_version") == F.col("_max_version"), F.col("document_version")).otherwise(
            F.raise_error("conflicting document revision payloads")
        ),
    )
    return (
        selected.withColumn("_revision_rank", F.row_number().over(window))
        .filter(F.col("_revision_rank") == 1)
        .drop("_revision_rank", "_min_version", "_max_version", "_candidate_hash")
    )
