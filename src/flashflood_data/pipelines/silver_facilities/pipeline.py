"""Revision selection and deterministic build planning for Silver facilities."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Literal

from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord, plan_incremental_build

PIPELINE_ID = "silver_facilities"
INPUT_TABLES = (
    "bronze.osm_feature_raw",
    "meta.source_objects",
    "silver.dim_basin",
)
OUTPUT_TABLES = ("silver.dim_facility", "silver.facility_basin")


def _timestamp(row: Mapping[str, object], field: str) -> datetime | None:
    value = row.get(field)
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed
        except ValueError:
            return None
    return None


def select_current_osm_object(
    *,
    bronze_object_ids: Sequence[str],
    source_objects: Sequence[Mapping[str, object]],
    source_id: str,
) -> str:
    """Choose one latest available revision; never break equal-authority ties by ID."""
    parsed = set(bronze_object_ids)
    candidates: list[tuple[datetime, str]] = []
    for row in source_objects:
        object_id = row.get("object_id")
        if (
            row.get("source_id") != source_id
            or row.get("status") != "available"
            or not isinstance(object_id, str)
            or object_id not in parsed
        ):
            continue
        issued = _timestamp(row, "provider_issued_at")
        available = _timestamp(row, "available_at")
        retrieved = _timestamp(row, "retrieved_at")
        first_seen = _timestamp(row, "first_seen_at")
        revision_time = issued or available or retrieved or first_seen
        if revision_time is None or revision_time.tzinfo is None:
            raise ValueError("OSM source revision has no timezone-aware authority timestamp")
        candidates.append((revision_time, object_id))
    if not candidates:
        raise ValueError(f"no parsed, available OSM source object for {source_id}")
    newest_time = max(item[0] for item in candidates)
    newest_ids = {object_id for timestamp, object_id in candidates if timestamp == newest_time}
    if len(newest_ids) != 1:
        raise ValueError("multiple OSM objects share the newest revision; authority is ambiguous")
    return next(iter(newest_ids))


@dataclass(frozen=True)
class FacilitiesExecutionPlan:
    action: Literal["build", "repair", "skip"]
    build_signature: str
    pipeline_run_id: str
    snapshots: tuple[PinnedSnapshot, ...]
    osm_object_id: str
    completed_outputs: tuple[str, ...]
    missing_outputs: tuple[str, ...]
    prior_run_id: str | None = None

    def __post_init__(self) -> None:
        if not self.build_signature or not self.pipeline_run_id or not self.osm_object_id:
            raise ValueError("facilities execution plan identity is incomplete")
        if len(self.snapshots) != len(INPUT_TABLES) or {item.table for item in self.snapshots} != set(INPUT_TABLES):
            raise ValueError("facilities plan must pin exactly its required input snapshots")

    def to_document(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_document(cls, document: Mapping[str, object]) -> FacilitiesExecutionPlan:
        raw = dict(document)
        raw["snapshots"] = tuple(PinnedSnapshot(**item) for item in raw.get("snapshots", ()))
        raw["completed_outputs"] = tuple(raw.get("completed_outputs", ()))
        raw["missing_outputs"] = tuple(raw.get("missing_outputs", ()))
        return cls(**raw)  # type: ignore[arg-type]


def build_facilities_execution_plan(
    *,
    snapshots: Sequence[PinnedSnapshot],
    base_config_hash: str,
    policy_id: str,
    algorithm_version: str,
    contract_version: str,
    osm_object_id: str,
    history: Sequence[BuildRecord],
) -> FacilitiesExecutionPlan:
    """Choose build/repair/skip for both facilities tables as one logical bundle."""
    scoped_hash = scoped_facilities_config_hash(base_config_hash, osm_object_id)
    plan = plan_incremental_build(
        snapshots=snapshots,
        config_hash=scoped_hash,
        policy_id=policy_id,
        algorithm_version=algorithm_version,
        contract_version=contract_version,
        required_outputs=OUTPUT_TABLES,
        history=history,
    )
    return FacilitiesExecutionPlan(
        action=plan.action,
        build_signature=plan.build_signature,
        pipeline_run_id=f"silver-facilities-{plan.build_signature[:20]}",
        snapshots=tuple(sorted(snapshots)),
        osm_object_id=osm_object_id,
        completed_outputs=plan.completed_outputs,
        missing_outputs=plan.missing_outputs,
        prior_run_id=plan.prior_run_id,
    )


def scoped_facilities_config_hash(base_config_hash: str, osm_object_id: str) -> str:
    if not base_config_hash or not osm_object_id:
        raise ValueError("facilities config hash requires the config fingerprint and selected source")
    return hashlib.sha256(
        json.dumps(
            {"base_config_hash": base_config_hash, "osm_object_id": osm_object_id},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
