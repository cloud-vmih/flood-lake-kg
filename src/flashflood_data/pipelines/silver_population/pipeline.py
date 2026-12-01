"""Deterministic build planning and WorldPop revision selection."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Literal

from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord, plan_incremental_build

PIPELINE_ID = "silver_population"
INPUT_TABLES = ("bronze.raster_coverage", "meta.source_objects", "silver.dim_basin")
OUTPUT_TABLES = (
    "silver.source_grid", "silver.population_grid",
    "silver.population_by_admin", "silver.population_by_basin",
)


def _time(value: object) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    else:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed


def select_population_object(*, coverage_object_ids: Sequence[str],
                             source_objects: Sequence[Mapping[str, object]],
                             source_id: str) -> str:
    available = set(coverage_object_ids)
    revisions = []
    for row in source_objects:
        oid = row.get("object_id")
        if row.get("source_id") != source_id or row.get("status") != "available" or oid not in available:
            continue
        authority = (_time(row.get("provider_issued_at")) or _time(row.get("available_at"))
                     or _time(row.get("retrieved_at")) or _time(row.get("first_seen_at")))
        if authority is None:
            raise ValueError("WorldPop source revision has no usable authority timestamp")
        revisions.append((authority, str(oid)))
    if not revisions:
        raise ValueError(f"no available raster coverage for WorldPop source {source_id}")
    latest = max(item[0] for item in revisions)
    selected = {oid for stamp, oid in revisions if stamp == latest}
    if len(selected) != 1:
        raise ValueError("WorldPop revision authority is ambiguous")
    return next(iter(selected))


@dataclass(frozen=True)
class PopulationExecutionPlan:
    action: Literal["build", "repair", "skip"]
    build_signature: str
    pipeline_run_id: str
    snapshots: tuple[PinnedSnapshot, ...]
    object_id: str
    completed_outputs: tuple[str, ...]
    missing_outputs: tuple[str, ...]
    prior_run_id: str | None = None

    def to_document(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_document(cls, item: Mapping[str, object]) -> PopulationExecutionPlan:
        raw = dict(item)
        raw["snapshots"] = tuple(PinnedSnapshot(**row) for row in raw.get("snapshots", ()))
        raw["completed_outputs"] = tuple(raw.get("completed_outputs", ()))
        raw["missing_outputs"] = tuple(raw.get("missing_outputs", ()))
        return cls(**raw)  # type: ignore[arg-type]


def build_population_execution_plan(*, snapshots: Sequence[PinnedSnapshot],
                                    config_hash: str, policy_id: str,
                                    algorithm_version: str, contract_version: str,
                                    object_id: str,
                                    history: Sequence[BuildRecord]) -> PopulationExecutionPlan:
    scoped_hash = hashlib.sha256(json.dumps(
        {"config_hash": config_hash, "object_id": object_id}, sort_keys=True,
        separators=(",", ":")).encode()).hexdigest()
    plan = plan_incremental_build(snapshots=snapshots, config_hash=scoped_hash,
        policy_id=policy_id, algorithm_version=algorithm_version,
        contract_version=contract_version, required_outputs=OUTPUT_TABLES, history=history)
    return PopulationExecutionPlan(
        action=plan.action, build_signature=plan.build_signature,
        pipeline_run_id=f"silver-population-{plan.build_signature[:20]}",
        snapshots=tuple(sorted(snapshots)), object_id=object_id,
        completed_outputs=plan.completed_outputs, missing_outputs=plan.missing_outputs,
        prior_run_id=plan.prior_run_id)
