"""Pure revision selection and deterministic planning for the River network."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Literal

from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord, plan_incremental_build

JOB_NAME = "silver_river_network"
RIVER_INPUTS = (
    "bronze.river_reach_raw",
    "silver.dim_basin",
    "meta.source_objects",
    "bronze.raster_coverage",
)
OSM_INPUT = "bronze.osm_feature_raw"
CORE_INPUTS = RIVER_INPUTS[:-1]
RIVER_OUTPUTS = ("silver.dim_river_reach", "silver.river_reach_edge", "silver.river_basin")
STAGE_OUTPUTS = {
    "full": RIVER_OUTPUTS,
    "core": RIVER_OUTPUTS,
    "osm": RIVER_OUTPUTS[:1],
    "hydraulics": RIVER_OUTPUTS[1:2],
}
STAGE_INPUTS = {
    "core": set(CORE_INPUTS),
    "osm": {OSM_INPUT, "meta.source_objects", "silver.dim_river_reach"},
    "hydraulics": {
        "bronze.raster_coverage",
        "meta.source_objects",
        "silver.dim_river_reach",
        "silver.river_reach_edge",
    },
}


def valid_river_inputs(snapshots: Sequence[PinnedSnapshot], stage: str = "full") -> bool:
    names = {snapshot.table for snapshot in snapshots}
    if len(names) != len(snapshots):
        return False
    if stage == "full":
        return names in (set(RIVER_INPUTS), {*RIVER_INPUTS, OSM_INPUT})
    return names == STAGE_INPUTS.get(stage)


SUCCESS = frozenset({"succeeded", "succeeded_with_warning"})


def river_stage_job_name(stage: str) -> str:
    return JOB_NAME if stage in {"full", "core"} else f"{JOB_NAME}_{stage}"


def river_data_version(
    source_object_id: str, config: Any, *, basin_version: str | None = None
) -> str:
    """Identify the normalized network and its scope independently of DEM and OSM."""
    identity = {
        "source_object_id": source_object_id,
        "source_id": config.source_id,
        "transform_version": config.transform_version,
        "target_crs": config.target_crs,
        "measurement_crs": config.measurement_crs,
        "field_map": config.field_map,
    }
    if basin_version is not None:
        identity["scope"] = {"mode": "basin_positive_overlap", "basin_version": basin_version}
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    return "river-" + hashlib.sha256(encoded).hexdigest()[:16]


def select_current_source_object(
    parsed_object_ids: Iterable[str],
    source_objects: Sequence[Mapping[str, object]],
    source_id: str,
    *,
    optional: bool = False,
) -> str | None:
    """Choose the newest available Raw revision already present in pinned Bronze."""
    parsed = set(parsed_object_ids)
    candidates: list[tuple[datetime, datetime, str]] = []
    for row in source_objects:
        if (
            row.get("source_id") != source_id
            or row.get("status") != "available"
            or row.get("object_id") not in parsed
        ):
            continue
        retrieved = row.get("retrieved_at")
        if not isinstance(retrieved, datetime) or retrieved.tzinfo is None:
            raise ValueError("source retrieved_at must be timezone-aware")
        # Re-subsetting a retained provider file preserves retrieved_at. Its
        # immutable first publication timestamp orders AOI repairs of that file.
        first_seen = row.get("first_seen_at", retrieved)
        if not isinstance(first_seen, datetime) or first_seen.tzinfo is None:
            raise ValueError("source first_seen_at must be timezone-aware")
        candidates.append((retrieved, first_seen, str(row["object_id"])))
    if not candidates:
        if optional:
            return None
        raise ValueError(f"no available parsed {source_id} source revision")
    newest = max((retrieved, published) for retrieved, published, _ in candidates)
    ids = {oid for retrieved, published, oid in candidates if (retrieved, published) == newest}
    if len(ids) != 1:
        raise ValueError(f"ambiguous {source_id} revisions with equal retrieval/publication times")
    return ids.pop()


def select_current_basin_version(
    versions: Iterable[str],
    runs: Sequence[Mapping[str, Any]],
    snapshot_refs: Sequence[Mapping[str, Any]],
) -> str:
    """Use successful basin builds, never sort a version hash as a chronology."""
    present = set(versions)
    proven = {
        row["pipeline_run_id"]
        for row in snapshot_refs
        if row.get("table_name") == "silver.dim_basin" and row.get("role") == "output"
    }
    candidates: list[tuple[datetime, str]] = []
    for run in runs:
        if run.get("status") not in SUCCESS or run.get("pipeline_run_id") not in proven:
            continue
        metrics = json.loads(str(run.get("metrics_json") or "{}"))
        signature = metrics.get("build_signature")
        if not isinstance(signature, str) or len(signature) < 16:
            continue
        version = f"basin-{signature[:16]}"
        if version not in present:
            continue
        published = run.get("published_at")
        if not isinstance(published, datetime) or published.tzinfo is None:
            raise ValueError("basin audited publish time must be timezone-aware")
        candidates.append((published, version))
    if not candidates:
        raise ValueError("no audited successful basin version exists in pinned dim_basin")
    newest = max(time for time, _ in candidates)
    selected = {version for time, version in candidates if time == newest}
    if len(selected) != 1:
        raise ValueError("ambiguous audited current basin version")
    return selected.pop()


@dataclass(frozen=True)
class RiverBuildPlan:
    action: Literal["build", "repair", "skip"]
    pipeline_run_id: str
    build_signature: str
    snapshots: tuple[PinnedSnapshot, ...]
    source_object_id: str
    basin_version: str
    dem_object_ids: tuple[str, ...]
    config_hash: str
    algorithm_version: str
    policy_id: str
    completed_outputs: tuple[str, ...]
    missing_outputs: tuple[str, ...]
    prior_run_id: str | None = None
    stage: str = "full"
    osm_object_id: str | None = None

    def __post_init__(self):
        if not valid_river_inputs(self.snapshots, self.stage):
            raise ValueError("River build pins must match the selected stage")
        if (
            self.action not in {"build", "repair", "skip"}
            or not self.source_object_id
            or not self.basin_version
            or not self.pipeline_run_id
            or not self.build_signature
        ):
            raise ValueError("invalid River build identity")
        if tuple(sorted(set(self.dem_object_ids))) != self.dem_object_ids or any(
            not i or "," in i for i in self.dem_object_ids
        ):
            raise ValueError("River DEM object IDs must be canonical")
        completed, missing = set(self.completed_outputs), set(self.missing_outputs)
        if (
            len(completed) != len(self.completed_outputs)
            or len(missing) != len(self.missing_outputs)
            or completed & missing
            or completed | missing != set(STAGE_OUTPUTS[self.stage])
        ):
            raise ValueError("River outputs must partition the three contracted tables")
        if (self.action == "skip") != (not missing):
            raise ValueError("River skip action must match completed outputs")

    def to_document(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> RiverBuildPlan:
        values = dict(document)
        values["snapshots"] = tuple(PinnedSnapshot(**row) for row in values["snapshots"])
        values["completed_outputs"] = tuple(values["completed_outputs"])
        values["missing_outputs"] = tuple(values["missing_outputs"])
        values["dem_object_ids"] = tuple(values["dem_object_ids"])
        return cls(**values)


def plan_river_build(
    snapshots: Sequence[PinnedSnapshot],
    *,
    config_hash: str,
    source_object_id: str,
    basin_version: str,
    dem_object_ids: tuple[str, ...],
    policy_id: str,
    algorithm_version: str,
    contract_version: str,
    history: Sequence[BuildRecord],
    stage: str = "full",
    osm_object_id: str | None = None,
) -> RiverBuildPlan:
    selected_hash = hashlib.sha256(
        json.dumps(
            {
                "config_hash": config_hash,
                "source_object_id": source_object_id,
                "basin_version": basin_version,
                "dem_object_ids": dem_object_ids,
                **({"stage": stage} if stage != "full" else {}),
                **({"osm_object_id": osm_object_id} if stage == "osm" else {}),
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    incremental = plan_incremental_build(
        # Core and hydraulics already bind the selected Raw identities. Other
        # jobs may append unrelated objects to the shared Meta table.
        snapshots=tuple(
            pin for pin in snapshots if stage == "full" or pin.table != "meta.source_objects"
        ),
        config_hash=selected_hash,
        policy_id=policy_id,
        algorithm_version=algorithm_version,
        contract_version=contract_version,
        required_outputs=STAGE_OUTPUTS[stage],
        history=tuple(row for row in history if row.status in SUCCESS),
    )
    return RiverBuildPlan(
        action=incremental.action,
        pipeline_run_id=f"river-{incremental.build_signature[:24]}",
        build_signature=incremental.build_signature,
        snapshots=tuple(sorted(snapshots)),
        source_object_id=source_object_id,
        basin_version=basin_version,
        dem_object_ids=dem_object_ids,
        config_hash=config_hash,
        algorithm_version=algorithm_version,
        policy_id=policy_id,
        completed_outputs=incremental.completed_outputs,
        missing_outputs=incremental.missing_outputs,
        prior_run_id=incremental.prior_run_id,
        stage=stage,
        osm_object_id=osm_object_id,
    )
