"""Pure execution planning without Spark or storage connections."""

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass

from flashflood_data.pipelines.silver_static_features.models import (
    BasinKey,
    StaticFeatureBatch,
)
from flashflood_data.pipelines.silver_static_features.pipeline_config import (
    StaticFeaturePipelineConfig,
)
from flashflood_data.pipelines.silver_static_features.planner import (
    plan_basin_batches,
)
from flashflood_data.shared.spark.models import BuildSignature, PinnedSnapshot


@dataclass(frozen=True)
class StaticFeatureExecutionPlan:
    pipeline_run_id: str
    build_signature: str
    config_hash: str
    snapshots: tuple[PinnedSnapshot, ...]
    batches: tuple[StaticFeatureBatch, ...]


def build_execution_plan(
    *,
    pipeline_run_id: str,
    config: StaticFeaturePipelineConfig,
    snapshots: Sequence[PinnedSnapshot],
    basins: Sequence[BasinKey],
) -> StaticFeatureExecutionPlan:
    """Validate pinned inputs and identify one scoped build."""
    run_id = pipeline_run_id.strip()
    if not run_id:
        raise ValueError("pipeline_run_id must not be empty")

    tables = [snapshot.table for snapshot in snapshots]
    if len(tables) != len(set(tables)):
        raise ValueError("input snapshot tables must be unique")

    required_tables = set(config.input_tables.model_dump().values())
    if set(tables) != required_tables:
        raise ValueError("input snapshots must match configured input tables")

    batches = plan_basin_batches(basins, batch_size=config.batch_size)

    canonical_config = json.dumps(
        config.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    )
    config_hash = hashlib.sha256(canonical_config.encode("utf-8")).hexdigest()

    scope = [
        basin.model_dump(mode="json")
        for batch in batches
        for basin in batch.basins
    ]
    identity = json.dumps(
        {"config_hash": config_hash, "basins": scope},
        sort_keys=True,
        separators=(",", ":"),
    )
    scoped_config_hash = hashlib.sha256(identity.encode("utf-8")).hexdigest()

    pinned = tuple(sorted(snapshots))
    signature = BuildSignature.create(
        snapshots=pinned,
        config_hash=scoped_config_hash,
        policy_id=config.revision_policy_version,
        algorithm_version=config.transform_version,
        contract_version=config.contract_version,
    ).value

    return StaticFeatureExecutionPlan(
        pipeline_run_id=run_id,
        build_signature=signature,
        config_hash=config_hash,
        snapshots=pinned,
        batches=batches,
    )
    