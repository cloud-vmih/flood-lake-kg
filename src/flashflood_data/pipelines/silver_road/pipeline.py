"""Road build identity and the independent Spark stage contract."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.snapshots import plan_incremental_build

JOB_NAME = "silver_road_network"
INPUTS = ("bronze.osm_feature_raw", "meta.source_objects", "silver.dim_basin")
OUTPUTS = ("silver.dim_road_node", "silver.dim_road_edge", "silver.road_basin")
STAGES = ("normalize", "graph", "publish")
SUCCESS = {"succeeded", "succeeded_with_warning"}
ENTRYPOINT = "flashflood_data.pipelines.silver_road.spark_job"
CONFIG_PATH = Path("config/pipelines/silver/road_network.yaml")
_HASH = re.compile(r"^[0-9a-f]{64}$")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def configuration_hash(config, policy_bytes):
    values = config.model_dump(mode="json")
    if values.get("network_scope") == "basin":
        values.pop("network_scope")
    return hashlib.sha256(
        canonical(values).encode() + policy_bytes
    ).hexdigest()


@dataclass(frozen=True)
class RoadBuildPlan:
    action: Literal["build", "repair", "skip"]
    snapshots: tuple[PinnedSnapshot, ...]
    source_object_id: str
    basin_version: str
    road_version: str
    pipeline_run_id: str
    build_signature: str
    config_hash: str
    algorithm_version: str
    policy_id: str
    contract_version: str
    missing_outputs: tuple[str, ...]
    completed_outputs: tuple[str, ...]
    routing_aoi_version: str | None = None

    def __post_init__(self):
        if len(self.snapshots) != len(INPUTS) or {s.table for s in self.snapshots} != set(INPUTS):
            raise ValueError("road build must pin exactly the three Road inputs")
        if not all(
            (
                self.source_object_id,
                self.basin_version,
                self.algorithm_version,
                self.policy_id,
                self.contract_version,
                self.road_version,
            )
        ):
            raise ValueError("incomplete road build identity")
        if not _HASH.fullmatch(self.config_hash) or not _HASH.fullmatch(self.build_signature):
            raise ValueError("invalid road configuration or build signature")
        if self.routing_aoi_version is not None and not re.fullmatch(
            r"routing-[0-9a-f]{64}", self.routing_aoi_version
        ):
            raise ValueError("invalid Road routing AOI version")
        by_stage = (*self.missing_outputs, *self.completed_outputs)
        if len(by_stage) != len(OUTPUTS) or set(by_stage) != set(OUTPUTS):
            raise ValueError("road plan must cover the three outputs exactly once")
        expected = (
            "skip" if not self.missing_outputs else "repair" if self.completed_outputs else "build"
        )
        if self.action != expected or self.pipeline_run_id != f"road-{self.build_signature[:24]}":
            raise ValueError("invalid road plan state or run ID")

    def to_document(self):
        document = asdict(self)
        if self.routing_aoi_version is None:
            document.pop("routing_aoi_version")
        return document

    @classmethod
    def from_document(cls, value):
        return cls(
            **{
                **value,
                "snapshots": tuple(PinnedSnapshot(**s) for s in value["snapshots"]),
                "missing_outputs": tuple(value["missing_outputs"]),
                "completed_outputs": tuple(value["completed_outputs"]),
            }
        )


def plan_road_build(
    snapshots,
    *,
    source_object_id,
    basin_version,
    config_hash,
    algorithm_version,
    policy_id,
    contract_version,
    history=(),
    routing_aoi_version=None,
):
    snapshots = tuple(sorted(snapshots))
    by_name = {s.table: s.snapshot_id for s in snapshots}
    routing = {"routing_aoi_version": routing_aoi_version} if routing_aoi_version else {}
    # Third-party ingestion advances meta.source_objects. The selected immutable
    # object, not an unrelated Meta commit, determines the Road input revision.
    road_version = (
        "road-"
        + digest(
            {
                "source_object_id": source_object_id,
                "osm_snapshot_id": by_name[INPUTS[0]],
                "basin_version": basin_version,
                "config_hash": config_hash,
                "algorithm_version": algorithm_version,
                **routing,
            }
        )[:20]
    )
    incremental = plan_incremental_build(
        snapshots=tuple(s for s in snapshots if s.table != INPUTS[1]),
        config_hash=digest((config_hash, source_object_id, basin_version, road_version)),
        policy_id=policy_id,
        algorithm_version=algorithm_version,
        contract_version=contract_version,
        required_outputs=OUTPUTS,
        history=tuple(row for row in history if row.status in SUCCESS),
    )
    return RoadBuildPlan(
        action=incremental.action,
        snapshots=snapshots,
        source_object_id=source_object_id,
        basin_version=basin_version,
        road_version=road_version,
        pipeline_run_id=f"road-{incremental.build_signature[:24]}",
        build_signature=incremental.build_signature,
        config_hash=config_hash,
        algorithm_version=algorithm_version,
        policy_id=policy_id,
        contract_version=contract_version,
        missing_outputs=incremental.missing_outputs,
        completed_outputs=incremental.completed_outputs,
        routing_aoi_version=routing_aoi_version,
    )


def stage_request(plan, stage, dependencies=()):
    expected_dependencies = {
        "normalize": (),
        "graph": ("normalize",),
        "publish": ("normalize", "graph"),
    }
    if plan.action == "skip" or stage not in STAGES:
        raise ValueError("invalid road stage for submission")
    if tuple(item["stage"] for item in dependencies) != expected_dependencies[stage]:
        raise ValueError("invalid Road staging dependencies")
    identity = digest(
        (plan.build_signature, stage, plan.missing_outputs if stage == "publish" else ())
    )
    app_id = f"silver-road-{stage}-{identity[:20]}"
    return SparkApplicationRequest(
        application_id=app_id,
        pipeline_run_id=plan.pipeline_run_id,
        pipeline=JOB_NAME,
        entrypoint=ENTRYPOINT,
        snapshots=plan.snapshots,
        build_signature=plan.build_signature,
        output_manifest_uri=f"s3://staging/silver/{JOB_NAME}/{app_id}/result.json",
        arguments=(
            canonical({"stage": stage, "plan": plan.to_document(), "dependencies": dependencies}),
        ),
    )


def parse_stage_request(request):
    if len(request.arguments) != 1:
        raise ValueError("road stage requires one JSON argument")
    data = json.loads(request.arguments[0])
    if set(data) != {"stage", "plan", "dependencies"}:
        raise ValueError("invalid road stage request fields")
    plan = RoadBuildPlan.from_document(data["plan"])
    stage, dependencies = data["stage"], data["dependencies"]
    if stage_request(plan, stage, dependencies) != request:
        raise ValueError("Road request identity mismatch")
    return plan, stage, dependencies
