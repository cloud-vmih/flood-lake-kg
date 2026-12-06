"""Stable build identity shared by the Crossing planner and Spark stages."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from flashflood_data.pipelines.silver_crossings.config import CrossingsConfig
from flashflood_data.pipelines.silver_crossings.models import CrossingInputBundle
from flashflood_data.shared.spark.models import BuildSignature

JOB_NAME = "silver_river_crossings"
CONFIG_PATH = Path("config/pipelines/silver/river_crossings.yaml")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def configuration_hash(config: CrossingsConfig, policy_bytes: bytes) -> str:
    values = config.model_dump(mode="json")
    if values.get("network_scope") == "basin":
        values.pop("network_scope")
    return digest(
        {
            "config": values,
            "policy_hash": hashlib.sha256(policy_bytes).hexdigest(),
        }
    )


def _build_signature(
    bundle: CrossingInputBundle,
    config_hash: str,
    policy_id: str,
    geometry_processing_version: str,
    contract_version: str,
) -> str:
    return BuildSignature.create(
        snapshots=bundle.snapshots,
        config_hash=digest(
            (
                config_hash,
                bundle.road_version,
                bundle.river_version,
                bundle.basin_version,
                bundle.road_run_id,
                bundle.river_run_id,
                *((bundle.routing_aoi_version,) if bundle.routing_aoi_version else ()),
            )
        ),
        policy_id=policy_id,
        algorithm_version=geometry_processing_version,
        contract_version=contract_version,
    ).value


@dataclass(frozen=True)
class CrossingsBuildPlan:
    bundle: CrossingInputBundle
    config_hash: str
    policy_id: str
    geometry_processing_version: str
    contract_version: str
    build_signature: str
    pipeline_run_id: str

    def __post_init__(self) -> None:
        if not _SHA256.fullmatch(self.config_hash):
            raise ValueError("invalid crossing configuration hash")
        if not all((self.policy_id, self.geometry_processing_version, self.contract_version)):
            raise ValueError(
                "crossing policy, processing version and contract version are required"
            )
        expected = _build_signature(
            self.bundle,
            self.config_hash,
            self.policy_id,
            self.geometry_processing_version,
            self.contract_version,
        )
        if self.build_signature != expected or self.pipeline_run_id != f"crossing-{expected[:24]}":
            raise ValueError("crossing build signature or run ID does not match its inputs")

    def to_document(self) -> dict[str, Any]:
        document = asdict(self)
        if self.bundle.routing_aoi_version is None:
            document["bundle"].pop("routing_aoi_version")
        return document

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> CrossingsBuildPlan:
        values = dict(document)
        values["bundle"] = CrossingInputBundle.from_document(values["bundle"])
        return cls(**values)


def plan_crossings_build(
    bundle: CrossingInputBundle,
    config: CrossingsConfig,
    policy_id: str,
    config_hash: str,
) -> CrossingsBuildPlan:
    signature = _build_signature(
        bundle, config_hash, policy_id, config.geometry_processing_version, config.contract_version
    )
    return CrossingsBuildPlan(
        bundle=bundle,
        config_hash=config_hash,
        policy_id=policy_id,
        geometry_processing_version=config.geometry_processing_version,
        contract_version=config.contract_version,
        build_signature=signature,
        pipeline_run_id=f"crossing-{signature[:24]}",
    )
