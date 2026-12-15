"""Validated request and Iceberg release references for the Gold Impact DAG."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import yaml
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from flashflood_data.shared.routing_policy import (
    EXPERIMENTAL_BASIN_EXCLUSION,
    STRICT_BASIN_EXCLUSION,
)

JOB = "gold_impact_and_publish"
CONFIG_PATH = Path("config/pipelines/gold/impact.yaml")
QUALITY_PATH = Path("config/quality/gold_impact.yaml")
BASIN_IMPACT = "gold.basin_impact"
ROAD_IMPACT = "gold.road_segment_impact"
ACCESSIBILITY = "gold.release_settlement_accessibility"
MANIFEST = "meta.risk_release_manifest"
OUTPUT_TABLES = (BASIN_IMPACT, ROAD_IMPACT, ACCESSIBILITY)


class ImpactRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    assessment_set_id: str | None = Field(default=None, min_length=1)
    graph_version: str | None = Field(default=None, min_length=1)
    target_time: AwareDatetime | None = None
    as_of_time: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    road_status_time: AwareDatetime | None = None

    @field_validator("target_time", "as_of_time", "road_status_time")
    @classmethod
    def normalize_utc(cls, value):
        return None if value is None else value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_cutoffs(self):
        if self.road_status_time and self.road_status_time > self.as_of_time:
            raise ValueError("road status time must not follow as_of_time")
        if self.target_time and self.target_time > self.as_of_time:
            raise ValueError("CURRENT target time must not follow as_of_time")
        return self


class ImpactConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    routing_policy_id: str = STRICT_BASIN_EXCLUSION
    method_version: str = "kg-impact-policy-a-v1"
    policy_id: str = "gold-impact-v1"
    freshness_minutes: int = Field(default=120, ge=15, le=1440)
    reconcile_minutes: Literal[5, 10, 15, 20, 30] = 15
    enable_operational_schedule: bool = False
    vehicle_profile_ids: tuple[str, ...] = ("car",)
    destination_groups: tuple[Literal["healthcare", "shelter", "evacuation_verified"], ...] = (
        "healthcare", "shelter", "evacuation_verified",
    )
    comparison_metric: Literal["distance_m", "travel_time_s"] = "travel_time_s"
    downstream_max_hops: int = Field(default=1, ge=1, le=32)
    avoid_levels: tuple[Literal["PRIORITY_REVIEW", "MONITOR"], ...] = ("MONITOR", "PRIORITY_REVIEW")
    kg_batch_size: int = Field(default=500, ge=1, le=1000)

    @field_validator("vehicle_profile_ids", "destination_groups")
    @classmethod
    def require_unique_entries(cls, values):
        if not values or any(not value.strip() for value in values) or len(set(values)) != len(values):
            raise ValueError("impact profiles and destination groups must be nonempty and unique")
        return values

    @model_validator(mode="after")
    def check_strict_policy(self):
        if self.routing_policy_id in {STRICT_BASIN_EXCLUSION, EXPERIMENTAL_BASIN_EXCLUSION} and (
            set(self.avoid_levels) != {"MONITOR", "PRIORITY_REVIEW"}
        ):
            raise ValueError("Basin exclusion routing requires avoidance for MONITOR and PRIORITY_REVIEW")
        if self.method_version == "kg-impact-policy-a-v1" and self.downstream_max_hops != 1:
            raise ValueError("Policy A prioritizes review for a single downstream hop")
        return self

    def fact_config(self):
        return self.model_dump(mode="json", exclude={
            "enable_operational_schedule", "reconcile_minutes", "kg_batch_size",
        })


class InputSnapshotRef(BaseModel):
    table_name: str
    iceberg_snapshot_id: int = Field(gt=0)
    role: str


class ReleaseInputs(BaseModel):
    """The selected facts shared by compute, commit, audit and serving publication."""

    model_config = ConfigDict(extra="allow", frozen=True)

    release_id: str = Field(pattern=r"^[a-z0-9-]+$")
    fact_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    scope_id: str
    run_mode: Literal["operational", "retrospective"]
    product_view: Literal["CURRENT"]
    target_times: tuple[AwareDatetime, ...] = Field(min_length=1)
    as_of_time: AwareDatetime
    road_status_time: AwareDatetime
    freshness_deadline: AwareDatetime
    assessment_set_ids: tuple[str, ...] = Field(min_length=1)
    basin_version: str
    graph_version: str
    road_version: str
    routing_aoi_version: str
    routing_profile_version: str
    access_build_version: str
    routing_policy_id: str
    input_snapshot_refs: tuple[InputSnapshotRef, ...] = Field(min_length=1)
    expected_basin_keys: tuple[tuple[AwareDatetime, str, str], ...] = Field(min_length=1)

    @model_validator(mode="after")
    def require_consistent_scope(self):
        expected = self.expected_basin_keys
        if len(set(expected)) != len(expected) or {key[0] for key in expected} != set(self.target_times):
            raise ValueError("expected basin keys must cover each release target exactly by basin")
        if {key[2] for key in expected} != {self.basin_version}:
            raise ValueError("expected basin keys must use the release basin version")
        if self.road_status_time > self.as_of_time:
            raise ValueError("road status time must not follow as_of_time")
        return self


class ReleaseManifest(BaseModel):
    """Public manifest projection used to verify the DAG event after commit."""

    model_config = ConfigDict(extra="allow")

    release_id: str
    scope_id: str
    target_times: tuple[AwareDatetime, ...]
    generation: int = Field(ge=1)
    published_at: AwareDatetime
    status: Literal["PUBLISHED"]


def load_impact_config(root: Path) -> ImpactConfig:
    return ImpactConfig.model_validate(yaml.safe_load((root / CONFIG_PATH).read_text()))
