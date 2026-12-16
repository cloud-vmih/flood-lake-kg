"""Terrain and travel policies with independently versioned identities."""

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, model_validator

CONFIG_PATH = Path("config/pipelines/silver/road_routing_profile.yaml")


class Policy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SpeedEstimate(Policy):
    kmh: FiniteFloat = Field(gt=0)
    source: str = Field(min_length=1)
    kind: Literal["assumed", "observed"]


class SurfaceAdjustment(Policy):
    speed_factor: FiniteFloat = Field(gt=0, le=1)
    source: str = Field(min_length=1)


class GradeAdjustment(Policy):
    maximum_grade_pct: FiniteFloat | None = Field(default=None, gt=0)
    seconds_factor_per_grade_pct: FiniteFloat = Field(gt=0)
    minimum_coverage_fraction: FiniteFloat = Field(gt=0, le=1)
    source: str = Field(min_length=1)


class VehicleProfile(Policy):
    access_tags: tuple[str, ...] = ("motorcar", "motor_vehicle", "vehicle", "access")
    speed_tags: tuple[str, ...] = ("motorcar", "motor_vehicle")
    default_allowed_classes: tuple[str, ...] = ()
    default_prohibited_classes: tuple[str, ...] = ()
    speed_kmh_by_class: dict[str, SpeedEstimate]
    fallback: SpeedEstimate | None = None
    surface_adjustments: dict[str, SurfaceAdjustment] = Field(default_factory=dict)
    smoothness_adjustments: dict[str, SurfaceAdjustment] = Field(default_factory=dict)
    uphill_adjustment: GradeAdjustment | None = None

    @model_validator(mode="after")
    def check_classes(self):
        if set(self.default_allowed_classes) & set(self.default_prohibited_classes):
            raise ValueError("vehicle access defaults overlap")
        if not self.access_tags or self.access_tags[-1] != "access":
            raise ValueError("vehicle access tags must end with access")
        return self


class TerrainPolicy(Policy):
    algorithm_version: str = "road-terrain-v1"
    measurement_crs: Literal["EPSG:32648"] = "EPSG:32648"
    dem_source_id: str = "cop_dem_glo30_2024_1"
    mountain_source_id: str = "unep_wcmc_mountain_class_2002"
    dem_sample_spacing_m: FiniteFloat = Field(default=45.0, gt=0)
    mountain_values: tuple[int, ...] = (1, 2, 3, 4, 5, 6, 7)
    nonmountain_values: tuple[int, ...] = (0,)
    partitions: int = Field(default=16, ge=1)

    @model_validator(mode="after")
    def check_classes(self):
        if not self.mountain_values or set(self.mountain_values) & set(self.nonmountain_values):
            raise ValueError("mountain and nonmountain classes must be distinct")
        return self


class RoutingProfileConfig(Policy):
    terrain: TerrainPolicy = Field(default_factory=TerrainPolicy)
    travel_algorithm_version: str = "road-travel-v1"
    contract_version: str = "v1"
    quality_policy_id: str = "silver_road_routing_profile_v1"
    vehicle_profiles: dict[str, VehicleProfile] = Field(min_length=1)


def load_config(path: Path) -> RoutingProfileConfig:
    return RoutingProfileConfig.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
