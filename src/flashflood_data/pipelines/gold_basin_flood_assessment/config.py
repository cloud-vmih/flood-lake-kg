"""Versioned controls for the first Gold SCS–CN profile."""

from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

CONFIG_PATH = Path("config/pipelines/gold/basin_flood_assessment.yaml")
QUALITY_PATH = Path("config/quality/gold_basin_flood_assessment.yaml")


class DryGapPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    hourly_max_mm: float = Field(ge=0, allow_inf_nan=False)
    total_max_mm: float = Field(ge=0, allow_inf_nan=False)


class AssessmentConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    contract_version: str
    algorithm_version: str
    policy_id: str
    dry_gap_hours: int = Field(ge=1, le=168, strict=True)
    retrospective_dry_gap: DryGapPolicy | None = None
    initial_abstraction_ratio: float = Field(ge=0, le=1, allow_inf_nan=False)
    minimum_weather_coverage: float = Field(gt=0, le=1, allow_inf_nan=False)
    minimum_cn_coverage: float = Field(gt=0, le=1, allow_inf_nan=False)
    allow_era5_precipitation_fallback: bool
    allow_pdir_now_fallback: bool = False
    operational_algorithm_version: str = "scs-cn-fixed-operational-v1"
    enable_operational_schedule: bool = False
    window_hours: tuple[int, ...] = (3,)
    moisture_enabled: bool = False
    moisture_max_age_hours: int = Field(default=6, ge=1, le=24, strict=True)
    retrospective_reference_set_id: str | None = Field(default=None, min_length=1)
    operational_reference_set_id: str | None = Field(default=None, min_length=1)
    classification_thresholds_file: str | None = Field(default=None, min_length=1)

    @field_validator("window_hours")
    @classmethod
    def canonical_windows(cls, values):
        if not values or set(values) - {1, 3, 6} or len(values) != len(set(values)):
            raise ValueError("Gold window_hours must contain distinct values from 1, 3 and 6")
        return tuple(sorted(values))

    def reference_set_id(self, run_mode: str) -> str | None:
        if run_mode == "operational":
            return self.operational_reference_set_id
        return self.retrospective_reference_set_id

    def for_assessment(self, run_mode: str) -> dict:
        config = self.model_dump(
            mode="json", exclude={"enable_operational_schedule", "operational_algorithm_version",
                                  "retrospective_reference_set_id", "operational_reference_set_id"},
        )
        if run_mode == "operational":
            config["algorithm_version"] = self.operational_algorithm_version
        elif not self.allow_pdir_now_fallback:
            config.pop("allow_pdir_now_fallback")
        if self.classification_thresholds_file is None:
            config.pop("classification_thresholds_file")
        if run_mode == "operational" or self.retrospective_dry_gap is None:
            config.pop("retrospective_dry_gap")
        return config


def load_config(path: Path) -> AssessmentConfig:
    return AssessmentConfig.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
