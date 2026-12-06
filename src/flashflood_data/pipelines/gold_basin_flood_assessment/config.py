"""Versioned controls for the first Gold SCS–CN profile."""

from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

CONFIG_PATH = Path("config/pipelines/gold/basin_flood_assessment.yaml")
QUALITY_PATH = Path("config/quality/gold_basin_flood_assessment.yaml")


class AssessmentConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    contract_version: str
    algorithm_version: str
    policy_id: str
    dry_gap_hours: int = Field(ge=1, le=168, strict=True)
    initial_abstraction_ratio: float = Field(ge=0, le=1, allow_inf_nan=False)
    minimum_weather_coverage: float = Field(gt=0, le=1, allow_inf_nan=False)
    minimum_cn_coverage: float = Field(gt=0, le=1, allow_inf_nan=False)
    allow_era5_precipitation_fallback: bool


def load_config(path: Path) -> AssessmentConfig:
    return AssessmentConfig.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
