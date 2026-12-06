"""Contracts shared by the Airflow planner and the Spark publisher."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import yaml

PIPELINE = "silver_basin_curve_number"
STAGING_BATCH = "input"
OUTPUT = "silver.basin_curve_number"
QUARANTINE = "quarantine.rejected_rows"
KEYS = ("basin_id", "basin_version", "cn_build_version")
RASTER_INPUT = "bronze.raster_coverage"
META_INPUT = "meta.source_objects"
BASIN_INPUT = "silver.dim_basin"
INPUTS = (BASIN_INPUT, RASTER_INPUT, META_INPUT)
HSG = "hysogs250m"
WORLDCOVER = "esa_worldcover_2021_v200"
PERMANENT_WATER_CLASS = 80
AOI = "dataset/harmonized/aoi/environmental_aoi.geoparquet"
CONFIG = "config/pipelines/silver/basin_curve_number.yaml"
LOOKUP = "config/pipelines/silver/curve_number_lookup.yaml"
POLICY = "config/quality/silver_curve_number.yaml"


def canonical(value: object) -> str:
    return json.dumps(value, allow_nan=False, sort_keys=True, separators=(",", ":"))


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value).encode()).hexdigest()


@dataclass(frozen=True)
class CurveNumberConfig:
    contract_version: str
    algorithm_version: str
    hsg_version: str
    worldcover_version: str
    minimum_coverage: float

    def __post_init__(self) -> None:
        fields = (self.contract_version, self.algorithm_version,
                  self.hsg_version, self.worldcover_version)
        if any(not isinstance(value, str) or not value.strip() for value in fields):
            raise ValueError("Curve Number version fields must be non-empty strings")
        if not isinstance(self.minimum_coverage, (int, float)) or not 0 < self.minimum_coverage <= 1:
            raise ValueError("Curve Number minimum coverage must be in (0, 1]")


def load_config(root: Path) -> CurveNumberConfig:
    return CurveNumberConfig(**yaml.safe_load((root / CONFIG).read_text(encoding="utf-8")))


def config_hash(root: Path, aoi_checksum: str) -> str:
    return digest({
        "environmental_aoi": aoi_checksum,
        **{path: hashlib.sha256((root / path).read_bytes()).hexdigest()
           for path in (CONFIG, LOOKUP, POLICY)},
    })
