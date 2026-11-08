"""Tests for the Silver static feature pipeline configuration."""

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from flashflood_data.pipelines.silver_static_features.pipeline_config import (
    load_static_feature_pipeline_config,
)

ROOT = Path(__file__).resolve().parents[4]
CONFIG_PATH = ROOT / "config/pipelines/silver/basin_static_features.yaml"


def test_load_repository_pipeline_config() -> None:
    config = load_static_feature_pipeline_config(CONFIG_PATH)

    assert config.pipeline_id == "silver_basin_static_features"
    assert config.input_tables.basin == "silver.dim_basin"
    assert config.output_tables.feature == "silver.basin_static_feature"
    assert config.soil_depth_bands_cm == ((0, 30),)
    assert config.batch_size > 0


@pytest.mark.parametrize(
    ("updates", "message"),
    [
        ({"batch_size": 0}, "batch_size"),
        ({"soil_depth_bands_cm": []}, "must not be empty"),
        ({"soil_depth_bands_cm": [[30, 0]]}, "start < end"),
        ({"soil_depth_bands_cm": [[0, 30], [20, 100]]}, "must not overlap"),
        ({"unknown_setting": True}, "Extra inputs"),
    ],
)
def test_invalid_pipeline_config_is_rejected(
    tmp_path: Path,
    updates: dict,
    message: str,
) -> None:
    document = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    document.update(updates)

    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")

    with pytest.raises(ValidationError, match=message):
        load_static_feature_pipeline_config(path)