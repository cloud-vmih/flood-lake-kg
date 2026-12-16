"""Configuration contract for Silver facilities."""

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from flashflood_data.pipelines.silver_facilities.config import load_facilities_config

ROOT = Path(__file__).resolve().parents[4]
CONFIG_PATH = ROOT / "config/pipelines/silver/facilities.yaml"


def test_repository_facilities_config_is_valid() -> None:
    config = load_facilities_config(CONFIG_PATH)

    assert config.pipeline_id == "silver_facilities"
    assert config.input_tables["osm"] == "bronze.osm_feature_raw"
    assert config.input_tables["basin"] == "silver.dim_basin"
    assert config.osm_source_id == "geofabrik_vietnam_snapshot"
    assert config.output_tables == {
        "facility": "silver.dim_facility",
        "relation": "silver.facility_basin",
    }
    assert config.metric_crs == "EPSG:32648"
    assert "healthcare" in config.allowed_facility_types
    assert config.tag_mapping["amenity"]["college"] == "education"
    assert config.tag_mapping["amenity"]["university"] == "education"


@pytest.mark.parametrize(
    ("updates", "message"),
    [
        ({"tag_mapping": {}}, "tag_mapping"),
        ({"metric_crs": "   "}, "must not be empty"),
        ({"allowed_facility_types": []}, "must be non-empty and unique"),
        ({"tag_mapping": {"amenity": {"hospital": "unapproved"}}}, "outside allowed_facility_types"),
    ],
)
def test_invalid_facilities_config_is_rejected(
    tmp_path: Path,
    updates: dict,
    message: str,
) -> None:
    document = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    document.update(updates)
    path = tmp_path / "facilities.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")

    with pytest.raises(ValidationError, match=message):
        load_facilities_config(path)
