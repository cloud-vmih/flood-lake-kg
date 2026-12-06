from pathlib import Path

import pytest
from pydantic import ValidationError

from flashflood_data.pipelines.silver_road.config import RoadNetworkConfig, load_road_config
from flashflood_data.pipelines.silver_road.quality import _validate_policy
from flashflood_data.shared.quality.policy import load_quality_policy

ROOT = Path(__file__).resolve().parents[4]


def test_checked_in_config_identifies_road_scope_and_validates_speed_policy():
    config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml")
    assert config.highway_classes
    assert config.target_crs == "EPSG:4326"
    assert config.measurement_crs == "EPSG:32648"
    assert config.speed_kmh_by_class == {}
    assert config.require_osm_node_refs is True
    assert config.network_scope == "routing"
    assert {"residential", "unclassified", "living_street", "service"} <= set(
        config.highway_classes
    )
    assert config.local_evidence_classes == ("track",)
    with pytest.raises(ValidationError, match="speed"):
        RoadNetworkConfig.model_validate(
            config.model_dump() | {"speed_kmh_by_class": {"primary": float("nan")}}
        )
    with pytest.raises(ValidationError):
        RoadNetworkConfig.model_validate(config.model_dump() | {"coordinate_precision": 0})


def test_checked_in_quality_policy_has_rejection_gate_and_warning_rules():
    config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml")
    rules = _validate_policy(load_quality_policy(ROOT / config.quality_policy_path))
    assert rules["road_osm_geometry_valid"].severity == "reject"
    assert rules["road_osm_node_refs_aligned"].severity == "reject"
    assert rules["road_edge_nodes_exist"].severity == "fatal"
    assert rules["road_edge_travel_time_available"].severity == "warning"
