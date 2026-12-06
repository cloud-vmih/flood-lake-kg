from pathlib import Path

import pytest
from pydantic import ValidationError

ROOT = Path(__file__).parents[4]


def test_load_validates_fixed_source_and_outputs():
    from flashflood_data.pipelines.silver_river.config import load_river_config

    config = load_river_config(ROOT / "config/pipelines/silver/river_network.yaml")
    assert config.source_id == "hydrorivers_v10"
    assert config.field_map["river_reach_id"] == "HYRIV_ID"
    assert (
        config.algorithm_version
        == "river-normalize-v2:river-topology-provider-v1:river-overlay-v1:river-revision-v1:river-dem-endpoints-v1:river-data-version-v1:osm-attribution-v1:basin-scope-v1"
    )
    assert config.output_tables.model_dump() == {
        "reach": "silver.dim_river_reach",
        "edge": "silver.river_reach_edge",
        "basin": "silver.river_basin",
    }
    for updates in (
        {"snap_tolerance_m": 0},
        {"snap_tolerance_m": float("nan")},
        {"field_map": {"river_reach_id": "HYRIV_ID;DROP TABLE x"}},
        {"quality_policy_path": "../secret.yaml"},
        {
            "output_tables": {
                "reach": "silver.wrong",
                "edge": "silver.river_reach_edge",
                "basin": "silver.river_basin",
            }
        },
    ):
        with pytest.raises(ValidationError):
            type(config).model_validate(config.model_dump() | updates)


def test_hydrologic_method_requires_explicit_domain_and_policies():
    from flashflood_data.pipelines.silver_river.config import load_river_config

    baseline = load_river_config(ROOT / "config/pipelines/silver/river_network.yaml")
    assert baseline.hydraulic_method == "endpoint_pixel"
    with pytest.raises(ValidationError):
        type(baseline).model_validate(
            baseline.model_dump() | {"hydraulic_method": "dem_d8_topology_snap_v1"}
        )


def test_hydrologic_matcher_must_use_normalized_geometry_crs():
    from flashflood_data.pipelines.silver_river.config import load_river_config

    baseline = load_river_config(ROOT / "config/pipelines/silver/river_network.yaml")
    value = baseline.model_dump() | {
        "hydraulic_method": "dem_d8_topology_snap_v1",
        "hydrology": {
            "domain_id": "pilot",
            "domain_bbox_wgs84": [103, 22, 104, 23],
            "routing_policy": {"metric_crs": "EPSG:32648"},
            "matching_policy": {"source_crs": "EPSG:32648"},
        },
    }
    with pytest.raises(ValidationError, match="normalized geometry CRS"):
        type(baseline).model_validate(value)
