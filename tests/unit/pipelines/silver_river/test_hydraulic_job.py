"""Native adapter contracts use tiny immutable DEM fixtures, without Spark services."""

import hashlib
import json
from dataclasses import asdict

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import LineString


def test_resource_preflight_rejects_before_opening_any_raw_object(tmp_path, monkeypatch):
    from flashflood_data.pipelines.silver_river import hydraulic_job as job

    def forbidden(*args, **kwargs):
        pytest.fail("Raw opened before resource preflight")

    monkeypatch.setattr(job, "_open_dem", forbidden)
    monkeypatch.setattr(job, "_raw_stream", forbidden)
    payload = {
        "domain_bbox_wgs84": [104, 20, 106, 22],
        "domain_id": "huge",
        "routing_policy": {"max_cells": 1},
        "matching_policy": {},
        "reaches": [],
        "tiles": [
            {
                "object_id": "remote",
                "object_uri": "s3://raw/dem",
                "band": 1,
                "bbox_wgs84": [104, 20, 106, 22],
                "checksum": "a" * 64,
            }
        ],
    }
    with pytest.raises(ValueError, match="resource budget"):
        job.prepare_hydraulics(payload, output_root=tmp_path)


def test_direct_tiff_checksum_is_verified(tmp_path):
    from contextlib import ExitStack

    from flashflood_data.pipelines.silver_river import hydraulic_job as job
    from flashflood_data.pipelines.silver_river.dem import DemTile

    path = tmp_path / "bad.tif"
    path.write_bytes(b"not immutable DEM")
    with ExitStack() as stack, pytest.raises(ValueError, match="checksum"):
        job.local_dem_source(DemTile("bad", str(path), 1, (0, 0, 1, 1), "a" * 64), None, stack)


@pytest.mark.parametrize("archive", [False, True])
def test_native_build_stages_typed_metrics_and_stable_matching_identity(tmp_path, archive):
    import pyarrow.parquet as pq
    from rasterio.warp import transform_bounds

    from flashflood_data.pipelines.silver_river import hydraulic_job as job
    from flashflood_data.pipelines.silver_river.dem import DemTile

    path = tmp_path / "dem.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=7,
        height=7,
        count=1,
        dtype="float64",
        crs="EPSG:32648",
        transform=from_origin(500000, 2400000, 30, 30),
    ) as ds:
        ds.write(np.tile(np.arange(7, 0, -1, dtype=float), (7, 1)), 1)
    if archive:
        import zipfile

        bundle = tmp_path / "provider.DEM"
        with zipfile.ZipFile(bundle, "w", compression=zipfile.ZIP_DEFLATED) as out:
            out.write(path, "product/DEM/elevation_DEM.tif")
        path = bundle
    bbox = transform_bounds("EPSG:32648", "EPSG:4326", 500000, 2399790, 500210, 2400000)
    tile = DemTile("raw-1", str(path), 1, bbox, hashlib.sha256(path.read_bytes()).hexdigest())
    payload = {
        "domain_id": "toy",
        "domain_bbox_wgs84": bbox,
        "routing_policy": {"max_cells": 1000, "domain_complete": True},
        "matching_policy": {
            "source_crs": "EPSG:32648",
            "search_radius_m": 10,
            "min_contributing_area_km2": 0,
            "allow_local_domain_metrics": True,
        },
        "tiles": [asdict(tile)],
        "reaches": [
            {
                "river_reach_id": "r",
                "river_version": "v1",
                "upstream_node_id": "u",
                "downstream_node_id": "d",
                "length_km": 0.09,
                "geometry_wkb": LineString([(500045, 2399895), (500135, 2399895)]).wkb,
            }
        ],
    }
    result = job.prepare_hydraulics(payload, output_root=tmp_path / "artifacts")
    repeated = job.prepare_hydraulics(payload, output_root=tmp_path / "artifacts")
    assert result["matching_signature"] == repeated["matching_signature"]
    table = pq.read_table(result["reach_diagnostics_uri"])
    assert str(table.schema.field("elevation_drop_m").type) == "double"
    assert str(table.schema.field("diagnostic_json").type) == "string"
    assert table.num_rows == 1
    assert table.to_pylist()[0]["elevation_drop_m"] > 0
    assert table.to_pylist()[0]["dem_path_length_m"] > 0
    assert "original_profile_m" in table.to_pylist()[0]["diagnostic_json"]
    diagnostic = json.loads(table.to_pylist()[0]["diagnostic_json"])
    assert diagnostic["matching_signature"] == result["matching_signature"]
    assert (
        diagnostic["source_geometry_sha256"]
        == hashlib.sha256(payload["reaches"][0]["geometry_wkb"]).hexdigest()
    )
    assert diagnostic["source_geometry_crs"] == "EPSG:32648"
    assert result["reach_count"] == 1 and result["node_count"] == 2
    payload["matching_policy"]["search_radius_m"] = 11
    changed = job.prepare_hydraulics(payload, output_root=tmp_path / "artifacts")
    assert changed["matching_signature"] != result["matching_signature"]
    assert changed["hydrology_artifact_id"] == result["hydrology_artifact_id"]


def test_unapproved_hydrology_blocks_publication_and_preserves_artifact_references():
    from types import SimpleNamespace

    from flashflood_data.pipelines.silver_river.spark_job import (
        RiverQualityBlocked,
        assert_hydrology_publication_approved,
    )

    config = SimpleNamespace(
        hydraulic_method="dem_d8_topology_snap_v1", hydrology=SimpleNamespace(publish_enabled=False)
    )
    summary = {"hydrology": {"routing_manifest_uri": "/fixture/manifest.json"}}
    with pytest.raises(RiverQualityBlocked, match="pilot_not_approved"):
        assert_hydrology_publication_approved(config, summary)
    assert summary["publication_status"] == "pilot_not_approved"
    assert summary["hydrology"]["routing_manifest_uri"] == "/fixture/manifest.json"
    config.hydrology.publish_enabled = True
    assert_hydrology_publication_approved(config, summary)
    config.hydraulic_method = "endpoint_pixel"
    config.hydrology = None
    assert_hydrology_publication_approved(config, summary)


def test_worker_memory_cap_and_policy_budget_are_independent(monkeypatch):
    from flashflood_data.pipelines.silver_river.hydraulic_job import domain_preflight
    from flashflood_data.shared.geospatial.hydrology import RoutingPolicy

    monkeypatch.setenv("FLASHFLOOD_HYDROLOGY_NATIVE_MAX_BYTES", "1024")
    with pytest.raises(ValueError, match="resource budget"):
        domain_preflight((104, 20, 104.01, 20.01), RoutingPolicy(max_memory_bytes=4_000_000_000))
    monkeypatch.setenv("FLASHFLOOD_HYDROLOGY_NATIVE_MAX_BYTES", "4000000000")
    with pytest.raises(ValueError, match="resource budget"):
        domain_preflight((104, 20, 104.01, 20.01), RoutingPolicy(max_memory_bytes=1024))
