"""Consumers must never use a partially published AOI bundle."""

import json
from stat import S_IROTH

import geopandas as gpd
import pytest
from shapely.geometry import box

from flashflood_data.pipelines.study_area.aoi import StudyAreas, write_study_areas


def _areas():
    local = box(103, 20, 103.1, 20.1)
    national = box(103, 20, 104, 21)
    return StudyAreas(local, local, national, local, national, national)


def test_generated_aoi_is_readable_by_a_spark_worker_with_a_different_uid(tmp_path):
    paths = write_study_areas(_areas(), tmp_path)

    assert all(path.stat().st_mode & S_IROTH for path in paths)


def test_bundle_rerun_has_same_identity_and_detects_modified_member(tmp_path):
    from flashflood_data.pipelines.study_area.diagnostics import validate_aoi_bundle

    write_study_areas(_areas(), tmp_path, local_basin_ids=(2, 1), national_basin_ids=(1, 2, 3))
    before = validate_aoi_bundle(tmp_path)
    write_study_areas(_areas(), tmp_path, local_basin_ids=(1, 2), national_basin_ids=(3, 2, 1))
    after = validate_aoi_bundle(tmp_path)
    assert before["bundle_id"] == after["bundle_id"]
    assert after["local_basin_ids"] == [1, 2]
    gpd.GeoDataFrame(geometry=[box(100, 10, 101, 11)], crs=4326).to_parquet(
        tmp_path / "hydrological_aoi.geoparquet"
    )
    with pytest.raises(ValueError, match="checksum"):
        validate_aoi_bundle(tmp_path)


def test_failed_publication_blocks_consumers_until_successful_retry(tmp_path, monkeypatch):
    from flashflood_data.pipelines.study_area.diagnostics import validate_aoi_bundle

    write_study_areas(_areas(), tmp_path)
    original = type(tmp_path).replace

    def fail_midway(path, target):
        if target.name == "environmental_aoi.geoparquet" and target.parent == tmp_path:
            raise OSError("simulated interrupted publication")
        return original(path, target)

    with monkeypatch.context() as patch:
        patch.setattr(type(tmp_path), "replace", fail_midway)
        with pytest.raises(OSError, match="interrupted"):
            write_study_areas(_areas(), tmp_path)
    with pytest.raises(ValueError, match="incomplete"):
        validate_aoi_bundle(tmp_path)
    write_study_areas(_areas(), tmp_path)
    assert validate_aoi_bundle(tmp_path)["status"] == "committed"
    json.loads((tmp_path / "aoi_bundle_manifest.json").read_text())


def test_legacy_bundle_requires_explicit_diagnostic_mode(tmp_path):
    from flashflood_data.pipelines.study_area.diagnostics import validate_aoi_bundle

    with pytest.raises(ValueError, match="manifest"):
        validate_aoi_bundle(tmp_path)
    assert validate_aoi_bundle(tmp_path, allow_legacy=True)["status"] == "legacy_uncommitted"


def test_invalid_coverage_blocks_publication_without_replacing_previous_bundle(tmp_path):
    from flashflood_data.pipelines.study_area.diagnostics import validate_aoi_bundle

    write_study_areas(_areas(), tmp_path)
    before = validate_aoi_bundle(tmp_path)
    areas = _areas()
    bad = StudyAreas(
        areas.core,
        areas.hydrological,
        areas.environmental,
        areas.exposure,
        areas.vietnam,
        box(103, 20, 103.01, 20.01),
    )
    with pytest.raises(ValueError, match="coverage failed"):
        write_study_areas(bad, tmp_path)
    assert validate_aoi_bundle(tmp_path)["bundle_id"] == before["bundle_id"]


def test_geometry_identity_ignores_ring_direction_and_discards_nonpolygon_parts():
    from shapely.geometry import GeometryCollection, LineString

    from flashflood_data.pipelines.study_area.diagnostics import (
        canonical_polygon,
        semantic_geometry_hash,
    )

    polygon = box(103, 20, 104, 21)
    mixed = GeometryCollection([polygon, LineString([(103, 20), (105, 22)])])
    assert canonical_polygon(mixed).equals(polygon)
    original = gpd.GeoDataFrame(geometry=[polygon], crs=4326)
    reversed_ring = gpd.GeoDataFrame(geometry=[polygon.reverse()], crs=4326)
    assert semantic_geometry_hash(original) == semantic_geometry_hash(reversed_ring)
