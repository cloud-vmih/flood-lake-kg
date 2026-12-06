"""Coverage is measured in an equal-area CRS and never assumed from ID counts."""

import json
from dataclasses import asdict

import geopandas as gpd
import pytest
from shapely.geometry import Polygon, box


def test_report_detects_local_area_outside_national():
    from flashflood_data.pipelines.study_area.diagnostics import inspect_aoi_coverage

    local = gpd.GeoSeries([box(103, 20, 103.2, 20.2)], crs=4326)
    national = gpd.GeoSeries([box(103, 20, 103.1, 20.2)], crs=4326)
    report = inspect_aoi_coverage(local, national, (2, 1), (1,))
    assert report.uncovered_area_m2 > 200_000_000
    assert report.local_basin_ids == (1, 2)
    assert report.missing_national_basin_ids == (2,)
    assert report.local_geometry_valid and report.national_geometry_valid
    json.dumps(asdict(report), allow_nan=False)


def test_report_measures_invalid_geometry_without_hiding_invalidity():
    from flashflood_data.pipelines.study_area.diagnostics import inspect_aoi_coverage

    invalid = Polygon([(103, 20), (104, 21), (103, 21), (104, 20), (103, 20)])
    report = inspect_aoi_coverage(
        gpd.GeoSeries([invalid], crs=4326),
        gpd.GeoSeries([box(102, 19, 105, 22)], crs=4326),
        (1,),
        (1,),
    )
    assert not report.local_geometry_valid
    assert report.national_geometry_valid
    assert report.uncovered_area_m2 == pytest.approx(0)


def test_audit_missing_inputs_does_not_create_dataset(tmp_path):
    from flashflood_data.pipelines.study_area.diagnostics import audit_aoi_coverage

    with pytest.raises(FileNotFoundError, match="hydrological_aoi"):
        audit_aoi_coverage(tmp_path)
    assert not (tmp_path / "dataset").exists()


@pytest.mark.parametrize("committed", [True, False])
def test_audit_rejects_bundle_published_during_input_reads(tmp_path, monkeypatch, committed):
    from flashflood_data.pipelines.study_area.aoi import StudyAreas, write_study_areas
    from flashflood_data.pipelines.study_area.diagnostics import BUNDLE_MANIFEST, audit_aoi_coverage

    config = tmp_path / "config" / "study_area.yaml"
    config.parent.mkdir()
    config.write_text("hydrobasins_level: 12\nupstream_hops: 1\n")
    source = tmp_path / "dataset" / "hybas_as_lev01-12_v1c" / "hybas_as_lev12_v1c.shp"
    source.parent.mkdir(parents=True)
    geometry = box(103, 20, 103.2, 20.2)
    gpd.GeoDataFrame({"HYBAS_ID": [1], "NEXT_DOWN": [0]}, geometry=[geometry], crs=4326).to_file(
        source
    )
    aoi_dir = tmp_path / "dataset" / "harmonized" / "aoi"
    write_study_areas(
        StudyAreas(*(geometry,) * 6), aoi_dir, local_basin_ids=(1,), national_basin_ids=(1,)
    )
    if not committed:
        (aoi_dir / BUNDLE_MANIFEST).unlink()
    admin = aoi_dir.parent / "admin" / "vietnam_boundary.geoparquet"
    admin.parent.mkdir()
    gpd.GeoDataFrame(geometry=[geometry], crs=4326).to_parquet(admin)
    read_file = gpd.read_file
    switched = False

    def publish_during_read(path, *args, **kwargs):
        nonlocal switched
        if not switched:
            switched = True
            replacement = box(103, 20, 103.3, 20.3)
            write_study_areas(
                StudyAreas(*(replacement,) * 6),
                aoi_dir,
                local_basin_ids=(1,),
                national_basin_ids=(1,),
            )
        return read_file(path, *args, **kwargs)

    monkeypatch.setattr(gpd, "read_file", publish_during_read)
    with pytest.raises(ValueError, match="bundle.*changed"):
        audit_aoi_coverage(tmp_path)
