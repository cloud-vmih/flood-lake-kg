"""Real raster calculations on bounded synthetic inputs, no Docker required."""

from zipfile import ZipFile

import geopandas as gpd
import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box

from flashflood_data.pipelines.silver_static_features.raster_inputs import (
    compute_basin_terrain,
)


def _fixture(tmp_path, *, nodata=False):
    path = tmp_path / "dem.tif"
    values = np.full((20, 20), -9999 if nodata else 100, dtype="float32")
    with rasterio.open(
        path, "w", driver="GTiff", count=1, width=20, height=20, dtype="float32",
        crs="EPSG:32648", transform=from_origin(500000, 2300000, 30, 30), nodata=-9999,
    ) as target:
        target.write(values, 1)
    geometry = gpd.GeoSeries(
        [box(500120, 2299640, 500360, 2299880)], crs="EPSG:32648",
    ).to_crs("EPSG:4326").iloc[0]
    basin = {"basin_id": "123", "basin_version": "v1", "geometry_hex": geometry.wkb.hex()}
    return basin, path


def test_constant_dem_produces_flat_terrain_without_local_derived_output(tmp_path):
    basin, path = _fixture(tmp_path)
    result = compute_basin_terrain(basin, [path], tmp_path, processing_crs="EPSG:32648", terrain_resolution_m=30)
    assert result["elevation_mean_m"] == pytest.approx(100)
    assert result["relief_m"] == pytest.approx(0)
    assert result["slope_mean_deg"] == pytest.approx(0)
    assert result["dem_coverage_fraction"] == pytest.approx(1)
    assert result["basin_id"] == "123"


def test_nodata_dem_reaches_staging_as_null_metrics(tmp_path):
    basin, path = _fixture(tmp_path, nodata=True)
    result = compute_basin_terrain(
        basin, [path], tmp_path, processing_crs="EPSG:32648", terrain_resolution_m=30,
    )
    assert result["basin_id"] == "123"
    assert result["dem_coverage_fraction"] == 0
    for name in (
        "elevation_min_m", "elevation_mean_m", "elevation_max_m",
        "relief_m", "slope_mean_deg", "slope_p90_deg",
    ):
        assert result[name] is None
    assert result["quality_status"] == "pending"


def test_large_basin_is_blocked_before_opening_dem(tmp_path):
    basin, path = _fixture(tmp_path)
    with pytest.raises(ValueError, match="memory limit"):
        compute_basin_terrain(basin, [path], tmp_path, processing_crs="EPSG:32648", terrain_resolution_m=30, max_pixels=1)


def test_provider_zip_with_dem_extension_can_be_read(tmp_path):
    basin, path = _fixture(tmp_path)
    archive = tmp_path / "provider.dem"
    with ZipFile(archive, "w") as bundle:
        bundle.write(path, "provider/DEM/tile_DEM.tif")
    result = compute_basin_terrain(basin, [archive], tmp_path, processing_crs="EPSG:32648", terrain_resolution_m=30)
    assert result["elevation_mean_m"] == pytest.approx(100)


def test_pipeline_uses_explicit_resolution_without_legacy_config(tmp_path, monkeypatch):
    from flashflood_data.pipelines.silver_static_features import terrain

    basin, path = _fixture(tmp_path)

    def unexpected_config():
        raise AssertionError("explicit pipeline grid must not load legacy config")

    monkeypatch.setattr(terrain, "load_feature_config", unexpected_config)
    result = compute_basin_terrain(
        basin, [path], tmp_path, processing_crs="EPSG:32648", terrain_resolution_m=60,
    )
    with rasterio.open(tmp_path / "basin-dem.tif") as mosaic:
        assert mosaic.res == (60, 60)
    assert result["elevation_mean_m"] == pytest.approx(100)
    assert result["slope_mean_deg"] == pytest.approx(0)



def test_partial_coverage_is_preserved_for_spark_dq(tmp_path):
    basin, path = _fixture(tmp_path)
    with rasterio.open(path, "r+") as dem:
        values = dem.read(1)
        values[:, :8] = -9999
        dem.write(values, 1)
    result = compute_basin_terrain(
        basin, [path], tmp_path, processing_crs="EPSG:32648", terrain_resolution_m=30,
    )
    assert 0 < result["dem_coverage_fraction"] < 0.99
    assert result["elevation_mean_m"] == pytest.approx(100)
    assert result["quality_status"] == "pending"


def test_unreadable_dem_still_raises(tmp_path):
    basin, path = _fixture(tmp_path)
    path.write_bytes(b"broken raster")
    with pytest.raises(rasterio.errors.RasterioIOError):
        compute_basin_terrain(
            basin, [path], tmp_path, processing_crs="EPSG:32648", terrain_resolution_m=30,
        )


def test_shared_verified_archive_is_extracted_once_across_basin_windows(tmp_path, monkeypatch):
    from flashflood_data.pipelines.silver_static_features import raster_inputs

    basin, path = _fixture(tmp_path)
    archive = tmp_path / 'provider.dem'
    with ZipFile(archive, 'w') as bundle:
        bundle.write(path, 'provider/DEM/tile_DEM.tif')
    extracted = {}
    first = tmp_path / 'first'
    second = tmp_path / 'second'
    first.mkdir()
    second.mkdir()
    original = raster_inputs._extract_dem
    calls = []

    def extract(path, destination):
        calls.append(path)
        return original(path, destination)

    monkeypatch.setattr(raster_inputs, '_extract_dem', extract)
    before = compute_basin_terrain(basin, [archive], first, processing_crs='EPSG:32648',
                                  terrain_resolution_m=30, extracted_tiles=extracted)
    after = compute_basin_terrain(basin, [archive], second, processing_crs='EPSG:32648',
                                 terrain_resolution_m=30, extracted_tiles=extracted)
    assert before == after
    assert calls == [archive]
