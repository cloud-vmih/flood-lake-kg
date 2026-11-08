"""Numerical production source contracts, using small real GeoTIFFs."""

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box

from flashflood_data.pipelines.silver_static_features.source_features import (
    DEPTHS,
    SOIL_FIELDS,
    STATISTICS,
    compute_atlas,
    compute_landcover,
    compute_soil,
    native_values,
)


def raster(tmp_path, name, value):
    path = tmp_path / (name + ".tif")
    data = np.full((8, 8), value, dtype="float32")
    with rasterio.open(
        path, "w", driver="GTiff", count=1, width=8, height=8, dtype="float32",
        crs="EPSG:4326", transform=from_origin(104, 22, .01, .01), nodata=-9999,
    ) as out:
        out.write(data, 1)
    return path


def test_soil_units_depth_weights_and_quantile_uncertainty(tmp_path):
    paths = {}
    for prop in SOIL_FIELDS:
        for i, depth in enumerate(DEPTHS):
            for stat in STATISTICS:
                value = {"wv0033": 350, "wv1500": 150, "bdod": 130}.get(prop, 100 + 100 * i)
                value *= {"mean": 1, "Q0.05": .5, "Q0.5": 1, "Q0.95": 1.5}[stat]
                paths[prop, depth, stat] = [raster(tmp_path, f"{prop}-{depth}-{stat}", value)]
    result = compute_soil(paths, box(104.02, 21.94, 104.06, 21.98))
    assert result["soil_clay_pct_0_30"] == pytest.approx((10 * 5 + 20 * 10 + 30 * 15) / 30)
    assert result["bulk_density_kg_dm3_0_30"] == pytest.approx(1.3)
    assert result["field_capacity_m3m3_0_30"] == pytest.approx(.35)
    assert result["wilting_point_m3m3_0_30"] == pytest.approx(.15)
    assert result["awc_m3m3_0_30"] == pytest.approx(.2)
    assert result["soil_uncertainty_ratio"] == pytest.approx(1)
    assert result["soil_coverage_fraction"] == 1


def test_partial_tile_does_not_claim_full_basin_coverage(tmp_path):
    path = raster(tmp_path, "partial", 100)
    _, coverage = native_values([path], box(104.04, 21.94, 104.12, 21.98))
    assert coverage == pytest.approx(.5)


def test_unknown_worldcover_is_not_silently_assigned(tmp_path):
    path = raster(tmp_path, "unknown", 255)
    result = compute_landcover([path], box(104.02, 21.94, 104.06, 21.98))
    assert result["forest_pct"] is None
    assert result["landcover_coverage_fraction"] == 0


def test_atlas_preserves_reference_units_and_missing_values():
    result = compute_atlas({"ele_mt_sav": 800, "slp_dg_sav": 123, "dis_m3_pmx": -9999})
    assert result["atlas_elevation_mean_m"] == 800
    assert result["atlas_terrain_slope"] == 123  # Raw Atlas units; not DEM slope degrees.
    assert result["atlas_discharge_max"] is None
