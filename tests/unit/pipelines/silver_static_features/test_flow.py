"""Hydrology mass balance, acyclic flats and analytical concentration time."""

import numpy as np
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin
from shapely.geometry import box
from shapely.ops import transform

from flashflood_data.pipelines.silver_static_features.flow import (
    basin_flow_metrics,
    compute_flow,
    concentration_time_hours,
    flow_arrays,
)


def test_priority_flood_routes_flats_without_cycles_and_preserves_mass():
    dem = np.full((7, 7), 10.0)
    dem[3, 3] = 0  # A closed depression is conditioned to boundary spill elevation.
    valid = np.ones_like(dem, dtype=bool)
    downstream, accumulation, _, _, order, _, filled = flow_arrays(dem, valid, 30)
    assert len(order) == 49
    assert filled[3, 3] == 10
    assert sum(accumulation[(downstream < 0) & valid.ravel()]) == 49


def test_single_channel_length_slope_and_tc(tmp_path):
    # A narrow basin forces one path from elevation 60 down to 0 over 60 metres.
    path = tmp_path / "dem.tif"
    data = np.array([[60, 30, 0], [60, 30, 0]], dtype="float32")
    with rasterio.open(
        path, "w", driver="GTiff", width=3, height=2, count=1, dtype="float32",
        crs="EPSG:32648", transform=from_origin(500000, 2300000, 30, 30), nodata=-9999,
    ) as dem:
        dem.write(data, 1)
    geometry = transform(Transformer.from_crs(32648, 4326, always_xy=True).transform,
                         box(500000, 2299940, 500090, 2300000))
    result, paths = compute_flow(path, geometry, tmp_path, stream_threshold_cells=1)
    assert result["longest_flow_path_m"] == pytest.approx(60)
    assert result["main_channel_slope_m_m"] == pytest.approx(1)
    assert result["tc_hours"] is None
    assert result["kb_slow_hours"] is None
    assert "insufficient_routed_basin_coverage" in result["hydrology_reasons"]
    assert result["hydrology_coverage_fraction"] == .5  # Two outlets: explicitly incomplete.
    assert len(paths) == 2



def test_context_inflow_is_excluded_from_basin_coverage_and_longest_source():
    # Five cells flow east. Only middle two cells belong to this basin.
    downstream = np.array([1, 2, 3, 4, -1])
    elevation = np.array([[100, 90, 80, 70, 60]])
    inside = np.array([[False, False, True, True, False]])
    count, longest, source, exits = basin_flow_metrics(
        downstream, list(range(5)), elevation, inside, 30,
    )
    assert exits.tolist() == [3]
    assert count[3] == 2  # Neither of the two upstream context cells belongs to the basin.
    assert longest[3] == 30
    assert source[3] == 2


def test_kirpich_uses_channel_slope_and_returns_hours():
    assert concentration_time_hours(60, 1) == pytest.approx(.0195 * 60 ** .77 / 60)
    for slope in (0, -1, float("nan"), float("inf"), None):
        assert concentration_time_hours(60, slope) is None



def contextual_dem(tmp_path):
    path = tmp_path / "context.tif"
    rr, cc = np.indices((5, 7))
    data = (np.abs(rr - 2) * 100 + (6 - cc) * 10).astype("float32")
    with rasterio.open(
        path, "w", driver="GTiff", width=7, height=5, count=1, dtype="float32",
        crs="EPSG:32648", transform=from_origin(500000, 2300000, 30, 30), nodata=-9999,
    ) as dem:
        dem.write(data, 1)
    to_geo = Transformer.from_crs(32648, 4326, always_xy=True).transform
    geometry = transform(to_geo, box(500030, 2299910, 500120, 2299940))
    hint = to_geo(500105, 2299925)
    return path, geometry, hint


def test_context_routing_reports_only_basin_cells_and_snaps_to_reference(tmp_path):
    path, geometry, hint = contextual_dem(tmp_path)
    result, _ = compute_flow(
        path, geometry, tmp_path, stream_threshold_cells=1, outlet_hint=hint,
        snap_tolerance_m=20, require_outlet_reference=True,
    )
    assert result["hydrology_status"] == "passed"
    assert result["hydrology_coverage_fraction"] == 1
    assert result["outlet_basin_cell_count"] == 3
    assert result["outlet_context_cell_count"] > 3
    assert result["longest_flow_path_m"] == 60
    assert result["tc_hours"] == pytest.approx(concentration_time_hours(60, 1 / 3))
    assert result["outlet_snap_distance_m"] == pytest.approx(0, abs=1e-6)


def test_missing_or_distant_reference_never_publishes_tc(tmp_path):
    path, geometry, _ = contextual_dem(tmp_path)
    result, _ = compute_flow(
        path, geometry, tmp_path, stream_threshold_cells=1, require_outlet_reference=True,
    )
    assert result["hydrology_coverage_fraction"] == 1
    assert result["tc_hours"] is None
    assert "missing_outlet_reference" in result["hydrology_reasons"]
    result, _ = compute_flow(
        path, geometry, tmp_path, outlet_hint=(100, 20), snap_tolerance_m=10,
    )
    assert result["tc_hours"] is None
    assert result["hydrology_reasons"] == ["no_stream_outlet_in_tolerance"]


def test_endorheic_basins_do_not_get_boundary_outlet_or_tc(tmp_path):
    result, paths = compute_flow(tmp_path / "not-read.tif", None, tmp_path, basin_is_endorheic=True)
    assert result["hydrology_status"] == "unsupported"
    assert result["hydrology_coverage_fraction"] is None
    assert result["tc_hours"] is None
    assert paths == []


def test_reference_next_to_missing_context_dem_cannot_issue_tc(tmp_path):
    path, geometry, hint = contextual_dem(tmp_path)
    with rasterio.open(path, 'r+') as dem:
        values = dem.read(1)
        values[1, 3] = -9999  # Outside the basin, directly north of the referenced outlet.
        dem.write(values, 1)
    result, _ = compute_flow(path, geometry, tmp_path, stream_threshold_cells=1,
                             outlet_hint=hint, snap_tolerance_m=20, require_outlet_reference=True)
    assert result['hydrology_coverage_fraction'] == 1
    assert not result['outlet_at_context_edge']
    assert result['outlet_at_dem_data_edge']
    assert result['tc_hours'] is None
    assert 'outlet_at_dem_data_edge' in result['hydrology_reasons']


def test_twi_does_not_depend_on_the_numeric_nodata_sentinel(tmp_path):
    results = []
    for index, sentinel in enumerate((-9999, -32768)):
        work = tmp_path / str(index)
        work.mkdir()
        path, geometry, hint = contextual_dem(work)
        with rasterio.open(path, 'r+') as dem:
            values = dem.read(1)
            dem.nodata = sentinel
            values[1, 3] = sentinel
            dem.write(values, 1)
        result, _ = compute_flow(path, geometry, work, stream_threshold_cells=1,
                                 outlet_hint=hint, snap_tolerance_m=20, require_outlet_reference=True)
        results.append(result)
    assert results[0]['twi_mean'] is not None
    assert results[0]['twi_mean'] == pytest.approx(results[1]['twi_mean'])
    assert results[0]['twi_p90'] == pytest.approx(results[1]['twi_p90'])
