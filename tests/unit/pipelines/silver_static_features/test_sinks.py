"""Real internal depressions remain sinks; multiple catchments keep separate identities."""

import json

import numpy as np
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin
from shapely.geometry import box
from shapely.ops import transform

from flashflood_data.pipelines.silver_static_features.flow import compute_flow, flow_arrays


def test_protected_depression_is_not_filled_and_flow_mass_is_conserved():
    rr, cc = np.indices((7, 7))
    elevation = np.hypot(rr - 3, cc - 3) * 10
    valid = np.ones_like(elevation, dtype=bool)
    downstream, acc, _, _, order, _, filled = flow_arrays(elevation, valid, 30, protected_sinks=[24])
    assert downstream[24] == -1
    assert filled[3, 3] == 0
    assert acc[24] == 49
    assert len(order) == 49
    assert acc[downstream < 0].sum() == 49


def sink_grid(tmp_path, two=False):
    rr, cc = np.indices((9, 13))
    centers = [(4, 3), (4, 9)] if two else [(4, 6)]
    elevation = np.minimum.reduce([np.hypot(rr - r, cc - c) for r, c in centers]) * 10
    path = tmp_path / "sink-dem.tif"
    with rasterio.open(
        path, "w", driver="GTiff", width=13, height=9, count=1, dtype="float64",
        crs="EPSG:32648", transform=from_origin(500000, 2300000, 30, 30), nodata=-9999,
    ) as dem:
        dem.write(elevation, 1)
    to_geo = Transformer.from_crs(32648, 4326, always_xy=True).transform
    geometry = transform(to_geo, box(500030, 2299760, 500360, 2299970))
    references = [{"reach_id": str(i), "point": list(to_geo(500000 + (c + .5) * 30, 2300000 - (r + .5) * 30))}
                  for i, (r, c) in enumerate(centers)]
    return path, geometry, references


@pytest.mark.parametrize("two", [False, True])
def test_internal_sink_components_partition_basin_without_inventing_basin_tc(tmp_path, two):
    path, geometry, references = sink_grid(tmp_path, two)
    result, artifacts = compute_flow(
        path, geometry, tmp_path, basin_is_endorheic=True, sink_references=references,
        snap_tolerance_m=20,
    )
    assert result["hydrology_status"] == "partial"
    assert result["hydrology_coverage_fraction"] == 1
    assert result["internal_sink_count"] == len(references)
    assert sum(item["basin_fraction"] for item in result["hydrology_components"]) == pytest.approx(1)
    assert all(item["surface_path_tc_proxy_hours"] > 0 for item in result["hydrology_components"])
    assert result["tc_hours"] is None
    assert result["kb_central_hours"] is None
    assert {name for name, _ in artifacts} == {"flow_direction", "flow_accumulation", "sink_catchment", "sink_components"}
    report = json.loads((tmp_path / "sink_components.json").read_text())
    assert report["internal_sink_count"] == len(references)
    with rasterio.open(tmp_path / "sink_catchment.tif") as dem:
        labels = set(np.unique(dem.read(1, masked=True).compressed()))
    assert labels == set(range(len(references)))
    if two:
        assert "multiple_independent_sinks_no_basin_tc" in result["hydrology_reasons"]
        assert "outlet_lon" not in result


def test_unresolved_sink_does_not_condition_a_dem_by_ignoring_that_sink(tmp_path):
    result, artifacts = compute_flow(
        tmp_path / "not-read.tif", None, tmp_path, basin_is_endorheic=True,
        sink_references=[{"reach_id": "one", "point": None}],
    )
    assert result["hydrology_status"] == "unsupported"
    assert result["hydrology_reasons"] == ["unresolved_internal_sink_reference"]
    assert artifacts == []


def test_multiple_terminal_reaches_at_one_source_point_are_one_physical_sink(tmp_path):
    path, geometry, references = sink_grid(tmp_path)
    shared = [{**references[0], 'reach_id': str(i)} for i in range(3)]
    result, _ = compute_flow(path, geometry, tmp_path, basin_is_endorheic=True,
                             sink_references=shared, snap_tolerance_m=20)
    assert result['terminal_reach_count'] == 3
    assert result['internal_sink_count'] == 1
    assert result['hydrology_coverage_fraction'] == 1
    assert result['hydrology_components'][0]['source_reach_ids'] == ['0', '1', '2']
    assert 'multiple_independent_sinks_no_basin_tc' not in result['hydrology_reasons']
    assert result['tc_hours'] is None


def test_distinct_source_points_snapping_to_one_dem_cell_are_still_rejected(tmp_path):
    path, geometry, references = sink_grid(tmp_path)
    to_metric = Transformer.from_crs(4326, 32648, always_xy=True).transform
    to_geo = Transformer.from_crs(32648, 4326, always_xy=True).transform
    x, y = to_metric(*references[0]['point'])
    references.append({'reach_id': 'different', 'point': list(to_geo(x + 10, y))})
    result, _ = compute_flow(path, geometry, tmp_path, basin_is_endorheic=True,
                             sink_references=references, snap_tolerance_m=20)
    assert result['hydrology_status'] == 'rejected'
    assert result['hydrology_reasons'] == ['distinct_sink_references_snap_to_same_cell']
