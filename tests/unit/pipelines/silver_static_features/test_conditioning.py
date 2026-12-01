"""Conditioning stays bounded, preserves data/grid, and never relabels approval."""

from hashlib import sha256

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import LineString

from flashflood_data.pipelines.silver_static_features.conditioning import condition_river_corridor


def fixture(tmp_path):
    path = tmp_path / 'dem.tif'
    values = np.full((7, 7), 100, dtype='float32')
    values[3, 3] = -9999
    with rasterio.open(path, 'w', driver='GTiff', height=7, width=7, count=1, dtype='float32',
                       crs='EPSG:32648', transform=from_origin(500000, 2300000, 30, 30), nodata=-9999) as ds:
        ds.write(values, 1)
    line = LineString([(500105, 2299790), (500105, 2300000)])
    return path, values, line


def test_lowering_tapers_from_the_guide_and_never_exceeds_the_budget(tmp_path):
    path, values, line = fixture(tmp_path)
    checksum = sha256(path.read_bytes()).hexdigest()
    target = tmp_path / 'conditioned.tif'
    report = condition_river_corridor(path, target, line, guide_crs='EPSG:32648', max_lowering_m=12, corridor_m=60)
    with rasterio.open(path) as original, rasterio.open(target) as output:
        result = output.read(1)
        assert original.transform == output.transform and original.crs == output.crs
        np.testing.assert_array_equal(original.read_masks(1), output.read_masks(1))
    assert result[2, 3] == 88  # On the river, max depth.
    assert result[2, 2] == 94  # 30 m away, half depth.
    assert result[2, 0] == 100  # Outside corridor, unchanged.
    assert result[3, 3] == -9999  # NoData never becomes an artificial channel.
    assert report['actual_max_lowering_m'] == 12
    assert np.all(result[values != -9999] <= values[values != -9999])
    assert sha256(path.read_bytes()).hexdigest() == checksum
    assert report['production_approved'] is False


def test_zero_depth_is_an_exact_numeric_control(tmp_path):
    path, values, line = fixture(tmp_path)
    target = tmp_path / 'control.tif'
    report = condition_river_corridor(path, target, line, guide_crs='EPSG:32648', max_lowering_m=0)
    with rasterio.open(target) as ds:
        np.testing.assert_array_equal(ds.read(1), values)
    assert report['modified_cell_count'] == 0


@pytest.mark.parametrize('depth,corridor', [(-1, 500), (float('nan'), 500), (12, 0), (12, float('inf'))])
def test_invalid_conditioning_budgets_fail_before_any_output(tmp_path, depth, corridor):
    path, _, line = fixture(tmp_path)
    with pytest.raises(ValueError):
        condition_river_corridor(path, tmp_path / 'invalid.tif', line, guide_crs='EPSG:32648',
                                 max_lowering_m=depth, corridor_m=corridor)
    assert not (tmp_path / 'invalid.tif').exists()


def test_cannot_overwrite_source_or_mix_guide_crs(tmp_path):
    path, _, line = fixture(tmp_path)
    with pytest.raises(FileExistsError):
        condition_river_corridor(path, path, line, guide_crs='EPSG:32648', max_lowering_m=12)
    with pytest.raises(ValueError, match='CRS'):
        condition_river_corridor(path, tmp_path / 'wrong.tif', line, guide_crs='EPSG:4326', max_lowering_m=12)
