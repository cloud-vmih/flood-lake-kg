"""Fine support never counts context, fills gaps, or interpolates D8 codes."""

import numpy as np
import pytest
from rasterio.transform import from_origin

from flashflood_data.pipelines.silver_static_features.native_support import (
    fine_support_budget,
    reference_reachability,
)


def fixture():
    reaches = np.array([[True, False], [True, False]])
    native_valid = np.ones((2, 2), dtype=bool)
    inside = np.ones((4, 4), dtype=bool)
    return reaches, native_valid, from_origin(500000, 2300000, 60, 60), inside, from_origin(500000, 2300000, 30, 30)


def calculate(reaches, native_valid, native_transform, inside, metric_transform, metric_valid=None):
    return fine_support_budget(reaches, native_valid, native_transform, 'EPSG:32648', inside,
                               np.ones_like(inside) if metric_valid is None else metric_valid,
                               metric_transform, 'EPSG:32648')


def test_reference_can_absorb_accounting_without_changing_the_native_graph():
    downstream = np.array([1, 2, 3, -1])
    before = downstream.copy()
    reaches = reference_reachability(downstream, [0, 1, 2, 3], np.ones((1, 4), dtype=bool), [1])
    assert reaches.tolist() == [[True, True, False, False]]
    np.testing.assert_array_equal(downstream, before)


def test_support_counts_fine_pixel_area_but_does_not_claim_fine_flow_routing():
    result = calculate(*fixture())
    assert result['native_reference_supported_cells'] == 8
    assert result['native_reference_support_fraction'] == .5
    assert result['native_supported_metric_area_m2'] == 8 * 900
    assert result['is_fine_resolution_d8_routing'] is False
    assert result['tc_approved'] is False


def test_context_pixels_have_zero_weight():
    reaches, valid, transform, inside, fine_transform = fixture()
    inside[:, 2:] = False
    result = calculate(reaches, valid, transform, inside, fine_transform)
    assert result['total_metric_basin_cells'] == 8
    assert result['native_reference_support_fraction'] == 1


def test_missing_dem_and_native_data_stay_in_denominator():
    reaches, valid, transform, inside, fine_transform = fixture()
    metric_valid = np.ones_like(inside)
    metric_valid[0, 0] = False
    valid[1, 0] = False
    result = calculate(reaches, valid, transform, inside, fine_transform, metric_valid)
    assert result['missing_dem_cells'] == 1
    assert result['missing_native_cells'] == 4
    assert result['native_reference_supported_cells'] == 3
    assert result['native_reference_support_fraction'] == 3 / 16


def test_outside_native_window_is_missing_not_an_edge_reference():
    reaches, valid, transform, inside, _fine_transform = fixture()
    result = calculate(reaches, valid, transform, inside, from_origin(0, 10000, 30, 30))
    assert result['missing_native_cells'] == 16
    assert result['native_reference_support_fraction'] == 0


def test_direction_codes_cannot_be_mapped_as_boolean_reachability():
    reaches, valid, transform, inside, fine_transform = fixture()
    with pytest.raises(ValueError, match='boolean'):
        calculate(reaches.astype('uint8'), valid, transform, inside, fine_transform)
