"""Native reference directions preserve sinks and require independent endpoint linkage."""

import numpy as np
import pytest

from flashflood_data.pipelines.silver_static_features.reference_flow import (
    native_d8_graph,
    verify_terminal_endpoints,
)


def test_native_codes_are_not_recomputed_from_elevation_and_nodata_is_not_a_sink():
    codes = np.array([[1, 1, 0], [255, 64, 64]], dtype='uint8')
    downstream, order, valid = native_d8_graph(codes)
    assert downstream.tolist() == [1, 2, -1, -1, 1, 2]
    assert len(order) == 5
    assert not valid[1, 0]
    assert verify_terminal_endpoints(codes, downstream, [0, 2]) == 2
    assert verify_terminal_endpoints(codes, downstream, [2, 0]) == 2
    assert verify_terminal_endpoints(codes, downstream, [3, 2]) is None


def test_two_zero_endpoints_or_unconnected_other_endpoint_remain_ambiguous():
    codes = np.array([[0, 255, 0], [64, 255, 64]], dtype='uint8')
    downstream, _, _ = native_d8_graph(codes)
    assert verify_terminal_endpoints(codes, downstream, [0, 2]) is None
    assert verify_terminal_endpoints(codes, downstream, [0, 5]) is None


def test_cropped_edge_is_not_a_zero_coded_reference_sink():
    codes = np.array([[1, 1]], dtype='uint8')
    downstream, _, _ = native_d8_graph(codes)
    assert downstream.tolist() == [1, -1]
    assert verify_terminal_endpoints(codes, downstream, [0, 1]) is None


@pytest.mark.parametrize('codes', [np.array([[1, 16]]), np.array([[3, 0]])])
def test_cycle_or_invalid_code_is_rejected(codes):
    with pytest.raises(ValueError):
        native_d8_graph(codes)
