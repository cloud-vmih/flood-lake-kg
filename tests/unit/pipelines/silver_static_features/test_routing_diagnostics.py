"""Accounting includes missing DEM, preserves context weights, and never reroutes."""

import numpy as np
import pytest

from flashflood_data.pipelines.silver_static_features.routing_diagnostics import routing_budget


def test_budget_partitions_references_other_exits_and_missing_dem_without_context_weight():
    # Context 0 flows through basin cell 1 into reference 2; basin 3 exits at 4.
    downstream = np.array([1, 2, -1, 4, -1, -1])
    inside = np.array([[False, True, True, True, True, True]])
    valid = np.array([[True, True, True, True, True, False]])
    result = routing_budget(downstream, [0, 1, 2, 3, 4], inside, valid, [2])
    assert result['total_basin_cell_count'] == 5
    assert result['reference_cell_count'] == 2
    assert result['other_terminal_cell_count'] == 2
    assert result['missing_dem_cell_count'] == 1
    assert result['conservation_passed']
    assert sum(item['basin_fraction'] for item in result['partitions']) == .8


def test_interior_reference_absorbs_accounting_without_changing_downstream():
    downstream = np.array([1, 2, 3, -1])
    before = downstream.copy()
    inside = np.ones((1, 4), dtype=bool)
    result = routing_budget(downstream, [0, 1, 2, 3], inside, inside, [1])
    assert result['reference_cell_count'] == 2
    assert result['other_terminal_cell_count'] == 2
    np.testing.assert_array_equal(downstream, before)


def test_two_references_form_disjoint_contributions():
    downstream = np.array([1, -1, 3, -1])
    inside = np.ones((1, 4), dtype=bool)
    result = routing_budget(downstream, [0, 1, 2, 3], inside, inside, [1, 3])
    assert result['reference_cell_count'] == 4
    assert result['other_terminal_cell_count'] == 0
    assert len(result['partitions']) == 2


def test_incomplete_order_cannot_look_like_a_conserved_routing_result():
    inside = np.ones((1, 2), dtype=bool)
    with pytest.raises(ValueError, match='unresolved'):
        routing_budget(np.array([1, -1]), [0], inside, inside, [])
