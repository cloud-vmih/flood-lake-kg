"""Diagnostic comparisons must count the reference before a context terminal."""
import runpy
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[4]
roots = runpy.run_path(str(ROOT / 'tools/smoke/static_routing_switch_review.py'))['roots']


def test_interior_reference_absorbs_comparison_without_modifying_graph():
    downstream = np.array([1, 2, 3, -1])
    before = downstream.copy()
    actual = roots(downstream, [0, 1, 2, 3], [1])
    np.testing.assert_array_equal(actual, [1, 1, 3, 3])
    np.testing.assert_array_equal(downstream, before)


def test_independent_sinks_and_unvisited_nodata_remain_separate():
    downstream = np.array([1, -1, 3, -1, -1])
    actual = roots(downstream, [0, 1, 2, 3], [1])
    np.testing.assert_array_equal(actual, [1, 1, 3, 3, -1])
