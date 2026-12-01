"""Tests for deterministic basin batching."""

import pytest

from flashflood_data.pipelines.silver_static_features.models import BasinKey
from flashflood_data.pipelines.silver_static_features.planner import (
    plan_basin_batches,
)


def _basin(identifier: str) -> BasinKey:
    return BasinKey(basin_id=identifier, basin_version="basin-v1")


def test_batches_are_stable_when_input_order_changes() -> None:
    basins = [_basin("3"), _basin("1"), _basin("2")]

    first = plan_basin_batches(basins, batch_size=2)
    second = plan_basin_batches(list(reversed(basins)), batch_size=2)

    assert first == second
    assert [batch.batch_id for batch in first] == [
        "batch-0000",
        "batch-0001",
    ]
    assert [
        [basin.basin_id for basin in batch.basins]
        for batch in first
    ] == [["1", "2"], ["3"]]


def test_empty_input_creates_no_batches() -> None:
    assert plan_basin_batches([], batch_size=2) == ()


@pytest.mark.parametrize("batch_size", [0, -1])
def test_invalid_batch_size_is_rejected(batch_size: int) -> None:
    with pytest.raises(ValueError, match="must be positive"):
        plan_basin_batches([_basin("1")], batch_size=batch_size)


def test_duplicate_keys_across_batches_are_rejected() -> None:
    basin = _basin("1")

    with pytest.raises(ValueError, match="duplicate basin keys"):
        plan_basin_batches([basin, basin], batch_size=1)