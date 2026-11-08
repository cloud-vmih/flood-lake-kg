
"""Deterministic compute batching for Silver static features."""

from collections.abc import Sequence

from flashflood_data.pipelines.silver_static_features.models import (
    BasinKey,
    StaticFeatureBatch,
)


def plan_basin_batches(
    basins: Sequence[BasinKey],
    *,
    batch_size: int,
) -> tuple[StaticFeatureBatch, ...]:
    """Sort basin keys and partition them without silently removing duplicates."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    ordered = sorted(
        basins,
        key=lambda basin: (basin.basin_id, basin.basin_version),
    )

    keys = {(basin.basin_id, basin.basin_version) for basin in ordered}
    if len(keys) != len(ordered):
        raise ValueError("input must not contain duplicate basin keys")

    return tuple(
        StaticFeatureBatch(
            batch_id=f"batch-{index:04d}",
            basins=tuple(ordered[start:start + batch_size]),
        )
        for index, start in enumerate(range(0, len(ordered), batch_size))
    )