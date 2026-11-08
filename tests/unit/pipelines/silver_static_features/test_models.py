"""Validation tests for static feature basin identities and batches."""

import pytest
from pydantic import ValidationError

from flashflood_data.pipelines.silver_static_features.models import (
    BasinKey,
    StaticFeatureBatch,
)


def test_batch_preserves_basin_identity() -> None:
    basin = BasinKey(basin_id="123", basin_version="basin-v1")
    batch = StaticFeatureBatch(batch_id="batch-0000", basins=(basin,))

    assert batch.basins[0].basin_id == "123"
    assert batch.basins[0].basin_version == "basin-v1"


@pytest.mark.parametrize("field", ["basin_id", "basin_version"])
def test_blank_basin_identity_is_rejected(field: str) -> None:
    values = {"basin_id": "123", "basin_version": "basin-v1"}
    values[field] = "   "

    with pytest.raises(ValidationError):
        BasinKey.model_validate(values)


def test_empty_batch_is_rejected() -> None:
    with pytest.raises(ValidationError):
        StaticFeatureBatch(batch_id="batch-0000", basins=())


def test_duplicate_basin_in_batch_is_rejected() -> None:
    basin = BasinKey(basin_id="123", basin_version="basin-v1")

    with pytest.raises(ValidationError, match="duplicate basin keys"):
        StaticFeatureBatch(batch_id="batch-0000", basins=(basin, basin))