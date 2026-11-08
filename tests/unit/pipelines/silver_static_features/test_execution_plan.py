"""Build identity includes pinned inputs, configuration and basin scope."""

from pathlib import Path

import pytest

from flashflood_data.pipelines.silver_static_features.execution_plan import (
    build_execution_plan,
)
from flashflood_data.pipelines.silver_static_features.models import BasinKey
from flashflood_data.pipelines.silver_static_features.pipeline_config import (
    load_static_feature_pipeline_config,
)
from flashflood_data.shared.spark.models import PinnedSnapshot

ROOT = Path(__file__).resolve().parents[4]
CONFIG_PATH = ROOT / "config/pipelines/silver/basin_static_features.yaml"


def test_identity_is_stable_across_input_order_and_run_id() -> None:
    config = load_static_feature_pipeline_config(CONFIG_PATH)
    snapshots = [
        PinnedSnapshot(table=table, snapshot_id=1)
        for table in config.input_tables.model_dump().values()
    ]
    basins = [
        BasinKey(basin_id="A", basin_version="v1"),
        BasinKey(basin_id="B", basin_version="v1"),
    ]

    first = build_execution_plan(
        pipeline_run_id="run-1",
        config=config,
        snapshots=snapshots,
        basins=basins,
    )
    second = build_execution_plan(
        pipeline_run_id="run-2",
        config=config,
        snapshots=list(reversed(snapshots)),
        basins=list(reversed(basins)),
    )

    assert first.build_signature == second.build_signature
    assert first.batches == second.batches
    assert first.pipeline_run_id != second.pipeline_run_id


def test_identity_changes_when_basin_scope_changes() -> None:
    config = load_static_feature_pipeline_config(CONFIG_PATH)
    snapshots = [
        PinnedSnapshot(table=table, snapshot_id=1)
        for table in config.input_tables.model_dump().values()
    ]
    basin = BasinKey(basin_id="A", basin_version="v1")

    first = build_execution_plan(
        pipeline_run_id="run-1",
        config=config,
        snapshots=snapshots,
        basins=[basin],
    )
    second = build_execution_plan(
        pipeline_run_id="run-2",
        config=config,
        snapshots=snapshots,
        basins=[basin, BasinKey(basin_id="B", basin_version="v1")],
    )

    assert first.build_signature != second.build_signature


def test_missing_input_snapshots_are_rejected() -> None:
    config = load_static_feature_pipeline_config(CONFIG_PATH)

    with pytest.raises(ValueError, match="match configured input tables"):
        build_execution_plan(
            pipeline_run_id="run-1",
            config=config,
            snapshots=[],
            basins=[],
        )

@pytest.mark.parametrize("change", ["snapshot", "config", "basin_version"])
def test_identity_changes_when_build_inputs_change(change: str) -> None:
    config = load_static_feature_pipeline_config(CONFIG_PATH)
    snapshots = [
        PinnedSnapshot(table=table, snapshot_id=1)
        for table in config.input_tables.model_dump().values()
    ]
    basins = [BasinKey(basin_id="A", basin_version="v1")]

    first = build_execution_plan(
        pipeline_run_id="run-1",
        config=config,
        snapshots=snapshots,
        basins=basins,
    )

    if change == "snapshot":
        snapshots[0] = PinnedSnapshot(
            table=snapshots[0].table,
            snapshot_id=2,
        )
    elif change == "config":
        config = config.model_copy(
            update={"transform_version": config.transform_version + "-changed"}
        )
    else:
        basins = [BasinKey(basin_id="A", basin_version="v2")]

    second = build_execution_plan(
        pipeline_run_id="run-2",
        config=config,
        snapshots=snapshots,
        basins=basins,
    )

    assert first.build_signature != second.build_signature

