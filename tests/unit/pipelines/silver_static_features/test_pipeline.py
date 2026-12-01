"""Orchestration boundaries without Spark, MinIO or production data."""

from pathlib import Path

import pytest

from flashflood_data.pipelines.silver_static_features.execution_plan import (
    StaticFeatureExecutionPlan,
    build_execution_plan,
)
from flashflood_data.pipelines.silver_static_features.models import (
    BasinKey,
    StaticFeatureBatch,
)
from flashflood_data.pipelines.silver_static_features.pipeline import StaticFeaturePipeline
from flashflood_data.pipelines.silver_static_features.pipeline_config import (
    load_static_feature_pipeline_config,
)
from flashflood_data.shared.spark.models import PinnedSnapshot

ROOT = Path(__file__).resolve().parents[4]
CONFIG_PATH = ROOT / "config/pipelines/silver/basin_static_features.yaml"


class RecordingSteps:
    def __init__(self, fail_at: str | None = None) -> None:
        self.calls: list[str] = []
        self.staged: list[StaticFeatureBatch] = []
        self.published: tuple[StaticFeatureBatch, ...] = ()
        self.fail_at = fail_at
        self.plans: list[StaticFeatureExecutionPlan] = []

    def _record(self, operation: str) -> None:
        self.calls.append(operation)
        if self.fail_at == operation:
            raise RuntimeError(f"failed at {operation}")

    def stage_batch(
        self, plan: StaticFeatureExecutionPlan, batch: StaticFeatureBatch,
    ) -> None:
        self.plans.append(plan)
        self._record(f"stage:{batch.batch_id}")
        self.staged.append(batch)

    def publish(self, plan: StaticFeatureExecutionPlan) -> None:
        self.plans.append(plan)
        self._record("publish")
        self.published = plan.batches

    def audit(self, plan: StaticFeatureExecutionPlan) -> None:
        self.plans.append(plan)
        self._record("audit")

    def cleanup(self, plan: StaticFeatureExecutionPlan) -> None:
        self.plans.append(plan)
        self._record("cleanup")


def _plan(basins: list[BasinKey]) -> StaticFeatureExecutionPlan:
    config = load_static_feature_pipeline_config(CONFIG_PATH)
    return build_execution_plan(
        pipeline_run_id="test-static-run",
        config=config.model_copy(update={"batch_size": 2}),
        snapshots=[
            PinnedSnapshot(table=table, snapshot_id=1)
            for table in config.input_tables.model_dump().values()
        ],
        basins=basins,
    )


def _basins() -> list[BasinKey]:
    return [
        BasinKey(basin_id=str(index), basin_version="basin-v1")
        for index in range(3)
    ]


def test_stages_all_batches_before_publish_audit_and_cleanup() -> None:
    steps = RecordingSteps()
    basins = _basins()
    plan = _plan(basins)
    batches = StaticFeaturePipeline(steps).run(plan)

    assert steps.calls == [
        "stage:batch-0000", "stage:batch-0001", "publish", "audit", "cleanup",
    ]
    assert tuple(steps.staged) == steps.published == batches
    assert [basin for batch in batches for basin in batch.basins] == basins
    assert len(steps.plans) == len(steps.calls)
    assert all(received is plan for received in steps.plans)


def test_empty_input_does_not_publish_or_audit() -> None:
    steps = RecordingSteps()
    assert StaticFeaturePipeline(steps).run(_plan([])) == ()
    assert steps.calls == []


def test_invalid_plan_does_not_start_processing() -> None:
    steps = RecordingSteps()
    basin = _basins()[0]
    with pytest.raises(ValueError, match="duplicate basin keys"):
        plan = _plan([basin, basin])
        StaticFeaturePipeline(steps).run(plan)
    assert steps.calls == []


@pytest.mark.parametrize(
    ("fail_at", "expected_calls"),
    [
        ("stage:batch-0000", ["stage:batch-0000"]),
        ("stage:batch-0001", ["stage:batch-0000", "stage:batch-0001"]),
        ("publish", ["stage:batch-0000", "stage:batch-0001", "publish"]),
        ("audit", ["stage:batch-0000", "stage:batch-0001", "publish", "audit"]),
        (
            "cleanup",
            ["stage:batch-0000", "stage:batch-0001", "publish", "audit", "cleanup"],
        ),
    ],
)
def test_failure_propagates_and_stops_later_steps(
    fail_at: str, expected_calls: list[str],
) -> None:
    steps = RecordingSteps(fail_at=fail_at)
    with pytest.raises(RuntimeError, match="failed at"):
        StaticFeaturePipeline(steps).run(_plan(_basins()))
    assert steps.calls == expected_calls
