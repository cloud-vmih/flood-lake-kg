"""Synchronous stage/publish/audit orchestration bound by StaticFeatureRuntime."""

from typing import Protocol

from flashflood_data.pipelines.silver_static_features.execution_plan import (
    StaticFeatureExecutionPlan,
)
from flashflood_data.pipelines.silver_static_features.models import StaticFeatureBatch


class StaticFeatureBuildSteps(Protocol):
    """Run-scoped adapters must raise on failure and finalize audit before cleanup.

    The runtime binds these operations to pinned input snapshots and a
    unique run/build identity. Batch IDs alone are not unique staging paths.
    """

    def stage_batch(
        self, plan: StaticFeatureExecutionPlan, batch: StaticFeatureBatch,
    ) -> None:
        """Compute/stage one batch without committing a Silver table."""
        ...

    def publish(self, plan: StaticFeatureExecutionPlan) -> None:
        """Assemble staged results, enforce DQ and publish required outputs."""
        ...

    def audit(self, plan: StaticFeatureExecutionPlan) -> None:
        """Persist required output references, quality and lineage."""
        ...

    def cleanup(self, plan: StaticFeatureExecutionPlan) -> None:
        """Remove only this build's staging after successful publication/audit."""
        ...


class StaticFeaturePipeline:
    """Coordinate runtime operations in publication and audit order."""

    def __init__(
        self,
        steps: StaticFeatureBuildSteps,
    ) -> None:
        self.steps = steps

    def run(self, plan: StaticFeatureExecutionPlan) -> tuple[StaticFeatureBatch, ...]:
        """Execute a prepared plan without resolving inputs or repartitioning it."""
        batches = plan.batches
        if not batches:
            return ()

        for batch in batches:
            self.steps.stage_batch(plan, batch)

        self.steps.publish(plan)
        self.steps.audit(plan)
        self.steps.cleanup(plan)
        return batches
