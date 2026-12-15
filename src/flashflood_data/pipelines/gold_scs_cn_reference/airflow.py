"""Publish fitted or frozen reference sets for Gold flood assessment."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    JOB,
    SEASONAL_MODE,
    ReferenceRequest,
    SeasonalPublishRequest,
)
from flashflood_data.pipelines.gold_scs_cn_reference.runtime import build_runtime


@dag(
    dag_id=JOB, description="Fit Silver percentiles or publish a frozen seasonal threshold study",
    schedule=None, start_date=datetime(2026, 1, 1, tzinfo=UTC), catchup=False,
    max_active_runs=1, is_paused_upon_creation=True, tags=["gold", "assessment", "spark", "iceberg"],
)
def basin_scs_cn_reference_dag():
    @task(task_display_name="Plan SCS-CN reference inputs", retries=1)
    def plan():
        conf = get_current_context()["dag_run"].conf or {}
        model = SeasonalPublishRequest if conf.get("mode") == SEASONAL_MODE else ReferenceRequest
        request = model.model_validate(conf)
        return build_runtime().plan(request)

    @task(task_display_name="Fit percentiles or reuse frozen thresholds", retries=1, pool="silver_writer")
    def fit(reference_plan):
        return build_runtime().fit(reference_plan)

    @task(
        task_display_name="Publish Gold references and record audit",
        retries=2, pool="gold_writer", retry_exponential_backoff=True,
    )
    def publish(reference_plan):
        return build_runtime().publish(reference_plan, get_current_context()["run_id"])

    publish(fit(plan()))


gold_basin_scs_cn_reference = basin_scs_cn_reference_dag()
