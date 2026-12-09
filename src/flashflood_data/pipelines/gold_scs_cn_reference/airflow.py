"""Manual training-period reference sets for Gold flood assessment."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.gold_scs_cn_reference.models import JOB, ReferenceRequest
from flashflood_data.pipelines.gold_scs_cn_reference.runtime import build_runtime


@dag(
    dag_id=JOB, description="Fit basin rainfall and moisture reference percentiles from Silver",
    schedule=None, start_date=datetime(2026, 1, 1, tzinfo=UTC), catchup=False,
    max_active_runs=1, is_paused_upon_creation=True, tags=["gold", "assessment", "spark", "iceberg"],
)
def basin_scs_cn_reference_dag():
    @task(retries=1)
    def plan():
        request = ReferenceRequest.model_validate(get_current_context()["dag_run"].conf or {})
        return build_runtime().plan(request)

    @task(retries=1, pool="silver_writer")
    def fit(reference_plan):
        return build_runtime().fit(reference_plan)

    @task(retries=2, pool="gold_writer", retry_exponential_backoff=True)
    def publish(reference_plan):
        return build_runtime().publish(reference_plan, get_current_context()["run_id"])

    publish(fit(plan()))


gold_basin_scs_cn_reference = basin_scs_cn_reference_dag()
