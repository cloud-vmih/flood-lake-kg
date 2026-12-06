"""Manual weather backfill that yields the shared Silver slot between months.

For live operation, use this DAG for new historical jobs. The legacy
aggregation DAG still owns its existing paused runs.
"""

from datetime import UTC, datetime

from airflow.configuration import conf as airflow_conf
from airflow.exceptions import AirflowException
from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.silver_weather.backfill import WeatherBackfill
from flashflood_data.pipelines.silver_weather.runtime import build_weather_silver_runtime


@task(retries=1, retry_exponential_backoff=True, multiple_outputs=False)
def plan_weather_backfill() -> dict[str, object]:
    context = get_current_context()
    return WeatherBackfill(build_weather_silver_runtime()).plan(
        context["dag_run"].conf or {},
        started_at=datetime.now(UTC),
        max_map_length=airflow_conf.getint("core", "max_map_length"),
    )


@task
def list_weather_backfill_months(work: dict[str, object]) -> list[str]:
    return list(work["months"])


@task(
    retries=1,
    retry_exponential_backoff=True,
    pool="silver_writer",
    priority_weight=1,
    weight_rule="absolute",
    multiple_outputs=False,
)
def prepare_weather_backfill(work: dict[str, object], orchestrator_run_id: str) -> dict[str, object]:
    return WeatherBackfill(build_weather_silver_runtime()).prepare(
        work, orchestrator_run_id=orchestrator_run_id,
    )


@task(
    retries=1,
    retry_exponential_backoff=True,
    pool="silver_writer",
    priority_weight=1,
    weight_rule="absolute",
    max_active_tis_per_dag=1,
    multiple_outputs=False,
)
def build_weather_backfill_month(
    work: dict[str, object], month: str, orchestrator_run_id: str,
) -> dict[str, object]:
    return WeatherBackfill(build_weather_silver_runtime()).run_month(
        work, month, orchestrator_run_id=orchestrator_run_id,
    )


@task(
    trigger_rule="all_done",
    retries=1,
    retry_exponential_backoff=True,
    pool="silver_writer",
    priority_weight=1,
    weight_rule="absolute",
)
def audit_weather_backfill(work, weights, month_results, orchestrator_run_id: str) -> dict[str, object]:
    if work is None:
        raise AirflowException("weather backfill could not plan a pinned snapshot")
    return WeatherBackfill(build_weather_silver_runtime()).finalize(
        work, weights, month_results or (), orchestrator_run_id=orchestrator_run_id,
    )


@dag(
    dag_id="silver_weather_backfill",
    description="Rebuild historical weather with one independent Silver writer task per month",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "weather", "backfill", "spark", "iceberg"],
)
def silver_weather_backfill_dag():
    work = plan_weather_backfill()
    month_list = list_weather_backfill_months(work)
    prepared = prepare_weather_backfill(work, "{{ run_id }}")
    months = build_weather_backfill_month.partial(
        work=work, orchestrator_run_id="{{ run_id }}",
    ).expand(month=month_list)
    prepared >> months
    audit_weather_backfill(work, prepared, months, "{{ run_id }}")


silver_weather_backfill = silver_weather_backfill_dag()
