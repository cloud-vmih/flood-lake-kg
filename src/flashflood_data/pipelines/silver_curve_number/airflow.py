"""Airflow entrypoint for the manual Silver Curve Number build."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task


@task(retries=1, retry_exponential_backoff=True)
def plan_curve_number() -> dict:
    from flashflood_data.pipelines.silver_curve_number.runtime import build_runtime

    run = get_current_context()["dag_run"]
    conf = run.conf or {}
    return build_runtime().plan(
        basin_ids=conf.get("basin_ids"), basin_version=conf.get("basin_version"),
    )


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def publish_curve_number(plan: dict) -> dict:
    from flashflood_data.pipelines.silver_curve_number.runtime import build_runtime

    run = get_current_context()["dag_run"]
    return build_runtime().execute(plan, run.run_id)


@dag(
    dag_id="silver_basin_curve_number",
    description="Build L12 basin Curve Numbers from HYSOGs250m and ESA WorldCover",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "curve-number", "spark", "iceberg"],
)
def silver_basin_curve_number_dag():
    publish_curve_number(plan_curve_number())


silver_basin_curve_number = silver_basin_curve_number_dag()
