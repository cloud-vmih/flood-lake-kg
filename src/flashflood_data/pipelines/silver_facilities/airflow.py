"""Thin Airflow orchestration for the Silver facilities Spark application."""

import json
from datetime import UTC, datetime

from airflow.exceptions import AirflowException
from airflow.sdk import dag, task

from flashflood_data.pipelines.silver_facilities.pipeline import FacilitiesExecutionPlan
from flashflood_data.pipelines.silver_facilities.runtime import build_facilities_runtime


@task(retries=1, retry_exponential_backoff=True)
def plan_facilities_build() -> dict[str, object]:
    """Pin the three input snapshots and pass only the small plan through XCom."""
    return build_facilities_runtime().plan().to_document()


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def execute_facilities_plan(
    plan_document: dict[str, object],
    orchestrator_run_id: str,
) -> dict[str, object]:
    """Submit and audit one facilities Spark application."""
    result = build_facilities_runtime().execute(
        FacilitiesExecutionPlan.from_document(plan_document),
        orchestrator_run_id=orchestrator_run_id,
    )
    if result.get("status") not in {"succeeded", "skipped", "no_data"}:
        raise AirflowException(json.dumps(result, sort_keys=True))
    return result


@dag(
    dag_id="silver_facilities",
    description="Normalize flood-relevant OSM facilities and link them to basin versions",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 1},
    tags=["silver", "facilities", "spark", "sedona", "iceberg"],
)
def silver_facilities_dag():
    plan = plan_facilities_build()
    execute_facilities_plan(plan, "{{ run_id }}")


silver_facilities = silver_facilities_dag()
