"""Orchestrate an audited build of the Son La settlement catalog."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.silver_settlements.runtime import SettlementPlan, build_runtime


@task
def plan_settlements():
    return build_runtime().plan().to_document()


@task(pool="silver_writer", retries=1)
def publish_settlements(plan):
    return build_runtime().publish(
        SettlementPlan.from_document(plan),
        orchestrator_run_id=get_current_context()["run_id"],
    )


@dag(
    dag_id="silver_settlements",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "osm", "geonames"],
)
def settlements_dag():
    publish_settlements(plan_settlements())


silver_settlements = settlements_dag()
