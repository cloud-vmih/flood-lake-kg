"""Manual River DAG with independently retryable Spark publication stages."""

import json
from datetime import UTC, datetime

from airflow.exceptions import AirflowException
from airflow.sdk import dag, task

from flashflood_data.pipelines.silver_river.pipeline import RiverBuildPlan
from flashflood_data.pipelines.silver_river.runtime import build_river_silver_runtime


@task(retries=1, retry_exponential_backoff=True)
def plan_river_network():
    return build_river_silver_runtime().plan_dag()


def _checked(result):
    if result.get("status") not in {"succeeded", "skipped"}:
        raise AirflowException(json.dumps(result, sort_keys=True))
    return result


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def build_river_network(plan_document, orchestrator_run_id):
    return _checked(
        build_river_silver_runtime().execute(
            RiverBuildPlan.from_document(plan_document["core"]),
            orchestrator_run_id=orchestrator_run_id,
        )
    )


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def enrich_river_osm(plan_document, orchestrator_run_id):
    return _checked(
        build_river_silver_runtime().execute_enrichment(
            plan_document, "osm", orchestrator_run_id=orchestrator_run_id
        )
    )


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def refresh_river_hydraulics(plan_document, orchestrator_run_id):
    return _checked(
        build_river_silver_runtime().execute_enrichment(
            plan_document, "hydraulics", orchestrator_run_id=orchestrator_run_id
        )
    )


@dag(
    dag_id="silver_river_network",
    description="Normalize HydroRIVERS, topology and basin overlap",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "river", "spark", "sedona", "iceberg"],
)
def silver_river_network_dag():
    plan = plan_river_network()
    core = build_river_network(plan, "{{ run_id }}")
    core >> [enrich_river_osm(plan, "{{ run_id }}"), refresh_river_hydraulics(plan, "{{ run_id }}")]


silver_river_network = silver_river_network_dag()
