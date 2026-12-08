"""Airflow orchestration for the manual Silver Population build."""

import json
from dataclasses import asdict
from datetime import UTC, datetime

from airflow.exceptions import AirflowException
from airflow.sdk import dag, task

from flashflood_data.pipelines.silver_population.models import PopulationStagingResult
from flashflood_data.pipelines.silver_population.pipeline import PopulationExecutionPlan
from flashflood_data.pipelines.silver_population.runtime import build_population_runtime


@task(retries=1, retry_exponential_backoff=True)
def plan_population_build() -> dict[str, object]:
    return build_population_runtime().plan().to_document()


@task(retries=1, retry_exponential_backoff=True)
def stage_population_raster(plan_document: dict[str, object]) -> dict[str, object]:
    plan = PopulationExecutionPlan.from_document(plan_document)
    if plan.action == "skip":
        return {"uri": "", "checksum": "", "row_count": 0,
                "grid_version": "skipped", "population_version": "skipped",
                "object_id": plan.object_id, "reference_year": 0}
    return asdict(build_population_runtime().stage(plan))


@task(retries=1, retry_exponential_backoff=True, pool="source_grid_writer")
def publish_population_plan(plan_document: dict[str, object],
                            stage_document: dict[str, object],
                            orchestrator_run_id: str) -> dict[str, object]:
    result = build_population_runtime().execute(
        PopulationExecutionPlan.from_document(plan_document),
        PopulationStagingResult(**stage_document),
        orchestrator_run_id=orchestrator_run_id,
    )
    if result.get("status") not in {"succeeded", "skipped", "no_data"}:
        raise AirflowException(json.dumps(result, sort_keys=True))
    return result


@dag(
    dag_id="silver_population",
    description="Register WorldPop as versioned population values on stable grid cells",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 1},
    tags=["silver", "population", "spark", "sedona", "iceberg"],
)
def silver_population_dag():
    plan = plan_population_build()
    staged = stage_population_raster(plan)
    publish_population_plan(plan, staged, "{{ run_id }}")


silver_population = silver_population_dag()
