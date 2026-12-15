"""Reuse or fill audited Gold releases and publish a historical timeline."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.gold_flood_replay import fill
from flashflood_data.pipelines.gold_flood_replay.models import JOB, ReplayRequest
from flashflood_data.pipelines.gold_flood_replay.runtime import build_runtime


@task(retries=1)
def plan_replay() -> dict:
    run = get_current_context()["dag_run"]
    return fill.prepare(ReplayRequest.model_validate(run.conf or {}), cutoff=run.run_after)


@task(retries=1, pool="silver_writer", retry_exponential_backoff=True)
def stage_missing_weather(plan: dict) -> list[dict]:
    if not plan["assessments"]:
        return []
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
        STAGE_WEATHER,
        build_runtime,
    )

    runtime = build_runtime()
    return [runtime.stage(item, STAGE_WEATHER) for item in plan["assessments"]]


@task(retries=1, pool="silver_writer", retry_exponential_backoff=True)
def compute_missing_assessments(plan: dict, weather: list[dict]) -> list[dict]:
    if not weather:
        return []
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
        STAGE_COMPUTE,
        build_runtime,
    )

    runtime = build_runtime()
    return [
        runtime.stage(item, STAGE_COMPUTE, previous=receipt)
        for item, receipt in zip(plan["assessments"], weather, strict=True)
    ]


@task(retries=2, pool="gold_writer", retry_exponential_backoff=True)
def publish_missing_assessments(plan: dict, weather: list[dict], computed: list[dict]) -> dict:
    if not computed:
        return {"sets": []}
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime

    result = build_runtime().publish_many(
        zip(plan["assessments"], weather, computed, strict=True),
        orchestrator_run_id=get_current_context()["run_id"], require_complete_3h=True,
    )
    return {**result, "impact_cutoff": datetime.now(UTC).isoformat()}


@task(retries=2, retry_exponential_backoff=True)
def compute_missing_impacts(plan: dict, published: dict) -> list[dict]:
    sets = [*plan.get("existing_assessment_sets", ()), *published["sets"]]
    if not sets:
        return []
    return fill.compute_impacts(
        plan, sets, cutoff=datetime.fromisoformat(published.get("impact_cutoff") or plan["impact_cutoff"]),
    )


@task(retries=2, pool="gold_writer", retry_exponential_backoff=True)
def resolve_timeline(plan: dict, computed: list[dict]) -> dict:
    from flashflood_data.pipelines.gold_impact.worker import run_remote

    run_id = get_current_context()["run_id"]
    releases = []
    for result in computed:
        receipt = run_remote("commit", {"result": result, "run_id": run_id})
        releases.append(run_remote("publish", {"result": receipt}))
    return fill.finalize(plan, releases)


@task(retries=2, pool="gold_writer")
def materialize_slots(plan: dict) -> int:
    return build_runtime().materialize_slots(plan)


@task(retries=2, pool="gold_writer")
def publish_replay(plan: dict, slot_snapshot_id: int) -> dict:
    return build_runtime().publish(plan, slot_snapshot_id, get_current_context()["run_id"])


@dag(
    dag_id=JOB,
    description="Publish a replay timeline and optionally compute missing audited releases",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["gold", "replay", "iceberg"],
)
def historical_replay():
    plan = plan_replay()
    weather = stage_missing_weather(plan)
    computed = compute_missing_assessments(plan, weather)
    assessments = publish_missing_assessments(plan, weather, computed)
    resolved = resolve_timeline(plan, compute_missing_impacts(plan, assessments))
    publish_replay(resolved, materialize_slots(resolved))


gold_flood_replay = historical_replay()
