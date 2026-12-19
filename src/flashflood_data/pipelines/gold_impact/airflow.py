"""Plan, compute and publish immutable Gold Impact releases."""

import os
from datetime import UTC, datetime

from airflow.sdk import Asset, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_impact.models import (
    JOB,
    ImpactRequest,
    SimulationImpactRequest,
    load_impact_config,
)

ASSESSMENT_UPDATED = Asset(
    name="flood_assessment_published", uri="iceberg://flood_lakehouse/gold/flood_assessment_published",
)
ROAD_STATUS_UPDATED = Asset(
    name="road_status_updated", uri="iceberg://flood_lakehouse/silver/road_status_updated",
)
GRAPH_UPDATED = Asset(name="kg_graph_updated", uri="neo4j://flood_lakehouse/kg/graph_updated")
RELEASE_PUBLISHED = Asset(
    name="impact_release_published", uri="iceberg://flood_lakehouse/gold/impact_release_published",
)
_CONFIG = load_impact_config(ProjectPaths.discover().root)


def impact_schedule(config):
    if config.enable_operational_schedule:
        return AssetOrTimeSchedule(
            timetable=CronTriggerTimetable(f"*/{config.reconcile_minutes} * * * *", timezone="UTC"),
            assets=ASSESSMENT_UPDATED | ROAD_STATUS_UPDATED | GRAPH_UPDATED,
        )
    return ASSESSMENT_UPDATED if os.getenv("LIVE_PDIR_GOLD_ENABLED") == "true" else None


def _simulation_request(run):
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import manual_frame

    return manual_frame(run.run_type, getattr(run, "conf", None), request_type=SimulationImpactRequest)


@task(retries=2, retry_exponential_backoff=True)
def plan_impact():
    from flashflood_data.pipelines.gold_impact.runtime import impact_runtime

    context = get_current_context()
    run = context["dag_run"]
    manual = run.run_type == "manual"
    if simulation := _simulation_request(run):
        from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import (
            simulation_redis,
        )
        from flashflood_data.pipelines.gold_impact.simulation import verify_assessment

        with simulation_redis() as redis:
            verify_assessment(redis, simulation)
        requests = [simulation]
    elif manual:
        requests = [ImpactRequest.model_validate(run.conf or {})]
    else:
        events = context.get("triggering_asset_events") or {}
        sets = [
            item for entries in events.values() for event in entries for item in (event.extra or {}).get("sets", ())
            if item.get("run_mode") == "operational" and item.get("simulation_id") is None
            and item.get("is_full_scope")
            and item.get("window_hours", 3) == 3
            and (_CONFIG.enable_operational_schedule or item.get("graph_version"))
        ]
        # Reconcile the most recent event per target and keep PDIR's exact graph and basin set.
        changed = {item["target_time"]: item for item in sets}
        as_of = datetime.now(UTC)
        requests = [ImpactRequest(
            target_time=target, as_of_time=as_of,
            **({"assessment_set_id": item["assessment_set_id"], "graph_version": item["graph_version"]}
               if item.get("graph_version") else {}),
        ) for target, item in sorted(changed.items())]
        # Timer and graph/road events also reconcile the latest target and evidence expiry.
        event_uris = {getattr(asset, "uri", asset) for asset in events}
        if not events or event_uris & {ROAD_STATUS_UPDATED.uri, GRAPH_UPDATED.uri}:
            requests.append(ImpactRequest(as_of_time=as_of))
    with impact_runtime() as runtime:
        planned = {}
        for request in requests:
            if plan := runtime.plan(request, skip_published=not manual):
                planned.setdefault(plan["release_id"], plan)
    if not planned:
        raise AirflowSkipException("No eligible assessment and graph with changed impact facts")
    return list(planned.values())


@task(retries=1, retry_exponential_backoff=True)
def query_kg_and_compute(plans):
    from flashflood_data.pipelines.gold_impact.worker import run_remote

    return [run_remote("compute", {"plan": plan}) for plan in plans]


@task(retries=2, retry_exponential_backoff=True, pool="gold_writer")
def commit_impacts(computed):
    from flashflood_data.pipelines.gold_impact.worker import run_remote

    run_id = get_current_context()["run_id"]
    return [run_remote("commit", {"result": result, "run_id": run_id}) for result in computed]


@task(retries=2, retry_exponential_backoff=True, pool="gold_writer", outlets=[RELEASE_PUBLISHED])
def publish_release(committed):
    from flashflood_data.pipelines.gold_impact.worker import run_remote

    if _simulation_request(get_current_context()["dag_run"]):
        raise AirflowSkipException("Simulation does not emit a Live release asset")
    published = [run_remote("publish", {"result": result}) for result in committed]
    if any(item["run_mode"] not in {"operational", "retrospective"}
           or item.get("simulation_id") is not None for item in published):
        raise ValueError("Simulation cannot emit an operational asset")
    releases = [{key: release[key] for key in (
        "release_id", "scope_id", "target_times", "generation", "published_at",
    )} for release in published]
    get_current_context()["outlet_events"][RELEASE_PUBLISHED].extra = {"releases": releases}
    return {"releases": releases}


@task(retries=2, retry_exponential_backoff=True, pool="gold_writer")
def publish_simulation_release(committed):
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import simulation_redis
    from flashflood_data.pipelines.gold_impact.simulation import record_release, verify_assessment
    from flashflood_data.pipelines.gold_impact.worker import run_remote

    request = _simulation_request(get_current_context()["dag_run"])
    if request is None:
        raise AirflowSkipException("No simulation release requested")
    result, = committed
    with simulation_redis() as redis:
        verify_assessment(redis, request)
        release = run_remote("publish", {"result": result})
        return record_release(redis, request, release)


@dag(
    dag_id=JOB,
    description="Publish KG-backed multi-basin impacts and road accessibility",
    schedule=impact_schedule(_CONFIG),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["gold", "impact", "kg", "iceberg"],
)
def gold_impact_dag():
    committed = commit_impacts(query_kg_and_compute(plan_impact()))
    publish_release(committed)
    publish_simulation_release(committed)


gold_impact_and_publish = gold_impact_dag()
