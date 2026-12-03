"""Trigger bounded Silver weather updates from audited Bronze commits."""

from datetime import UTC, datetime

from airflow.exceptions import AirflowSkipException
from airflow.sdk import Asset, dag, get_current_context, task
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

from flashflood_data.pipelines.silver_weather.incremental import INCREMENTAL_JOB_NAME
from flashflood_data.pipelines.silver_weather.incremental_runtime import (
    execute_incremental_change,
    plan_incremental_change,
)
from flashflood_data.pipelines.silver_weather.runtime import build_weather_silver_runtime
from flashflood_data.pipelines.weather_ingest.changes import BRONZE_ASSET_URI

_BRONZE_UPDATE = Asset(name="weather_bronze_updated", uri=BRONZE_ASSET_URI)
_SILVER_UPDATE = Asset(
    name="weather_incremental_updated",
    uri="iceberg://flood_lakehouse/silver/weather_incremental_updated",
)


@task(retries=2)
def plan_changed_windows() -> dict[str, object]:
    context = get_current_context()
    events = context.get("triggering_asset_events") or {}
    preferred = tuple(
        change_id
        for asset_events in events.values()
        for event in reversed(tuple(asset_events))
        for change_id in (event.extra or {}).get("change_ids", ())
    )
    plan = plan_incremental_change(build_weather_silver_runtime(), preferred=preferred)
    if plan is None:
        raise AirflowSkipException("No pending Bronze weather change")
    return plan


@task(retries=2, pool="silver_writer", priority_weight=100, weight_rule="absolute",
      outlets=[_SILVER_UPDATE], retry_exponential_backoff=True)
def publish_changed_windows(
    plan_document: dict[str, object], orchestrator_run_id: str,
) -> dict[str, object]:
    result = execute_incremental_change(
        build_weather_silver_runtime(), plan_document, orchestrator_run_id=orchestrator_run_id,
    )
    if result is None:
        raise AirflowSkipException("Bronze weather change was already processed")
    get_current_context()["outlet_events"][_SILVER_UPDATE].extra = result
    return result


@dag(
    dag_id=INCREMENTAL_JOB_NAME,
    schedule=AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("*/15 * * * *", timezone="UTC"),
        assets=_BRONZE_UPDATE,
    ),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "weather", "incremental", "spark", "iceberg"],
)
def silver_weather_incremental_dag():
    publish_changed_windows(plan_changed_windows(), "{{ run_id }}")


silver_weather_incremental = silver_weather_incremental_dag()
