"""Reconcile Tomorrow.io sessions from published operational Gold releases."""

import os
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import Asset, dag, task
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

ENABLED = os.getenv("TOMORROW_ADAPTIVE_ENABLED", "false").lower() == "true"
RELEASE_PUBLISHED = Asset(
    name="impact_release_published", uri="iceberg://flood_lakehouse/gold/impact_release_published",
)


@task
def reconcile() -> dict:
    if not ENABLED:
        return {"status": "DISABLED"}
    from pydantic import TypeAdapter

    from flashflood_data.core.lakehouse import LakehouseSettings
    from flashflood_data.live.adaptive import reconcile_latest
    from flashflood_data.pipelines.silver_weather.openweather import MonitoringPoint
    from flashflood_data.storage.iceberg import load_polaris_catalog

    root = Path(os.environ["FLASHFLOOD_PROJECT_ROOT"])
    mapping = root / "config/pipelines/weather/tomorrow_sonla_pilot_points.json"
    return reconcile_latest(
        load_polaris_catalog(LakehouseSettings()),
        Path(os.environ["TOMORROW_PILOT_LEDGER"]),
        TypeAdapter(list[MonitoringPoint]).validate_json(mapping.read_bytes()),
        scope_id=os.environ["TOMORROW_ADAPTIVE_SCOPE_ID"],
        threshold_version=os.environ["TOMORROW_ADAPTIVE_THRESHOLD_VERSION"],
        now=datetime.now(UTC),
    )


@dag(
    dag_id="tomorrow_adaptive_monitoring",
    description="Reconcile automatic monitoring sessions from published Gold releases",
    schedule=AssetOrTimeSchedule(
        assets=RELEASE_PUBLISHED, timetable=CronTriggerTimetable("*/5 * * * *", timezone="UTC"),
    ) if ENABLED else None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["tomorrow", "live", "monitoring"],
)
def adaptive_monitoring_dag():
    reconcile()


tomorrow_adaptive_monitoring = adaptive_monitoring_dag()
