"""Archive retained Tomorrow.io Kafka receipts into Bronze and Meta."""

import os
from datetime import UTC, datetime
from pathlib import Path

from airflow.sdk import dag, get_current_context, task
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.silver_tomorrow.runtime import publish_basin_forecast
from flashflood_data.pipelines.silver_weather.openweather import MonitoringPoint
from flashflood_data.pipelines.tomorrow_archive.runtime import (
    JOB,
    ArchiveBatchRequest,
    ArchiveRequest,
    run_archive,
    run_archive_batch,
)
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore

ARCHIVE_ENABLED = os.getenv("TOMORROW_ARCHIVE_ENABLED", "false").lower() == "true"


class PilotSilverRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    as_of: AwareDatetime
    valid_start: AwareDatetime
    valid_end: AwareDatetime
    min_coverage: float = Field(default=1, gt=0, le=1)


def pilot_silver_request(config, namespace):
    if "pilot_silver" not in config:
        return None
    if not namespace or config.get("scope_id", "sonla-pilot") != "sonla-pilot":
        raise ValueError("pilot_silver requires sonla-pilot and a smoke namespace")
    return PilotSilverRequest.model_validate(config["pilot_silver"])


@task(retries=1, retry_exponential_backoff=True)
def archive_forecast() -> dict:
    context = get_current_context()
    config = dict(context["dag_run"].conf or {})
    pilot_silver_request(config, config.get("smoke_namespace"))
    config.pop("pilot_silver", None)
    if not config and context["dag_run"].run_type == "scheduled":
        namespace = os.getenv("TOMORROW_ARCHIVE_SMOKE_NAMESPACE")
        if namespace:
            config = {"mode": "batch", "smoke_namespace": namespace}
    if not config or config.get("mode") == "batch":
        return run_archive_batch(ArchiveBatchRequest.model_validate(config), context["run_id"])
    request = ArchiveRequest.model_validate(config)
    return run_archive(request, context["run_id"])


@task(retries=1, retry_exponential_backoff=True)
def publish_pilot_silver() -> dict:
    config = get_current_context()["dag_run"].conf or {}
    namespace = config.get("smoke_namespace")
    request = pilot_silver_request(config, namespace)
    if request is None:
        return {"status": "disabled"}
    root = Path(os.environ["FLASHFLOOD_PROJECT_ROOT"])
    mapping = root / "config/pipelines/weather/tomorrow_sonla_pilot_points.json"
    points = TypeAdapter(list[MonitoringPoint]).validate_json(mapping.read_bytes())
    store = IcebergTableStore(load_polaris_catalog(LakehouseSettings()))
    return publish_basin_forecast(store, points, namespace=namespace, **request.model_dump())


@dag(
    dag_id=JOB,
    description="Archive an existing Tomorrow.io receipt to Bronze and Meta",
    schedule="*/5 * * * *" if ARCHIVE_ENABLED else None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["tomorrow", "live", "bronze", "iceberg"],
)
def tomorrow_forecast_archive_dag():
    archive_forecast() >> publish_pilot_silver()


tomorrow_forecast_archive = tomorrow_forecast_archive_dag()
