"""Immutable file landing, Bronze parsing, Silver matching, and update events."""

from datetime import UTC, datetime

from airflow.exceptions import AirflowSkipException
from airflow.sdk import Asset, dag, get_current_context, task

ROAD_STATUS_UPDATED = Asset(
    name="road_status_updated", uri="iceberg://flood_lakehouse/silver/road_status_updated",
)


@task(retries=1, retry_exponential_backoff=True, pool="source_landing_writer")
def land_status_batch() -> dict:
    from flashflood_data.pipelines.road_status_ingest.runtime import build_status_runtime

    context = get_current_context()
    config = context["dag_run"].conf or {}
    if "dashboard_report_id" in config:
        if "object_uri" in config or not config.get("road_version"):
            raise ValueError("dashboard road reports need a pinned road version and a single source")
        return build_status_runtime().land_dashboard(
            context["run_id"], report_id=config["dashboard_report_id"], checksum=config["sha256"],
            road_version=config["road_version"],
        )
    if not config.get("object_uri"):
        return {"action": "rematch"}
    return build_status_runtime().land(context["run_id"], uri=config["object_uri"], checksum=config.get("sha256"))


@task(retries=1, retry_exponential_backoff=True, pool="bronze_writer")
def parse_status_batch(landed: dict) -> dict:
    from flashflood_data.pipelines.road_status_ingest.runtime import build_status_runtime

    return {} if landed.get("action") == "rematch" else build_status_runtime().parse(landed)


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def publish_road_status(bronze: dict) -> dict:
    from flashflood_data.pipelines.road_status_ingest.runtime import build_status_runtime

    context = get_current_context()
    config = context["dag_run"].conf or {}
    return build_status_runtime().publish(
        bronze, run_id=context["run_id"], road_version=config.get("road_version"),
    )


@task(retries=1, outlets=[ROAD_STATUS_UPDATED])
def emit_road_status_updated(result: dict) -> None:
    if not result.get("emit"):
        raise AirflowSkipException("no newly audited road status match build")
    get_current_context()["outlet_events"][ROAD_STATUS_UPDATED].extra = {
        key: result[key] for key in ("road_version", "match_version", "snapshot_id", "pipeline_run_id")
    }


@dag(
    dag_id="road_status_ingest",
    description="Land immutable road status reports and match them to an audited road graph",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["road", "source", "silver", "iceberg"],
)
def road_status_ingest_dag():
    emit_road_status_updated(publish_road_status(parse_status_batch(land_status_batch())))


road_status_ingest = road_status_ingest_dag()
