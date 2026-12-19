"""Publish the current Live PDIR revision or an isolated manual simulation frame."""

import json
import os
from datetime import UTC, datetime

from airflow.sdk import Asset, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.timetables.trigger import CronTriggerTimetable

_ASSET = Asset(
    name="flood_assessment_published", uri="iceberg://flood_lakehouse/gold/flood_assessment_published",
)


@dag(
    dag_id="gold_live_assessment",
    schedule=(CronTriggerTimetable("*/5 * * 6-9 *", timezone="Asia/Ho_Chi_Minh")
              if os.getenv("LIVE_PDIR_GOLD_ENABLED") == "true" else None),
    start_date=datetime(2026, 6, 1, tzinfo=UTC), catchup=False, max_active_runs=1,
    is_paused_upon_creation=True, tags=["gold", "live", "experimental", "pdir"],
)
def live_assessment():
    @task(pool="gold_writer", retries=2, outlets=[_ASSET])
    def publish():
        from redis import Redis

        from flashflood_data.live.gold_reference import load_gold_reference
        from flashflood_data.live.grid_cache import trial_key
        from flashflood_data.live.threshold_policy import read_reference
        from flashflood_data.pipelines.gold_basin_flood_assessment.live_pdir import publish_current
        from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime
        from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import manual_frame
        from flashflood_data.pipelines.gold_scs_cn_reference.models import VIETNAM

        run = get_current_context()["dag_run"]
        if manual_frame(run.run_type, run.conf):
            raise AirflowSkipException("Simulation does not emit a Live assessment asset")
        set_id = os.getenv("LIVE_PDIR_REFERENCE_SET_ID")
        if os.getenv("LIVE_PDIR_GOLD_ENABLED") != "true" or not set_id:
            raise AirflowSkipException("Explicit PDIR Gold publication and a reference_set_id are required")
        runtime = build_runtime()
        approved = read_reference(runtime.root)
        if datetime.now(VIETNAM).month not in approved["months"]:
            raise AirflowSkipException("Current time is outside the PDIR reference season")
        with Redis.from_url(os.getenv("LIVE_REDIS_URL", "redis://redis:6379/0"), socket_timeout=3) as redis:
            payload = redis.get(trial_key(approved["scope_id"]))
        if not payload:
            raise AirflowSkipException("No fresh Live PDIR revision is cached")
        document = json.loads(payload)
        if document.get("reference_set_id") != set_id or not document.get("graph_version"):
            raise AirflowSkipException("Waiting for the configured PDIR reference and READY graph")
        if not any(row["rainfall_excess_policy"]["policy_data_status"] != "NO_DATA"
                   for row in document["basins"].values()):
            raise AirflowSkipException("PDIR revision has no usable basin signals")
        reference = load_gold_reference(runtime, approved, set_id)
        context = get_current_context()
        result = publish_current(runtime, document, reference, context["run_id"])
        # Allow the retry of an interrupted task to recover the asset event.
        if result["status"] == "skipped" and context["ti"].try_number == 1:
            raise AirflowSkipException("The same PDIR assessment revision is already audited")
        context["outlet_events"][_ASSET].extra = {"sets": result["sets"]}
        return result

    @task(pool="gold_writer", retries=2)
    def publish_selected_frame():
        from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime
        from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import (
            manual_frame,
            publish_simulation,
            simulation_redis,
        )

        context = get_current_context()
        run = context["dag_run"]
        request = manual_frame(run.run_type, run.conf)
        if request is None:
            raise AirflowSkipException("No simulation frame requested")
        with simulation_redis() as redis:
            return publish_simulation(build_runtime(), redis, request, context["run_id"])

    publish()
    publish_selected_frame()


gold_live_assessment = live_assessment()
