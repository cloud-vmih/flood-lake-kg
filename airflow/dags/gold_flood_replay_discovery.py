"""Publish reviewed events only when all existing retrospective releases are ready."""

import pendulum
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="gold_flood_replay_discovery",
    schedule="35 9 * * *",
    start_date=pendulum.datetime(2026, 12, 18, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["gold", "flood", "replay"],
)
def discovery():
    @task(retries=1)
    def find_ready_events():
        from flashflood_data.pipelines.gold_flood_replay.discovery import discover
        from flashflood_data.pipelines.gold_flood_replay.runtime import build_runtime

        return discover(build_runtime())

    @task(pool="gold_writer", retries=1)
    def publish_ready_replay(request):
        from flashflood_data.pipelines.gold_flood_replay.models import ReplayRequest
        from flashflood_data.pipelines.gold_flood_replay.runtime import build_runtime

        runtime = build_runtime()
        plan = runtime.plan(ReplayRequest.model_validate(request))
        return runtime.publish(
            plan, runtime.materialize_slots(plan), get_current_context()["run_id"]
        )

    publish_ready_replay.expand(request=find_ready_events())


gold_flood_replay_discovery = discovery()
