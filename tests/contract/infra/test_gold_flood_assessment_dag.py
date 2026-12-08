"""Check Gold assessment task and discovery contracts in Airflow."""

from pathlib import Path

import pytest


def test_gold_assessment_is_discovered_as_manual_dag():
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag
    from airflow.utils.file import might_contain_dag

    entrypoint = Path(__file__).parents[3] / "airflow/dags/gold_basin_flood_assessment.py"
    assert might_contain_dag(str(entrypoint), safe_mode=True)
    bag = DagBag(dag_folder=entrypoint, safe_mode=True)
    assert not bag.import_errors
    dag = bag.dags["gold_basin_flood_assessment"]
    assert dag.is_paused_upon_creation
    assert dag.max_active_runs == 1
    assert dag.schedule is None
    assert {task.task_id: task.upstream_task_ids for task in dag.tasks} == {
        "plan_assessment": set(),
        "stage_weather_windows": {"plan_assessment"},
        "compute_assessment": {"plan_assessment", "stage_weather_windows"},
        "publish_assessment": {"plan_assessment", "stage_weather_windows", "compute_assessment"},
    }
    publisher = dag.get_task("publish_assessment")
    assert publisher.pool == "gold_writer"
    assert [asset.uri for asset in publisher.outlets] == [
        "iceberg://flood_lakehouse/gold/flood_assessment_published"
    ]


def test_publisher_emits_audited_sets_and_can_reemit_after_retry(monkeypatch):
    pytest.importorskip("airflow.sdk")
    from types import SimpleNamespace

    from flashflood_data.pipelines.gold_basin_flood_assessment import airflow

    event, assessment = SimpleNamespace(), {"assessment_set_id": "audited-set"}
    context = {"run_id": "test-run", "outlet_events": {airflow._ASSESSMENT_PUBLISHED: event}}
    monkeypatch.setattr(airflow, "get_current_context", lambda: context)

    def publish_many(staged_plans, *, orchestrator_run_id):
        assert orchestrator_run_id == "test-run"
        assert list(staged_plans) == [(1, 2, 3), (4, 5, 6)]
        return {"status": "skipped", "sets": [assessment]}

    monkeypatch.setattr(airflow, "build_runtime", lambda: SimpleNamespace(publish_many=publish_many))
    assert airflow.publish_assessment.function([1, 4], [2, 5], [3, 6]) == {
        "status": "skipped", "sets": [assessment],
    }
    assert event.extra["sets"] == [assessment]


def test_gold_live_schedule_accepts_both_the_half_hour_timer_and_silver_asset():
    pytest.importorskip("airflow.sdk")
    from airflow.timetables.assets import AssetOrTimeSchedule

    from flashflood_data.pipelines.gold_basin_flood_assessment.airflow import assessment_schedule

    schedule = assessment_schedule(enabled=True)
    assert isinstance(schedule, AssetOrTimeSchedule)
    assert schedule.timetable.summary == "*/30 * * * *"
    assert schedule.asset_condition.uri == "iceberg://flood_lakehouse/silver/weather_incremental_updated"
