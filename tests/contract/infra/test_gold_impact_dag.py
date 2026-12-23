from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest


def test_gold_impact_has_separate_publication_gates(monkeypatch):
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag

    monkeypatch.delenv("LIVE_PDIR_GOLD_ENABLED", raising=False)
    entrypoint = Path(__file__).parents[3] / "airflow/dags/gold_impact_and_publish.py"
    bag = DagBag(dag_folder=entrypoint, safe_mode=True)
    assert not bag.import_errors
    dag = bag.dags["gold_impact_and_publish"]
    assert dag.schedule is None
    assert dag.max_active_runs == 1
    assert {task.task_id: task.upstream_task_ids for task in dag.tasks} == {
        "plan_impact": set(), "query_kg_and_compute": {"plan_impact"},
        "commit_impacts": {"query_kg_and_compute"}, "publish_release": {"commit_impacts"},
        "publish_simulation_release": {"commit_impacts"},
    }
    assert dag.get_task("commit_impacts").pool == "gold_writer"
    published = dag.get_task("publish_release")
    assert published.pool == "gold_writer"
    simulation = dag.get_task("publish_simulation_release")
    assert simulation.pool == "gold_writer" and not simulation.outlets
    assert published.outlets[0].uri == "iceberg://flood_lakehouse/gold/impact_release_published"


@pytest.mark.parametrize(
    ("periodic_enabled", "pdir_event", "include_changed_target"),
    [(True, False, True), (False, True, True), (False, False, False)],
)
def test_live_impact_rechecks_changed_target_and_latest_after_road_report(
    monkeypatch, periodic_enabled, pdir_event, include_changed_target,
):
    pytest.importorskip("airflow.sdk")
    from contextlib import nullcontext

    from flashflood_data.pipelines.gold_impact import airflow, runtime

    target = datetime(2026, 12, 7, 9, tzinfo=UTC)
    graph_version = "graph-pdir" if pdir_event else None
    assessment_set_id = "assessment-set-pdir" if pdir_event else None
    current = {
        "run_mode": "operational", "is_full_scope": True,
        "target_time": target.isoformat(), "window_hours": 3,
    }
    if pdir_event:
        current.update(graph_version=graph_version, assessment_set_id=assessment_set_id)
    road_update = SimpleNamespace(extra={"road_version": "road-v1"})
    assessment_update = SimpleNamespace(extra={"sets": [
        current,
        {**current, "target_time": "2026-12-07T08:00Z", "window_hours": 6},
        {**current, "target_time": "2020-01-01T01:00Z", "run_mode": "retrospective"},
    ]})
    context = {
        "dag_run": SimpleNamespace(run_type="asset_triggered"),
        "triggering_asset_events": {
            airflow.ROAD_STATUS_UPDATED.uri: [road_update],
            airflow.ASSESSMENT_UPDATED.uri: [assessment_update],
        },
    }
    requested = []

    def plan(request, skip_published):
        assert skip_published
        requested.append((request.target_time, request.assessment_set_id, request.graph_version))
        return {"release_id": "same-release"}

    monkeypatch.setattr(airflow, "_CONFIG", airflow._CONFIG.model_copy(
        update={"enable_operational_schedule": periodic_enabled},
    ))
    monkeypatch.setattr(airflow, "get_current_context", lambda: context)
    monkeypatch.setattr(runtime, "impact_runtime", lambda: nullcontext(SimpleNamespace(plan=plan)))
    assert airflow.plan_impact.function() == [{"release_id": "same-release"}]
    expected = [(None, None, None)]
    if include_changed_target:
        expected.insert(0, (target, assessment_set_id, graph_version))
    assert requested == expected


def test_manual_assessment_task_has_no_outlets_and_live_schedule_is_preserved(monkeypatch):
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag

    monkeypatch.setenv("LIVE_PDIR_GOLD_ENABLED", "true")
    entrypoint = Path(__file__).parents[3] / "airflow/dags/gold_live_assessment.py"
    bag = DagBag(dag_folder=entrypoint, safe_mode=True)
    assert not bag.import_errors
    dag = bag.dags["gold_live_assessment"]
    assert dag.schedule
    assert dag.get_task("publish").outlets
    simulate = dag.get_task("publish_selected_frame")
    assert simulate.pool == "gold_writer" and not simulate.outlets
