from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord


def test_road_plan_changes_on_osm_or_basin_not_unrelated_meta():
    from flashflood_data.pipelines.silver_road.pipeline import INPUTS, OUTPUTS, plan_road_build

    def plan(osm=1, basin=2, meta=3, history=()):
        return plan_road_build(
            tuple(
                PinnedSnapshot(name, snapshot) for name, snapshot in zip(INPUTS, (osm, meta, basin))
            ),
            source_object_id="osm-source",
            basin_version="basin-current",
            config_hash="a" * 64,
            algorithm_version="road-algorithm",
            policy_id="road-policy-v1",
            contract_version="v1",
            history=history,
        )

    first = plan()
    assert first.action == "build"
    assert plan(meta=4).build_signature == first.build_signature
    assert plan(osm=4).build_signature != first.build_signature
    assert plan(basin=4).road_version == first.road_version
    assert type(first).from_document(first.to_document()) == first
    done = BuildRecord(first.pipeline_run_id, "succeeded", first.build_signature, OUTPUTS)
    assert plan(history=(done,)).action == "skip"
    partial = BuildRecord(first.pipeline_run_id, "succeeded", first.build_signature, OUTPUTS[:1])
    assert plan(history=(partial,)).missing_outputs == OUTPUTS[1:]


def test_replaying_published_road_does_not_reset_audit(monkeypatch):
    from unittest.mock import Mock

    from flashflood_data.pipelines.silver_road import runtime
    from flashflood_data.pipelines.silver_road.pipeline import INPUTS, OUTPUTS, plan_road_build

    plan = plan_road_build(
        tuple(PinnedSnapshot(name, index) for index, name in enumerate(INPUTS, 1)),
        source_object_id="osm-source",
        basin_version="basin-current",
        config_hash="a" * 64,
        algorithm_version="road-algorithm",
        policy_id="road-policy-v1",
        contract_version="v1",
    )
    road = runtime.RoadRuntime(None, None, None, None, None, plan.config_hash, (), None)
    monkeypatch.setattr(
        road,
        "_history",
        lambda: (BuildRecord(plan.pipeline_run_id, "succeeded", plan.build_signature, OUTPUTS),),
    )
    meta = Mock()
    monkeypatch.setattr(runtime, "MetaRecorder", meta)
    assert road.execute(plan, "publish")["status"] == "skipped"
    meta.assert_not_called()
