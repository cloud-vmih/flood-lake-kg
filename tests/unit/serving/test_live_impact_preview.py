import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from flashflood_data.live.grid_cache import trial_key
from flashflood_data.serving.access import SCOPE
from flashflood_data.serving.routing import live_preview
from flashflood_data.shared.simulation_preview import LivePreviewRequest


@pytest.fixture
def frame():
    now = datetime.now(UTC)
    target = now.replace(minute=0, second=0, microsecond=0)
    return {
        "scope_id": SCOPE, "publication": "PROVISIONAL", "revision": "a" * 64,
        "graph_version": "graph-1", "basin_version": "basin-v1",
        "target_time": target.isoformat(), "as_of_time": now.isoformat(),
    }


class Cache:
    def __init__(self, frame):
        self.data = {trial_key(SCOPE): json.dumps(frame)}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, payload, *, nx, pxat):
        assert nx and pxat > datetime.now(UTC).timestamp() * 1000
        if key in self.data:
            return False
        self.data[key] = payload
        return True


def pinned_route(frame):
    return LivePreviewRequest(
        scope_id=SCOPE, revision=frame["revision"], graph_version=frame["graph_version"],
        query={"action": "compare", "target_time": frame["target_time"], "origin": "A", "destination": "B"},
    )


def test_live_impact_uses_the_same_graph_rows_and_road_snapshot_for_routing(frame, monkeypatch):
    db = Cache(frame)
    graph = {"graph_version": frame["graph_version"], "road_version": "roads-v1"}
    pins = {"silver.dim_basin": 18}
    assessed = SimpleNamespace(
        rows=[{"basin_id": "11", "priority_level": "MONITOR", "data_status": "OK"},
              {"basin_id": "12", "priority_level": "PRIORITY_REVIEW", "data_status": "OK"}],
        set_id="assessment-set-1",
    )
    road_facts = [["car", "r1", "forward", "closure-1"]]
    runtime = SimpleNamespace(inputs=SimpleNamespace(_road_evidence=Mock(return_value=(24, "m1", road_facts, []))))
    monkeypatch.setattr(live_preview, "_inputs", lambda *args: (graph, pins, assessed))
    exposure = {"11": {"facility_count": 2}, "12": {"facility_count": 3}}
    calculate = Mock(return_value=exposure)
    monkeypatch.setattr(live_preview, "basin_preview_summary", calculate)
    evaluate = Mock(return_value={"origin": "A", "destination": "B"})
    monkeypatch.setattr(live_preview, "evaluate", evaluate)

    summary = live_preview._response(None, db, runtime, LivePreviewRequest(scope_id=SCOPE), frame, "ref-1")
    request = pinned_route(frame)
    result = live_preview._response(None, db, runtime, request, frame, "ref-1")

    assert summary["basins"] == exposure
    assert "road_evidence" not in summary
    assert result["preview_id"] == summary["preview_id"] == request.preview_id
    assert result["graph_version"] == summary["graph_version"]
    assert result["target_time"] == summary["target_time"]
    assert result["origin"] == "A" and result["destination"] == "B"
    calculate.assert_called_once_with(runtime, frame, graph, pins, assessed.rows)
    runtime.inputs._road_evidence.assert_called_once()
    evaluate.assert_called_once_with(
        None, runtime, request, frame, exposure, prepared=(graph, pins, assessed.rows),
        road_evidence=[24, "m1", road_facts],
    )


def test_live_route_rejects_replaced_graph_revision_and_expired_target(frame):
    db = Cache(frame)
    request = pinned_route(frame)
    now = datetime.now(UTC)
    assert live_preview._current(db, request, now) == frame
    for changes in ({"graph_version": "graph-2"}, {"revision": "b" * 64},
                    {"target_time": (now - timedelta(hours=3)).isoformat()}):
        db.data[trial_key(SCOPE)] = json.dumps({**frame, **changes})
        with pytest.raises(live_preview.LivePreviewChanged):
            live_preview._current(db, request, now)


def test_live_drops_a_route_if_assessment_changes_during_computation(frame, monkeypatch):
    db = Cache(frame)
    assessed = SimpleNamespace(set_id="assessment-set-1", rows=[])
    monkeypatch.setattr(live_preview, "_inputs", lambda *args: (
        {"graph_version": frame["graph_version"]}, {}, assessed,
    ))
    monkeypatch.setattr(live_preview, "_summary", lambda *args: {
        **frame, "assessment_set_id": assessed.set_id, "basins": {}, "road_evidence": [],
        "preview_id": "live-preview-" + frame["revision"], "result_stage": "PROVISIONAL",
        "expires_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
    })

    def evaluate(*args, **kwargs):
        db.data[trial_key(SCOPE)] = json.dumps({**frame, "revision": "b" * 64})
        return {"origin": "A", "destination": "B"}

    monkeypatch.setattr(live_preview, "evaluate", evaluate)
    with pytest.raises(live_preview.LivePreviewChanged):
        live_preview._response(None, db, None, pinned_route(frame), frame, "ref-1")
