from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest

from flashflood_data.pipelines.gold_impact import accessibility, worker
from flashflood_data.serving.routing.graph import Road
from tests.unit.pipelines.gold_impact.test_accessibility import _point


def test_busy_retry_only_for_explicit_rejection(monkeypatch):
    calls = []
    replies = [
        httpx.Response(503, json={"error": "worker_busy"}),
        httpx.Response(200, json={"ok": True}),
        httpx.Response(503, json={"error": "other"}),
    ]

    def respond(request):
        calls.append(request.content)
        return replies.pop(0)

    client = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(respond), **kw)
    )
    monkeypatch.setattr(worker, "sleep", lambda delay: None)
    assert worker.run_remote("compute", {"plan": "a"}) == {"ok": True}
    assert len(calls) == 2 and calls[0] == calls[1]
    with pytest.raises(RuntimeError, match="other"):
        worker.run_remote("commit", {})
    assert len(calls) == 3


def test_network_reused_but_current_closure_and_cost_recomputed():
    roads = [Road("bridge", "a", "b", 100, 20, 20)]
    points = [
        _point("v", "settlement", "bridge", 0),
        _point("clinic", "facility", "bridge", 1, destination_group="healthcare"),
    ]
    cache = accessibility.RoutingCache()
    prepared = cache.get(
        ("v1",), lambda: accessibility.prepare_network(roads, points, ("healthcare",))
    )
    assert cache.get(("v1",), lambda: pytest.fail("rebuilt")) is prepared
    impact = SimpleNamespace(
        closed_arcs=set(), avoid_arcs=set(), unknown_arcs=set(), multipliers={}
    )
    args = {
        "release_id": "r",
        "target_time": datetime.now(UTC),
        "vehicle_profile_id": "car",
        "roads": roads,
        "access_rows": points,
        "destination_groups": ("healthcare",),
        "comparison_metric": "travel_time_s",
        "access_build_version": "v1",
        "input_snapshots": {},
        "impact": impact,
    }
    for closed in [False, True, False]:
        impact.closed_arcs = {("bridge", "forward")} if closed else set()
        result = accessibility.build_accessibility(**args, prepared=prepared)
        assert result == accessibility.build_accessibility(**args)
        assert result[0]["access_status"] == ("POTENTIAL_LOSS_OF_ACCESS" if closed else "REACHABLE")
    assert len(prepared.baselines) == 1
    assert cache.get(("v2",), lambda: "new") == "new"
