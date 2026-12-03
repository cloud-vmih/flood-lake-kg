from pathlib import Path

import pytest


def test_routing_request_uses_the_selected_slot_and_checks_indices(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    from tools.replay_demo.server import ReplayService

    edge = {
        "id": "e",
        "source": "a",
        "target": "b",
        "length_m": 100.0,
        "geometry": {"type": "LineString", "coordinates": [[104, 21], [104.1, 21]]},
        "basin_ids": ["B"],
        "direction": "both",
    }
    service = ReplayService(
        {
            "road_edges": [edge],
            "slots": [
                {"assessments": [{"basin_id": "B", "level": "NOT_FLAGGED", "status": "OK"}]},
                {"assessments": [{"basin_id": "B", "level": "MONITOR", "status": "OK"}]},
                {"assessments": [{"basin_id": "B", "level": "NOT_FLAGGED", "status": "PARTIAL"}]},
            ],
        }
    )
    request = {"origin": "a", "destination": "b", "risk_lambda": 4}
    normal = service.routes({**request, "slot_index": 0})
    flagged = service.routes({**request, "slot_index": 1})
    unknown = service.routes({**request, "slot_index": 2})
    assert normal["baseline"]["length_m"] == flagged["baseline"]["length_m"] == 100
    assert normal["risk_aware"]["cost"] < flagged["risk_aware"]["cost"]
    assert unknown["status"] == "NO_DATA"
    assert b"road_edges" not in service.document
    with pytest.raises(ValueError, match="slot_index"):
        service.routes({**request, "slot_index": -1})
