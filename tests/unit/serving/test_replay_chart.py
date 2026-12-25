"""Replay charts must preserve missing signals, release pins and thresholds."""

import json
from datetime import datetime
from types import SimpleNamespace

from flashflood_data.serving.replay.series import replay_basin_series


def test_chart_uses_pinned_assessment_and_never_leaks_provenance():
    stamp = "2025-07-26T19:00:00+00:00"
    timeline = {
        "run": {
            "replay_run_id": "run",
            "spatial_scope_id": "scope",
            "replay_kind": "retrospective",
            "input_snapshot_refs": [
                {"table_name": "meta.risk_release_manifest", "iceberg_snapshot_id": 10},
            ],
        },
        "slots": [
            {
                "slot_index": 0,
                "slot_time": stamp,
                "data_status": "OK",
                "release_refs": [
                    {"product_view": "CURRENT", "release_id": "r1", "target_time": stamp},
                ],
                "assessment_set_refs": ["s1"],
            },
            {
                "slot_index": 1,
                "slot_time": "2025-07-26T20:00:00+00:00",
                "data_status": "NO_DATA",
                "release_refs": [],
            },
        ],
    }

    def load_releases(ids, snapshot):
        assert ids == {"r1"} and snapshot == 10
        return {
            "r1": SimpleNamespace(
                release_id="r1",
                scope_id="scope",
                run_mode="retrospective",
                product_view="CURRENT",
                target_times=[datetime.fromisoformat(stamp)],
                assessment_set_ids=["s1"],
                available_assessment_windows=lambda target: [1, 3],
                assessment_sets=lambda target, hours: ("s-hour",) if hours == 1 else ("s1",),
                basin_version="basin-v1",
                snapshot=lambda table: 34,
            )
        }

    def query(sql, max_rows):
        assert "FOR VERSION AS OF 34" in sql
        assert "'s-hour', 1" in sql and "'s1', 3" in sql
        assert (
            "a.soil_moisture_at_event_start" in sql
            and "a.cn_base" in sql
            and "a.source_refs" in sql
        )
        assert max_rows == 3
        signals = {"runoff_mm": {"threshold": {"value_mm": 0.7}}}
        return [
            {"slot_index": 0, "window_hours": 1, "source_refs": None},
            {
                "slot_index": 0,
                "window_hours": 3,
                "cn_base": 70,
                "soil_moisture_at_event_start": 0,
                "source_refs": json.dumps({"classification": {"signals": signals}}),
            },
        ]

    repo = SimpleNamespace(replay_releases=load_releases, trino=SimpleNamespace(query=query))
    first, gap = replay_basin_series(repo, timeline, "4120068000")["slots"]
    assert gap["windows"] == [] and gap["release_id"] is None
    hourly, three_hours = first["windows"]
    assert hourly["thresholds_mm"]["runoff_mm"] is None
    assert three_hours["thresholds_mm"] == {"runoff_mm": 0.7, "excess_rainfall_mm": None}
    assert "source_refs" not in three_hours and three_hours["soil_moisture_at_event_start"] == 0
