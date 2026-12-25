import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.gold_basin_flood_assessment import runtime as assessment_runtime
from flashflood_data.pipelines.gold_flood_replay import fill
from flashflood_data.pipelines.gold_flood_replay.fill import missing_ranges
from flashflood_data.pipelines.gold_flood_replay.models import ReplayRequest, replay_slots
from flashflood_data.pipelines.gold_flood_replay.runtime import (
    ReplayRuntime,
    check_rainfall_sources,
)


def test_replay_builds_hourly_slots_with_explicit_gaps():
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1,
        timeline_start="2025-07-27T01:00:00+07:00", timeline_end="2025-07-27T04:00:00+07:00",
        warmup_start="2025-07-25T00:00:00Z", release_ids=("risk-release-abc",),
    )
    target = datetime(2025, 7, 26, 19, tzinfo=UTC)
    rows = replay_slots(request, {target: {
        "release_id": "risk-release-abc", "assessment_set_ids": ["assessment-3h"],
    }})
    assert [row["slot_time"].hour for row in rows] == [18, 19, 20]
    assert [row["data_status"] for row in rows] == ["NO_DATA", "OK", "NO_DATA"]
    assert rows[0]["release_refs"] == rows[2]["release_refs"] == []
    assert rows[1]["release_refs"][0]["release_id"] == "risk-release-abc"


def test_replay_rejects_a_release_at_the_exclusive_end():
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1,
        timeline_start="2025-07-26T18:00:00Z", timeline_end="2025-07-26T20:00:00Z",
        warmup_start="2025-07-25T00:00:00Z", release_ids=("risk-release-abc",),
    )
    with pytest.raises(ValueError, match="outside the replay timeline"):
        replay_slots(request, {request.timeline_end: {"release_id": "risk-release-abc"}})


def test_replay_requires_automatic_fill_to_upgrade_assessment_windows():
    with pytest.raises(ValueError, match="assessment window upgrades require automatic replay fill"):
        ReplayRequest(
            flood_event_id="event-1", event_revision=1, timeline_start="2025-07-26T18:00:00Z",
            timeline_end="2025-07-26T20:00:00Z", warmup_start="2025-07-25T00:00:00Z",
            release_ids=("legacy",), upgrade_assessment_windows=True,
        )


def test_automatic_fill_groups_adjacent_hours_and_marks_assessed_gaps():
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1,
        timeline_start="2025-07-26T18:00:00Z", timeline_end="2025-07-26T22:00:00Z",
        warmup_start="2025-07-19T18:00:00Z", release_ids=("risk-release-abc",), fill_missing=True,
    )
    first, existing, third, fourth = request.targets
    assert missing_ranges(request.targets, {existing}) == [(first, existing), (third, request.timeline_end)]
    rows = replay_slots(request, {
        existing: {"release_id": "risk-release-abc", "assessment_set_ids": ["assessment-3h"]},
    }, assessed_gaps={first, fourth})
    assert [row["reason_codes"] for row in rows] == [
        ["INSUFFICIENT_ASSESSMENT_INPUT"], [], ["NO_PUBLISHED_RELEASE"], ["INSUFFICIENT_ASSESSMENT_INPUT"],
    ]


def test_discovery_reuses_newest_compatible_release_and_keeps_the_seed(monkeypatch):
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1,
        timeline_start="2025-07-26T18:00:00Z", timeline_end="2025-07-26T20:00:00Z",
        warmup_start="2025-07-25T00:00:00Z", release_ids=("seed",), fill_missing=True,
    )
    stamp, seeded = request.targets
    scope = {
        "scope_id": "scope", "basin_version": "basin-v1", "graph_version": "graph-v1",
        "road_version": "road-v1", "routing_policy_id": "routing-policy",
        "routing_profile_version": "profile-v1", "access_build_version": "access-v1",
    }
    versions = ("config", "threshold", "cn-v1")
    seed = {"exposure_context": scope, "impact_policy_id": "policy",
            "assessment_context": versions, "targets": [seeded]}
    candidates = [
        {"release_id": key, "generation": n, "published_at": stamp, "target_times": [target],
         "input_snapshot_refs": "[]", "output_snapshot_refs": "[]"}
        for key, n, target in [
            ("another-seed", 5, seeded), ("wrong-cn", 4, stamp),
            ("unaudited", 3, stamp), ("newest", 2, stamp), ("older", 1, stamp),
        ]
    ]
    scan = SimpleNamespace(to_arrow=lambda: SimpleNamespace(to_pylist=lambda: candidates))
    manifest = SimpleNamespace(scan=lambda **_: scan)
    runtime = ReplayRuntime(None)
    monkeypatch.setattr(runtime, "_snapshot", lambda _: (manifest, 123))
    monkeypatch.setattr(runtime, "_audited", lambda ids, _: {
        key: {"quality_result_json": '{"policy_id":"policy"}'} for key in ids if key != "unaudited"
    })
    monkeypatch.setattr(runtime, "_assessment_context", lambda row, *_, **__: (
        ("config", "threshold", "cn-v2") if row["release_id"] == "wrong-cn" else versions
    ))
    assert runtime.compatible_releases(request, seed=seed, cutoff=stamp) == {stamp: "newest"}


def test_upgrade_reuses_a_complete_release_at_the_legacy_seed_hour(monkeypatch):
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1, timeline_start="2025-07-26T18:00:00Z",
        timeline_end="2025-07-26T20:00:00Z", warmup_start="2025-07-25T00:00:00Z",
        release_ids=("legacy",), fill_missing=True, upgrade_assessment_windows=True,
    )
    first, second = request.targets
    scope = dict.fromkeys(("scope_id", "basin_version", "graph_version", "road_version", "routing_policy_id",
                           "routing_profile_version", "access_build_version"), "version")
    seed = {"targets": [first], "complete_window_targets": [], "exposure_context": scope,
            "impact_policy_id": "policy", "assessment_context": ("config", "threshold", "cn")}

    def release(key, target, generation, windows):
        return {
            "release_id": key, "target_times": [target], "generation": generation, "published_at": first,
            "input_snapshot_refs": "[]", "output_snapshot_refs": "[]",
            "assessment_window_refs": json.dumps([
                {"target_time": target.isoformat(), "window_hours": hours} for hours in windows
            ]),
        }

    rows = [
        release("newer-but-incomplete", first, 9, [1, 3]),
        release("upgrade", first, 8, [1, 3, 6]),
        release("still-needs-fill", second, 2, [3]),
    ]
    manifest = SimpleNamespace(scan=lambda **_: SimpleNamespace(
        to_arrow=lambda: SimpleNamespace(to_pylist=lambda: rows),
    ))
    runtime = ReplayRuntime(None)
    monkeypatch.setattr(runtime, "_snapshot", lambda _: (manifest, 123))
    monkeypatch.setattr(runtime, "_audited", lambda ids, _: {
        key: {"quality_result_json": '{"policy_id":"policy"}'} for key in ids
    })
    monkeypatch.setattr(runtime, "_assessment_context", lambda *_, **__: seed["assessment_context"])
    assert runtime.compatible_releases(request, seed=seed, cutoff=first) == {first: "upgrade"}


def test_upgrade_plans_the_legacy_hour_and_keeps_the_complete_hour(monkeypatch):
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1, timeline_start="2025-07-26T18:00:00Z",
        timeline_end="2025-07-26T20:00:00Z", warmup_start="2025-07-25T00:00:00Z",
        release_ids=("legacy", "complete"), fill_missing=True, upgrade_assessment_windows=True,
    )
    first, second = request.targets
    context = {"scope_id": "scope", "basin_version": "basin", "graph_version": "graph",
               "routing_policy_id": "routing"}
    seed = {
        "targets": [first, second], "complete_window_targets": [second], "exposure_context": context,
        "impact_policy_id": "policy", "assessment_context": ("config", "threshold", "cn"),
        "reference_set_id": "ref", "threshold_ref": {"version": "threshold"},
    }
    runtime = SimpleNamespace(plan=lambda _: {"slots": []}, seed=lambda *_: seed,
                              compatible_releases=lambda *_, **__: {})
    monkeypatch.setattr(fill, "build_runtime", lambda: runtime)
    monkeypatch.setattr(fill, "load_impact_config", lambda _: SimpleNamespace(routing_policy_id="routing"))
    plans = []

    def plan_assessment(item, *, replay_weather):
        assert replay_weather
        plans.append(item)
        return {"is_full_scope": True, "scope_id": "scope", "configuration_id": "config",
                "classification_threshold_ref": {"version": "threshold"}, "pins": {fill.WEATHER: 123}}

    monkeypatch.setattr(assessment_runtime, "build_runtime", lambda: SimpleNamespace(plan=plan_assessment))
    prepared = fill.prepare(request, cutoff=request.timeline_end)
    assert len(plans) == len(prepared["assessments"]) == 1
    assert plans[0].targets == (first,)
    assert plans[0].reference_set_id == "ref"
    assert prepared["weather_snapshot_id"] == 123


def test_replay_checks_rainfall_intervals_and_warmup_provenance():
    era5 = {"source_id": "era5_land", "source_product": "reanalysis-era5-land"}
    standard = {"source_id": "gsmap", "source_product": "gauge_standard_v8"}
    pdir = {"source_id": "pdir_now", "source_product": "pdir_now_hourly"}
    now = {"source_id": "gsmap", "source_product": "gauge_now_v8"}
    allowed = {"hours": [{"rainfall": era5}, {"rainfall": standard}], "storm_warmup": [era5]}
    check_rainfall_sources(allowed, rainfall_available=True)
    with pytest.raises(ValueError, match="GSMaP Standard or ERA5-Land"):
        check_rainfall_sources({**allowed, "storm_warmup": [pdir]}, rainfall_available=True)
    with pytest.raises(ValueError, match="GSMaP Standard or ERA5-Land"):
        check_rainfall_sources({"hours": [{"rainfall": now}]}, rainfall_available=True)
    with pytest.raises(ValueError, match="without interval provenance"):
        check_rainfall_sources({}, rainfall_available=True)


def test_replay_replaces_impact_releases_by_hour_without_staging_weather(monkeypatch):
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1,
        timeline_start="2025-07-26T18:00:00Z", timeline_end="2025-07-26T20:00:00Z",
        warmup_start="2025-07-25T00:00:00Z", release_ids=("old-1", "old-2"), fill_missing=True,
    )
    plan = {
        "request": request.model_dump(mode="json"),
        "assessments": [],
        "replay": {"slots": [
            {"slot_time": target.isoformat(), "release_refs": '[{"release_id":"old-' + str(i) + '"}]'}
            for i, target in enumerate(request.targets, start=1)
        ]},
    }
    loads = []

    def plan_final(selected, **kwargs):
        loads.append((selected.release_ids, kwargs))
        return {"ready": True}

    monkeypatch.setattr(fill, "build_runtime", lambda: SimpleNamespace(plan=plan_final))
    result = fill.finalize(plan, [
        {"release_id": "new-1", "target_times": [request.targets[0].isoformat()]},
        {"release_id": "new-2", "target_times": [request.targets[1].isoformat()]},
    ])
    assert result == {"ready": True}
    assert loads == [(("new-1", "new-2"), {"assessed_gaps": set(), "weather_snapshot_id": None})]


def test_replay_upgrade_reports_incomplete_legacy_hours_as_gaps(monkeypatch):
    request = ReplayRequest(
        flood_event_id="event-1", event_revision=1, timeline_start="2025-07-26T18:00:00Z",
        timeline_end="2025-07-26T20:00:00Z", warmup_start="2025-07-25T00:00:00Z",
        release_ids=("legacy",), fill_missing=True, upgrade_assessment_windows=True,
    )
    first, second = request.targets
    plan = {
        "request": request.model_dump(mode="json"),
        "assessments": [{"request": {
            "start": first.isoformat(), "end": request.timeline_end.isoformat(),
            "as_of_time": request.timeline_end.isoformat(),
        }}],
        "replay": {"slots": [{"slot_time": first.isoformat(), "release_refs": '[{"release_id":"legacy"}]'}]},
    }
    with pytest.raises(ValueError, match="no complete release"):
        fill.finalize(plan, [])
    loads = []
    monkeypatch.setattr(fill, "build_runtime", lambda: SimpleNamespace(
        plan=lambda selected, **kwargs: loads.append((selected.release_ids, kwargs)),
    ))
    fill.finalize(plan, [{"release_id": "upgraded", "target_times": [second.isoformat()]}])
    assert loads == [(("upgraded",), {"assessed_gaps": {first}, "weather_snapshot_id": None,
                                    "require_all_windows": True})]
