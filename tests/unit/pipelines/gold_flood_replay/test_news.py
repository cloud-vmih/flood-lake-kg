from datetime import UTC, datetime, timedelta

from flashflood_data.pipelines.gold_flood_replay.discovery import replay_window, select_candidates


def test_only_current_accepted_unpublished_events_within_a_bounded_window():
    start = datetime(2025, 7, 26, 19, 20, tzinfo=UTC)
    event = {
        "flood_event_id": "abc",
        "event_revision": 2,
        "is_current": True,
        "review_status": "accepted",
        "quality_status": "passed",
        "time_precision": "range",
        "start_time": start,
        "end_time": start + timedelta(hours=2),
    }
    assert replay_window(event) == (
        start.replace(minute=0),
        start.replace(minute=0) + timedelta(hours=3),
    )
    events = [
        event,
        dict(event, is_current=False),
        dict(event, review_status="needs_review"),
        dict(event, time_precision="unknown"),
        dict(event, end_time=start + timedelta(days=7)),
        dict(event, time_precision="exact", end_time=None),
        dict(event, quality_status="failed"),
    ]
    assert select_candidates(events, {("abc", 1)}) == [event]
    assert not select_candidates(events, {("abc", 2)})


def test_no_silver_yet_is_not_a_replay_failure(monkeypatch):
    from types import SimpleNamespace

    from flashflood_data.pipelines.gold_flood_replay import discovery

    def no_release(*args):
        raise discovery.NoAuditedBuildError("first run")

    monkeypatch.setattr(discovery, "latest_audited_build", no_release)
    assert discovery.discover(SimpleNamespace(catalog=None)) == []


def test_discovery_needs_every_hour_on_one_graph_and_validated_releases(monkeypatch):
    import json
    from types import SimpleNamespace
    from unittest.mock import Mock

    from flashflood_data.pipelines.gold_flood_replay import discovery

    first = datetime(2025, 7, 26, 19, tzinfo=UTC)
    event = {
        "flood_event_id": "a",
        "event_revision": 1,
        "is_current": True,
        "review_status": "accepted",
        "quality_status": "passed",
        "time_precision": "range",
        "start_time": first,
        "end_time": first + timedelta(hours=2),
    }
    refs = [
        {"table_name": name, "iceberg_snapshot_id": i}
        for i, name in enumerate(
            ("silver.observed_flood_event", "silver.event_basin", "silver.event_evidence"), 1
        )
    ]
    monkeypatch.setattr(
        discovery,
        "latest_audited_build",
        lambda *args: (
            "ok",
            {},
            {("silver.observed_flood_event", "output"): SimpleNamespace(snapshot_id=1)},
        ),
    )
    runtime = Mock()
    releases = []

    def table(name):
        rows = {discovery._EVENT: [event], discovery.RUN: [], discovery.RELEASE: releases}
        t = Mock()
        t.scan.return_value.to_arrow.return_value.to_pylist.return_value = rows[name]
        return t

    runtime.catalog.load_table.side_effect = table
    release = dict.fromkeys(discovery._CONTEXT, "v1")
    release.update(
        release_id="r1",
        generation=1,
        published_at=first,
        target_times=[first],
        input_snapshot_refs=json.dumps(refs),
        output_snapshot_refs="[]",
    )
    releases.append(release)
    assert discovery.discover(runtime) == []
    releases.append(
        dict(
            release, release_id="r2", target_times=[first + timedelta(hours=1)], graph_version="v2"
        )
    )
    assert discovery.discover(runtime) == []
    releases[1]["graph_version"] = "v1"
    runtime.plan.side_effect = ValueError("missing audit")
    assert discovery.discover(runtime) == []
    runtime.plan.side_effect = None
    [request] = discovery.discover(runtime)
    assert request["release_ids"] == ["r1", "r2"] and not request["fill_missing"]
