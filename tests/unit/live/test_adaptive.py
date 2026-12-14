from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

from flashflood_data.live import adaptive, monitoring
from flashflood_data.pipelines.silver_weather.openweather import MonitoringPoint

NOW = datetime(2026, 12, 14, 9, tzinfo=UTC)
POINT = MonitoringPoint(
    basin_id="basin", basin_version="basin-v1", sampling_version="points-v1",
    location_id="point", latitude=21.56, longitude=103.60, weight=1,
)


def _release(target, generation):
    return {
        "release_id": f"release-{generation}", "generation": generation,
        "scope_id": "assessment-scope", "freshness_deadline": target + timedelta(hours=2),
        "basin_version": POINT.basin_version, "target_times": [target],
        "assessment_set_ids": ["assessment-set"], "as_of_time": target,
        "input_snapshot_refs": '[{"table_name":"gold.basin_flood_assessment","iceberg_snapshot_id":42}]',
    }


def _assessment(priority, *, status="OK", policy="threshold-v1"):
    return {"basin_id": "basin", "priority_level": priority, "data_status": status,
            "threshold_version": policy}


def test_priority_sessions_are_idempotent_and_keep_manual_sessions(tmp_path):
    ledger = tmp_path / "control.sqlite"
    monitoring.initialize(ledger)
    manual = monitoring.open_session(
        ledger, basin_id=POINT.basin_id, location_id=POINT.location_id, latitude=POINT.latitude,
        longitude=POINT.longitude, interval_seconds=120, duration_seconds=3600, now=NOW,
    )

    def reconcile(minute, generation, row):
        current = NOW + timedelta(minutes=minute)
        return adaptive.apply_release(
            ledger, _release(current, generation), current, [POINT], {"basin": row},
            threshold_version="threshold-v1", now=current,
        )

    assert reconcile(0, 1, _assessment("PRIORITY_REVIEW", policy="other"))["no_decision"] == 1
    assert reconcile(1, 2, _assessment("PRIORITY_REVIEW"))["opened"] == 1
    assert reconcile(1, 2, _assessment("PRIORITY_REVIEW"))["unchanged"] == 1
    assert reconcile(0, 1, _assessment("NOT_FLAGGED"))["unchanged"] == 1
    assert monitoring.reserve_due_poll(ledger, NOW + timedelta(minutes=1))["location_id"] == "point"
    assert monitoring.reserve_due_poll(ledger, NOW + timedelta(minutes=1)) is None
    assert reconcile(2, 3, _assessment("MONITOR"))["closed"] == 0
    assert reconcile(2, 4, _assessment("MONITOR"))["no_decision"] == 1
    assert reconcile(3, 5, _assessment("NOT_FLAGGED", status="STALE"))["no_decision"] == 1
    assert reconcile(4, 6, _assessment("NOT_FLAGGED"))["closed"] == 1
    assert reconcile(5, 7, _assessment("PRIORITY_REVIEW")).get("opened", 0) == 0
    sessions = monitoring.sessions(ledger, NOW + timedelta(minutes=5))
    assert [row["session_id"] for row in sessions if row["status"] != "CLOSED"] == [manual]
    assert reconcile(35, 8, _assessment("PRIORITY_REVIEW"))["opened"] == 1


def test_reconcile_reads_only_the_latest_eligible_pinned_target(tmp_path, monkeypatch):
    ledger = tmp_path / "control.sqlite"
    monitoring.initialize(ledger)
    catalog = Mock()
    manifest_scan = catalog.load_table.return_value.scan
    manifest_scan.return_value.to_arrow.return_value.to_pylist.return_value = [
        _release(NOW - timedelta(minutes=10), 5), _release(NOW, 2),
        _release(NOW + timedelta(minutes=2), 6),
    ]
    pinned = Mock()
    pinned.return_value.to_arrow.return_value.to_pylist.return_value = [_assessment("PRIORITY_REVIEW")]
    monkeypatch.setattr(adaptive, "pinned_rows", pinned)
    result = adaptive.reconcile_latest(
        catalog, ledger, [POINT], scope_id="assessment-scope", threshold_version="threshold-v1", now=NOW,
    )
    assert result["release_id"] == "release-2" and result["opened"] == 1
    assert pinned.call_args.args[1].snapshot_id == 42
    assert "PUBLISHED" in repr(manifest_scan.call_args.kwargs["row_filter"])
    assert "CURRENT" in repr(pinned.call_args.kwargs["row_filter"])
