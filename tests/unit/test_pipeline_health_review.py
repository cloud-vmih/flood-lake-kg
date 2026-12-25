from datetime import UTC, datetime

from tools.smoke.pipeline_health_review import _progress, kafka_partition_status, source_status
from tools.smoke.stack_operations import operations_state, sustained_failures


def test_kafka_lag_does_not_hide_missing_or_expired_offsets():
    assert kafka_partition_status(20, 35, 30) == {
        "status": "measured", "lag": 5, "retained_messages": 15,
    }
    assert kafka_partition_status(20, 35, None)["status"] == "uncommitted"
    assert kafka_partition_status(20, 35, 19)["status"] == "offset_out_of_range"
    assert kafka_partition_status(20, 35, 36)["status"] == "offset_out_of_range"


def test_needs_distinguish_provider_error_and_missing_silver():
    now = datetime(2026, 12, 23, 12, tzinfo=UTC)
    windows = [{"source_id": "gsmap", "product": "gauge_now", "variable": "precipitation",
                "bronze_window_end": now, "silver_window_end": None, "silver_rows": 0, "silver_valid_rows": 0}]
    attempts = [{"source_id": "pdir_now", "latest_error": now.timestamp()-30,
                 "latest_success": now.timestamp()-60}]

    assert [(item["source_id"], item["code"]) for item in source_status(windows, attempts, now)] == [
        ("gsmap", "bronze_without_silver_in_period"),
        ("pdir_now", "source_error_after_last_success"),
    ]

    windows[0].update(silver_window_end=now, silver_rows=179, silver_valid_rows=0)
    attempts[0]["latest_success"] = now.timestamp()
    assert [item["code"] for item in source_status(windows, attempts, now)] == ["silver_contains_no_valid_values"]

    windows[0]["silver_valid_rows"] = 179
    assert source_status(windows, attempts, now) == []


def test_operations_distinguishes_disabled_simulation_from_missing_dependencies():
    containers = [
        {"Service": "simulation-api", "State": "running", "Health": "unhealthy", "ID": "sim-api"},
        {"Service": "simulation-redis", "State": "exited", "Health": "", "ID": "sim-db"},
    ]
    configured = operations_state(
        containers, simulation=True, simulation_gold=False, grid=False, tomorrow=False,
    )
    assert configured["simulation-api"] == {"status": "DEGRADED", "reason_code": "container_unhealthy"}
    assert configured["simulation-redis"] == {"status": "DOWN", "reason_code": "container_exited"}
    assert configured["simulation-dispatch"] == {"status": "DISABLED", "reason_code": "feature_disabled"}
    disabled = operations_state(
        containers, simulation=False, simulation_gold=False, grid=False, tomorrow=False,
    )
    assert disabled["simulation-api"]["reason_code"] == "running_while_disabled"
    assert disabled["simulation-redis"]["status"] == "DISABLED"


def test_alert_requires_same_fault_in_consecutive_reports():
    states = {
        "archive": {"status": "DEGRADED", "reason_code": "heartbeat_stale"},
        "redis": {"status": "DOWN", "reason_code": "container_exited"},
        "pilot": {"status": "DISABLED", "reason_code": "feature_disabled"},
    }
    previous = {**states, "redis": {"status": "DOWN", "reason_code": "container_missing"}}
    assert sustained_failures(states, previous) == [
        {"component": "archive", "status": "DEGRADED", "reason_code": "heartbeat_stale"},
    ]


def test_silver_progress_counts_only_enabled_products_and_preserves_missing_sources():
    class Reader:
        def query(self, query, *, max_rows):
            assert "('gsmap', 'gauge_now_v8')" in query
            assert "('pdir_now', 'pdir_now_hourly')" in query
            assert max_rows == 2
            return [{
                "source_id": "gsmap", "source_product": "gauge_now_v8",
                "latest_valid_time_epoch": 1800000000, "latest_available_at_epoch": 1800000030,
            }]

    result = _progress(Reader(), ("gsmap_now", "pdir_now"), datetime.fromtimestamp(1800000100, UTC))
    assert result["status"] == "DEGRADED"
    measured, missing = result["sources"]
    assert measured["data_availability_age_seconds"] == 70
    assert missing["status"] == "NO_DATA"
