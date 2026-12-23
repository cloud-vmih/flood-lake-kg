from datetime import UTC, datetime

from tools.smoke.pipeline_health_review import kafka_partition_status, source_status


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
