from flashflood_data.live.worker_activity import WorkerActivity, read_activity


def test_worker_distinguishes_idle_heartbeat_from_successfully_processed_data(tmp_path):
    marker = tmp_path / "worker.json"
    now = [10]
    worker = WorkerActivity(marker, clock=lambda: now[0])
    assert read_activity(marker, max_age=3, now=10)["status"] == "UNKNOWN"

    worker.tick()
    idle = read_activity(marker, max_age=3, now=11)
    assert idle["status"] == "OK"
    assert idle["last_processed_seconds_ago"] is None

    now[0] = 12
    worker.tick(processed=True)
    now[0] = 18
    worker.tick()
    latest = read_activity(marker, max_age=3, now=19)
    assert latest["status"] == "OK"
    assert latest["last_processed_seconds_ago"] == 7
    assert read_activity(marker, max_age=3, now=22)["reason_code"] == "heartbeat_stale"
