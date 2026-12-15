import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from typer.testing import CliRunner

from flashflood_data.cli.app import app
from flashflood_data.live.collector import poll_once
from flashflood_data.live.monitoring import (
    close_session,
    initialize,
    open_session,
    poll_audit_rows,
    reserve_due_poll,
    sessions,
)

NOW = datetime(2026, 12, 13, 9, 0, tzinfo=UTC)


def _open(ledger, basin="a", location="point", now=NOW):
    return open_session(ledger, basin_id=basin, location_id=location, latitude=21.56,
                        longitude=103.60, interval_seconds=600, duration_seconds=3600, now=now)


def test_shared_point_and_close_preserve_schedule(tmp_path):
    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    first = _open(ledger)
    second = _open(ledger, basin="b")
    assert reserve_due_poll(ledger, NOW) is not None
    assert reserve_due_poll(ledger, NOW) is None
    close_session(ledger, first, NOW)
    assert reserve_due_poll(ledger, NOW + timedelta(minutes=9)) is None
    assert reserve_due_poll(ledger, NOW + timedelta(minutes=10)) is not None
    close_session(ledger, second, NOW + timedelta(minutes=11))
    assert reserve_due_poll(ledger, NOW + timedelta(minutes=20)) is None


def test_concurrent_reservations_at_hourly_limit(tmp_path):
    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    current = NOW + timedelta(minutes=5)
    for index in range(26):
        _open(ledger, location=f"point-{index}", now=NOW)
    for index in range(24):
        assert reserve_due_poll(ledger, NOW + timedelta(seconds=index)) is not None
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: reserve_due_poll(ledger, current), range(2)))
    assert sum(result is not None for result in results) == 1
    assert "WAITING_FOR_QUOTA" in {row["status"] for row in sessions(ledger, current)}


def test_quota_resumes_at_hour_boundary_for_many_active_points(tmp_path):
    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    start = NOW.replace(hour=0)
    for index in range(25):
        open_session(
            ledger, basin_id=f"basin-{index}", location_id=f"point-{index}",
            latitude=21.56, longitude=103.60, interval_seconds=60,
            duration_seconds=25 * 3600, now=start,
        )

    for hour in range(20):
        boundary = start + timedelta(hours=hour)
        for offset in range(25):
            assert reserve_due_poll(ledger, boundary + timedelta(seconds=offset)) is not None
        blocked = boundary + timedelta(minutes=5)
        assert reserve_due_poll(ledger, blocked) is None
        reset = start + timedelta(hours=hour + 1 if hour < 19 else 24)
        assert any(
            row["status"] == "WAITING_FOR_QUOTA" and row["next_poll"] == int(reset.timestamp())
            for row in sessions(ledger, blocked)
        )

    assert len(poll_audit_rows(ledger, since=start)) == 500
    assert reserve_due_poll(ledger, start + timedelta(hours=20)) is None
    assert reserve_due_poll(ledger, start + timedelta(days=1)) is not None


def test_quota_limits_concurrent_reservations_per_second(tmp_path):
    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    for index in range(6):
        _open(ledger, location=f"point-{index}")
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(lambda _: reserve_due_poll(ledger, NOW), range(6)))
    assert sum(result is not None for result in results) == 3
    assert reserve_due_poll(ledger, NOW + timedelta(seconds=1)) is not None


def test_collector_saves_capture_and_respects_429(tmp_path):
    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    now = datetime.now(UTC)
    for location in ("a", "b", "c"):
        _open(ledger, location=location, now=now)
    requests = []

    def handle(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(200, json={"data": {"timelines": []}})
        return httpx.Response(429, headers={"Retry-After": "120"})

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        saved = poll_once(ledger, tmp_path, client, api_key="test-key")
        assert saved["status"] == "SAVED"
        folder = Path(saved["raw_dir"])
        assert json.loads((folder / "response.json").read_text()) == {"data": {"timelines": []}}
        assert f'request_id={saved["request_id"]}' in (folder / "metadata.txt").read_text()
        assert poll_once(ledger, tmp_path, client, api_key="test-key")["status"] == "WAITING_FOR_QUOTA"
        assert poll_once(ledger, tmp_path, client, api_key="test-key") == {"status": "NO_POLL"}
    assert len(requests) == 2


def test_timeout_after_send_keeps_quota_and_closed_session_stops_polls(tmp_path, monkeypatch):
    from flashflood_data.live import collector

    sent_at = NOW + timedelta(minutes=1)

    class Clock:
        current = sent_at

        @classmethod
        def now(cls, tz):
            return cls.current.astimezone(tz)

    monkeypatch.setattr(collector, "datetime", Clock)
    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    session_id = _open(ledger, now=sent_at)
    for sequence in range(24):
        location = f"filler-{sequence}"
        reserved_at = NOW + timedelta(seconds=sequence)
        session = _open(ledger, location=location, now=reserved_at)
        assert reserve_due_poll(ledger, reserved_at)["location_id"] == location
        close_session(ledger, session, reserved_at)

    requests = 0

    def timeout(request):
        nonlocal requests
        requests += 1
        raise httpx.ReadTimeout("response timed out", request=request)

    with httpx.Client(transport=httpx.MockTransport(timeout)) as client:
        result = poll_once(ledger, tmp_path, client, api_key="test-key", recover=False)
        assert result["status"] == "DEGRADED"
        audit = next(row for row in poll_audit_rows(ledger, since=NOW)
                     if row["request_id"] == result["request_id"])
        assert audit["status"] == "FAILED"
        assert audit["sent_at"] == int(sent_at.timestamp()) and audit["http_status"] is None

        Clock.current = sent_at + timedelta(minutes=10)
        assert poll_once(ledger, tmp_path, client, api_key="test-key", recover=False) == {
            "status": "NO_POLL",
        }
        active = next(row for row in sessions(ledger, Clock.current) if row["session_id"] == session_id)
        assert active["status"] == "WAITING_FOR_QUOTA"
        close_session(ledger, session_id, Clock.current)
        Clock.current = NOW + timedelta(hours=1)
        assert poll_once(ledger, tmp_path, client, api_key="test-key", recover=False) == {
            "status": "NO_POLL",
        }
    assert requests == 1


def test_missing_ledger_does_not_reset_a_quota(tmp_path):
    ledger = tmp_path / "missing.sqlite"
    with pytest.raises(sqlite3.OperationalError):
        reserve_due_poll(ledger, NOW)
    assert not ledger.exists()


@pytest.mark.parametrize("from_environment", [True, False])
def test_run_polls_twice_in_one_session(tmp_path, monkeypatch, from_environment):
    from flashflood_data.cli.commands import monitoring as commands
    from flashflood_data.live import collector

    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    session = open_session(
        ledger, basin_id="4120068000", location_id="sonla-pilot-01",
        latitude=21.563180, longitude=103.602509,
        interval_seconds=120, duration_seconds=240, now=NOW,
    )
    current = NOW
    request_times = []

    class Clock:
        @staticmethod
        def now(tz):
            return current.astimezone(tz)

    def advance(seconds):
        nonlocal current
        current += timedelta(seconds=seconds)
        assert current <= NOW + timedelta(seconds=240)

    def respond(request):
        assert request.headers["apikey"] == "test-key"
        request_times.append(current)
        return httpx.Response(200, json={"data": {"timelines": []}})

    client = httpx.Client(transport=httpx.MockTransport(respond))
    monkeypatch.setattr(commands.httpx, "Client", lambda **kwargs: client)
    if from_environment:
        monkeypatch.setenv("TOMORROW_API_KEY", "test-key")
        monkeypatch.setattr(commands, "dotenv_values", lambda _: {})
    else:
        monkeypatch.delenv("TOMORROW_API_KEY", raising=False)
        monkeypatch.setattr(commands, "dotenv_values", lambda _: {"TOMORROW_API_KEY": "test-key"})
    monkeypatch.setattr(commands, "datetime", Clock)
    monkeypatch.setattr(collector, "datetime", Clock)
    monkeypatch.setattr(commands, "sleep", advance)

    result = CliRunner().invoke(app, [
        "monitor-tomorrow", "run", "--ledger", str(ledger), "--output-dir", str(tmp_path),
    ])
    assert result.exit_code == 0, result.output or repr(result.exception)
    assert request_times == [NOW, NOW + timedelta(seconds=120)]
    captures = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(captures) == 2
    assert all(Path(capture["raw_dir"], "response.json").is_file() for capture in captures)
    audit = poll_audit_rows(ledger, since=NOW)
    assert [(row["request_id"], row["status"], row["http_status"], json.loads(row["session_ids"]))
            for row in audit] == [
        (capture["request_id"], "SAVED", 200, [session]) for capture in captures
    ]
    assert sessions(ledger, current)[0]["status"] == "CLOSED"


def test_cli_operates_local_ledger(tmp_path):
    runner = CliRunner()
    ledger = str(tmp_path / "control.sqlite")
    for command in (
        ["init"],
        ["start", "--basin-id", "a", "--location-id", "point",
         "--latitude", "21.56", "--longitude", "103.60"],
        ["status"],
    ):
        result = runner.invoke(app, ["monitor-tomorrow", *command, "--ledger", ledger])
        assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)[0]["status"] == "QUEUED"


def test_collector_recovers_a_saved_response_before_polling_again(tmp_path):
    from flashflood_data.live.monitoring import captures_to_archive, ensure_outbox

    ledger = tmp_path / "control.sqlite"
    initialize(ledger)
    now = datetime.now(UTC)
    _open(ledger, now=now)
    request_id = reserve_due_poll(ledger, now)["request_id"]
    capture = tmp_path / f"tomorrow-1min.{request_id}"
    capture.mkdir()
    (capture / "response.json").write_text("{}")
    (capture / "metadata.txt").write_text(f"request_id={request_id}\n")

    def unexpected(_request):
        raise AssertionError("must not poll the provider again")

    with httpx.Client(transport=httpx.MockTransport(unexpected)) as client:
        assert poll_once(ledger, tmp_path, client, api_key="test-key") == {"status": "NO_POLL"}
    ensure_outbox(ledger)
    assert captures_to_archive(ledger)[0]["raw_dir"] == str(capture)
