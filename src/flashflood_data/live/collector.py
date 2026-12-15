"""Dispatch one due poll from the local monitoring controller."""

from datetime import UTC, datetime
from pathlib import Path

import httpx

from flashflood_data.live.monitoring import (
    finish_poll,
    mark_poll_sent,
    recover_saved_captures,
    reserve_due_poll,
)
from flashflood_data.pipelines.weather_ingest.tomorrow import (
    TomorrowHTTPError,
    TomorrowRateLimited,
    collect_minute_capture,
)


def poll_once(ledger: Path, output_dir: Path, client: httpx.Client, *, api_key: str,
              recover: bool = True) -> dict:
    if not api_key or any(char.isspace() for char in api_key):
        raise ValueError("set TOMORROW_API_KEY in .env")
    if recover:
        recover_saved_captures(ledger, output_dir)
    job = reserve_due_poll(ledger, datetime.now(UTC))
    if job is None:
        return {"status": "NO_POLL"}
    request_id = job["request_id"]
    mark_poll_sent(ledger, request_id, datetime.now(UTC))
    try:
        capture = collect_minute_capture(client, api_key=api_key, output_dir=output_dir, **job)
    except TomorrowRateLimited as exc:
        resume_at = exc.resume_at(datetime.now(UTC))
        finish_poll(ledger, request_id, pause_until=resume_at, http_status=429,
                    finished_at=datetime.now(UTC))
        return {"status": "WAITING_FOR_QUOTA", "request_id": request_id,
                "resume_at": resume_at.isoformat()}
    except (RuntimeError, OSError, ValueError) as exc:
        finish_poll(ledger, request_id, http_status=(
            exc.status_code if isinstance(exc, TomorrowHTTPError) else None
        ), finished_at=datetime.now(UTC))
        return {"status": "DEGRADED", "request_id": request_id, "error": str(exc)}
    finish_poll(ledger, request_id, raw_dir=capture, http_status=200, finished_at=datetime.now(UTC))
    return {"status": "SAVED", "request_id": request_id, "raw_dir": str(capture)}
