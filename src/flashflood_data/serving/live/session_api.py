"""Opt-in controls for the configured Tomorrow.io pilot point."""

import asyncio
import os
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from secrets import compare_digest
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException

from flashflood_data.live import monitoring

router = APIRouter(prefix="/api/v1/live")
SCOPE = "sonla-pilot"
BASIN = "4120068000"
LOCATION = "sonla-pilot-01"
Auth = Annotated[str | None, Header(alias="Authorization")]


def _get_ledger(authorization: str | None) -> Path:
    token = os.getenv("LIVE_MONITOR_OPERATOR_TOKEN")
    ledger = os.getenv("LIVE_MONITOR_LEDGER")
    if not token or not ledger:
        raise HTTPException(503, "Pilot session controls disabled")
    supplied = authorization or ""
    if not compare_digest(supplied.encode(), f"Bearer {token}".encode()):
        raise HTTPException(403, "Pilot operator token required")
    return Path(ledger)


@router.get("/session-controls")
def controls():
    enabled = bool(os.getenv("LIVE_MONITOR_OPERATOR_TOKEN") and os.getenv("LIVE_MONITOR_LEDGER"))
    return {"enabled": enabled, "scope_id": SCOPE, "location_id": LOCATION}


@router.get("/sessions")
async def list_sessions(authorization: Auth = None):
    ledger = _get_ledger(authorization)
    try:
        rows = await asyncio.to_thread(monitoring.sessions, ledger, datetime.now(UTC))
    except sqlite3.Error as exc:
        raise HTTPException(503, "Pilot ledger unavailable") from exc
    return {"sessions": [
        {**row, "next_poll": datetime.fromtimestamp(row["next_poll"], UTC).isoformat(),
         "expires_at": datetime.fromtimestamp(row["expires_at"], UTC).isoformat()}
        for row in rows if row["location_id"] == LOCATION and row["basin_id"] == BASIN
    ]}


@router.post("/sessions", status_code=201)
async def start_session(authorization: Auth = None):
    ledger = _get_ledger(authorization)
    try:
        identifier = await asyncio.to_thread(
            monitoring.open_session, ledger, basin_id=BASIN, location_id=LOCATION, latitude=21.56318,
            longitude=103.602509, interval_seconds=None, duration_seconds=1800,
            now=datetime.now(UTC),
        )
    except sqlite3.Error as exc:
        raise HTTPException(503, "Pilot ledger unavailable") from exc
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"session_id": identifier}


@router.delete("/sessions/{session_id}", status_code=204)
async def stop_session(session_id: str, authorization: Auth = None):
    ledger = _get_ledger(authorization)
    try:
        await asyncio.to_thread(monitoring.close_session, ledger, session_id, datetime.now(UTC),
                                location_id=LOCATION, basin_id=BASIN)
    except sqlite3.Error as exc:
        raise HTTPException(503, "Pilot ledger unavailable") from exc
    except ValueError as exc:
        raise HTTPException(404, "Pilot session not found") from exc
