"""Manual monitoring commands for the Tomorrow.io pilot."""

import json
import os
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from time import sleep
from typing import Annotated

import httpx
import typer
from dotenv import dotenv_values

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.live import monitoring
from flashflood_data.live.collector import poll_once
from flashflood_data.live.events import archive_pending_captures
from flashflood_data.live.kafka_sender import send_outbox
from flashflood_data.storage.object_store import ObjectPublisher, PyArrowS3ObjectStore

monitor_app = typer.Typer(no_args_is_help=True)
Ledger = Annotated[Path, typer.Option(help="Persistent SQLite ledger path")]
BootstrapServers = Annotated[str, typer.Option(
    envvar="KAFKA_BOOTSTRAP_SERVERS", help="Kafka broker host and port",
)]


def _publisher() -> ObjectPublisher:
    settings = LakehouseSettings()
    return ObjectPublisher(PyArrowS3ObjectStore.from_settings(settings), settings.raw_bucket)


def _tomorrow_api_key() -> str:
    key = os.getenv("TOMORROW_API_KEY")
    if key is None:
        key = dotenv_values(".env").get("TOMORROW_API_KEY")
    return key or ""


@monitor_app.command("init")
def init_ledger(ledger: Ledger):
    """Initialize a new pilot ledger once."""
    try:
        monitoring.initialize(ledger)
    except (OSError, sqlite3.Error) as exc:
        raise typer.BadParameter(str(exc), param_hint="--ledger") from exc
    typer.echo(str(ledger))


@monitor_app.command("start")
def start_session(
    ledger: Ledger,
    basin_id: Annotated[str, typer.Option()],
    location_id: Annotated[str, typer.Option()],
    latitude: Annotated[float, typer.Option(min=-90, max=90)],
    longitude: Annotated[float, typer.Option(min=-180, max=180)],
    poll_minutes: Annotated[int, typer.Option(min=1)] = 10,
    duration_minutes: Annotated[int, typer.Option(min=1)] = 60,
):
    """Open a time-bounded subscription to one monitoring point."""
    try:
        identifier = monitoring.open_session(
            ledger, basin_id=basin_id, location_id=location_id, latitude=latitude,
            longitude=longitude, interval_seconds=poll_minutes * 60,
            duration_seconds=duration_minutes * 60, now=datetime.now(UTC),
        )
    except (sqlite3.Error, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(json.dumps({"session_id": identifier}))


@monitor_app.command("stop")
def stop_session(session_id: str, ledger: Ledger):
    """Close the session and stop scheduling its future calls."""
    try:
        monitoring.close_session(ledger, session_id, datetime.now(UTC))
    except (sqlite3.Error, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc


@monitor_app.command("status")
def status(ledger: Ledger):
    """Show sessions and UTC poll timestamps."""
    try:
        rows = monitoring.sessions(ledger, datetime.now(UTC))
    except sqlite3.Error as exc:
        raise typer.BadParameter(str(exc), param_hint="--ledger") from exc
    for row in rows:
        for field in ("next_poll", "expires_at"):
            row[field] = datetime.fromtimestamp(row[field], UTC).isoformat()
    typer.echo(json.dumps(rows, indent=2))


@monitor_app.command("tick")
def tick(
    ledger: Ledger,
    output_dir: Annotated[Path, typer.Option(file_okay=False, exists=True, writable=True)],
):
    """Check for one due poll, reserve quota and save its Raw response."""
    try:
        key = _tomorrow_api_key()
        with httpx.Client(timeout=30) as client:
            result = poll_once(ledger, output_dir.resolve(), client, api_key=key)
    except (sqlite3.Error, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(json.dumps(result))
    if result["status"] == "DEGRADED":
        raise typer.Exit(1)


@monitor_app.command("run")
def run(
    ledger: Ledger,
    output_dir: Annotated[Path, typer.Option(file_okay=False, exists=True, writable=True)],
    archive_scope: Annotated[str | None, typer.Option(help="Archive to MinIO in this scope")] = None,
    stay_open: Annotated[bool, typer.Option(help="Wait for new sessions after the last one closes")] = False,
):
    """Poll due points while there is an open session."""
    key = _tomorrow_api_key()
    try:
        publisher = None if archive_scope is None else _publisher()
        output_path = output_dir.resolve()
        monitoring.recover_saved_captures(ledger, output_path)
        with httpx.Client(timeout=30) as client:
            while True:
                if publisher is not None:
                    archive_pending_captures(ledger, publisher, scope_id=archive_scope)
                if not stay_open and all(row["status"] == "CLOSED"
                                         for row in monitoring.sessions(ledger, datetime.now(UTC))):
                    break
                result = poll_once(ledger, output_path, client, api_key=key, recover=False)
                if result["status"] != "NO_POLL":
                    typer.echo(json.dumps(result))
                sleep(1)
    except (OSError, RuntimeError, sqlite3.Error, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc


@monitor_app.command("archive")
def archive(ledger: Ledger, scope_id: Annotated[str, typer.Option()]):
    """Upload saved captures to MinIO and enqueue their receipts."""
    try:
        event_ids = archive_pending_captures(ledger, _publisher(), scope_id=scope_id)
    except (OSError, RuntimeError, sqlite3.Error, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(json.dumps({"archived_polls": len(event_ids), "event_ids": event_ids}))


@monitor_app.command("outbox")
def outbox(ledger: Ledger):
    """Print receipts still waiting for a broker acknowledgment."""
    try:
        monitoring.ensure_outbox(ledger)
        for event in monitoring.pending_events(ledger):
            typer.echo(event)
    except sqlite3.Error as exc:
        raise typer.BadParameter(str(exc), param_hint="--ledger") from exc


@monitor_app.command("send")
def send(
    ledger: Ledger,
    bootstrap_servers: BootstrapServers = "127.0.0.1:9092",
):
    """Send pending receipts and mark each one after broker acknowledgment."""
    try:
        sent = send_outbox(ledger, bootstrap_servers=bootstrap_servers)
    except (OSError, RuntimeError, sqlite3.Error) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    typer.echo(json.dumps({"sent": sent}))


@monitor_app.command("relay")
def relay(
    ledger: Ledger,
    scope_id: Annotated[str, typer.Option()],
    bootstrap_servers: BootstrapServers = "127.0.0.1:9092",
    watch: Annotated[bool, typer.Option(help="Keep processing saved captures")] = False,
    interval_seconds: Annotated[int, typer.Option(min=1)] = 5,
):
    """Archive saved polls then send pending receipts, independently of polling."""
    publisher = _publisher()
    while True:
        try:
            archived = archive_pending_captures(ledger, publisher, scope_id=scope_id)
            sent = send_outbox(ledger, bootstrap_servers=bootstrap_servers)
        except (OSError, RuntimeError, ValueError, sqlite3.Error) as exc:
            typer.echo(f"Forecast relay: {exc}", err=True)
            if not watch or isinstance(exc, (ValueError, sqlite3.Error)):
                raise typer.Exit(1) from exc
        else:
            if archived or sent or not watch:
                typer.echo(json.dumps({"archived_polls": len(archived), "sent": sent}))
        if not watch:
            return
        sleep(interval_seconds)
