"""SQLite pilot control for manual Tomorrow.io monitoring sessions."""

import sqlite3
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

_SCHEMA = """
CREATE TABLE point (
    location_id TEXT PRIMARY KEY,
    latitude REAL NOT NULL,
    longitude REAL NOT NULL,
    interval_seconds INTEGER NOT NULL,
    next_poll INTEGER NOT NULL,
    status TEXT NOT NULL
);
CREATE TABLE session (
    session_id TEXT PRIMARY KEY,
    basin_id TEXT NOT NULL,
    location_id TEXT NOT NULL REFERENCES point(location_id),
    expires_at INTEGER NOT NULL,
    closed_at INTEGER
);
CREATE TABLE attempt (
    request_id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL REFERENCES point(location_id),
    reserved_at INTEGER NOT NULL,
    status TEXT NOT NULL,
    raw_dir TEXT
);
CREATE INDEX attempt_reserved_at ON attempt(reserved_at);
CREATE TABLE provider_pause (id INTEGER PRIMARY KEY CHECK (id = 1), until_at INTEGER NOT NULL);
"""

_ATTEMPT_AUDIT = """
CREATE TABLE IF NOT EXISTS attempt_audit (
    request_id TEXT PRIMARY KEY REFERENCES attempt(request_id),
    session_ids TEXT NOT NULL,
    sent_at INTEGER,
    finished_at INTEGER,
    http_status INTEGER
)
"""


def initialize(path: Path) -> None:
    """Create the ledger explicitly so a missing ledger never resets quota during a tick."""
    with path.open("xb"), closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(_SCHEMA)
        db.execute(_ATTEMPT_AUDIT)


def _timestamp(now: datetime) -> int:
    if now.utcoffset() is None:
        raise ValueError("controller clock must include timezone")
    return int(now.timestamp())


@contextmanager
def _transaction(path: Path, *, write: bool = True):
    uri = path.resolve().as_uri() + "?mode=rw"
    with closing(sqlite3.connect(uri, uri=True, timeout=10)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        if write:
            db.execute("BEGIN IMMEDIATE")
        yield db


def open_session(path: Path, *, basin_id: str, location_id: str, latitude: float,
                 longitude: float, interval_seconds: int | None, duration_seconds: int,
                 now: datetime, reuse_active: bool = False) -> str:
    if not basin_id.strip() or not location_id.strip() or any(c.isspace() for c in location_id):
        raise ValueError("basin and location identifiers are required")
    if (interval_seconds is not None and interval_seconds < 60) or duration_seconds <= 0:
        raise ValueError("poll interval must be at least 60 seconds and duration positive")
    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        raise ValueError("coordinates are out of range")
    current = _timestamp(now)
    with _transaction(path) as db:
        if reuse_active:
            existing = db.execute("""
                SELECT s.session_id FROM session s JOIN point p USING (location_id)
                WHERE s.basin_id = ? AND s.location_id = ? AND s.closed_at IS NULL AND s.expires_at > ?
                  AND p.latitude = ? AND p.longitude = ?
                ORDER BY s.expires_at DESC, s.session_id LIMIT 1
            """, (basin_id, location_id, current, latitude, longitude)).fetchone()
            if existing:
                return existing["session_id"]
        return _insert_session(
            db, basin_id, location_id, latitude, longitude, interval_seconds,
            current, duration_seconds,
        )


def _insert_session(db, basin_id, location_id, latitude, longitude, interval_seconds,
                    current, duration_seconds):
    session_id = uuid4().hex
    point = db.execute("SELECT * FROM point WHERE location_id = ?", (location_id,)).fetchone()
    cadence = interval_seconds if interval_seconds is not None else (
        point["interval_seconds"] if point is not None else 600
    )
    if point is None:
        db.execute("INSERT INTO point VALUES (?, ?, ?, ?, ?, 'QUEUED')",
                   (location_id, latitude, longitude, cadence, current))
    elif (point["latitude"], point["longitude"], point["interval_seconds"]) != (
        latitude, longitude, cadence,
    ):
        raise ValueError("shared location must use the same coordinates and poll interval")
    db.execute("INSERT INTO session VALUES (?, ?, ?, ?, NULL)",
               (session_id, basin_id, location_id, current + duration_seconds))
    return session_id


def close_session(path: Path, session_id: str, now: datetime, *,
                  location_id: str | None = None, basin_id: str | None = None) -> None:
    with _transaction(path) as db:
        cursor = db.execute(
            "UPDATE session SET closed_at = COALESCE(closed_at, ?) WHERE session_id = ? "
            "AND (? IS NULL OR location_id = ?) AND (? IS NULL OR basin_id = ?)",
            (_timestamp(now), session_id, location_id, location_id, basin_id, basin_id),
        )
        if cursor.rowcount != 1:
            raise ValueError("unknown session")


def reserve_due_poll(path: Path, now: datetime) -> dict | None:
    """Atomically consume quota and claim a due point, including across process restarts."""
    current = _timestamp(now)
    day_start = current - current % 86400
    hour_start = current - current % 3600
    with _transaction(path) as db:
        point = db.execute("""
            SELECT point.* FROM point
            WHERE next_poll <= ? AND EXISTS (
                SELECT 1 FROM session WHERE session.location_id = point.location_id
                AND closed_at IS NULL AND expires_at > ?
            )
            ORDER BY next_poll, location_id LIMIT 1
        """, (current, current)).fetchone()
        if point is None:
            return None
        counts = db.execute("""
            SELECT COUNT(*) AS day_count,
            COUNT(CASE WHEN reserved_at >= ? THEN 1 END) AS hour_count,
            COUNT(CASE WHEN reserved_at >= ? THEN 1 END) AS second_count
            FROM attempt WHERE reserved_at >= ?
        """, (hour_start, current, day_start)).fetchone()
        pause = db.execute("SELECT until_at FROM provider_pause WHERE id = 1").fetchone()
        blocked_until = max(
            day_start + 86400 if counts["day_count"] >= 500 else current,
            hour_start + 3600 if counts["hour_count"] >= 25 else current,
            current + 1 if counts["second_count"] >= 3 else current,
            pause["until_at"] if pause else current,
        )
        location = point["location_id"]
        if blocked_until > current:
            db.execute("UPDATE point SET next_poll = ?, status = 'WAITING_FOR_QUOTA' "
                       "WHERE location_id = ?", (blocked_until, location))
            return None
        request_id = uuid4().hex
        db.execute("INSERT INTO attempt VALUES (?, ?, ?, 'RESERVED', NULL)",
                   (request_id, location, current))
        db.execute(_ATTEMPT_AUDIT)
        db.execute("""
            INSERT INTO attempt_audit (request_id, session_ids)
            SELECT ?, json_group_array(session_id) FROM (
                SELECT session_id FROM session WHERE location_id = ?
                AND closed_at IS NULL AND expires_at > ? ORDER BY session_id
            )
        """, (request_id, location, current))
        db.execute("UPDATE point SET next_poll = ?, status = 'ACTIVE' WHERE location_id = ?",
                   (current + point["interval_seconds"], location))
        return {"request_id": request_id, "location_id": location,
                "latitude": point["latitude"], "longitude": point["longitude"]}


def finish_poll(path: Path, request_id: str, *, raw_dir: Path | None = None,
                pause_until: datetime | None = None, http_status: int | None = None,
                finished_at: datetime | None = None) -> None:
    with _transaction(path) as db:
        attempt = db.execute("SELECT * FROM attempt WHERE request_id = ?", (request_id,)).fetchone()
        status = "SAVED" if raw_dir is not None else "FAILED"
        stored_dir = None
        if raw_dir is not None:
            resolved = raw_dir.resolve()
            base = path.resolve().parent
            stored_dir = str(resolved.relative_to(base) if resolved.is_relative_to(base) else resolved)
        if attempt is None or attempt["status"] != "RESERVED":
            if attempt is not None and status == attempt["status"] == "SAVED" and (
                stored_dir == attempt["raw_dir"]
            ):
                return
            raise ValueError("poll must have an open reservation")
        db.execute("UPDATE attempt SET status = ?, raw_dir = ? WHERE request_id = ?",
                   (status, stored_dir, request_id))
        if finished_at is not None:
            db.execute(_ATTEMPT_AUDIT)
            db.execute("UPDATE attempt_audit SET finished_at = ?, http_status = ? "
                       "WHERE request_id = ?", (_timestamp(finished_at), http_status, request_id))
        if pause_until is not None:
            paused = _timestamp(pause_until)
            db.execute("""
                INSERT INTO provider_pause VALUES (1, ?)
                ON CONFLICT(id) DO UPDATE SET until_at = max(until_at, excluded.until_at)
            """, (paused,))
            db.execute("UPDATE point SET next_poll = max(next_poll, ?) WHERE location_id = ?",
                       (paused, attempt["location_id"]))
        db.execute("""
            UPDATE point SET status = ? WHERE location_id = ?
            AND NOT EXISTS (
                SELECT 1 FROM attempt WHERE location_id = point.location_id
                AND reserved_at > ?
            )
        """, (
            "ACTIVE" if raw_dir else "WAITING_FOR_QUOTA" if pause_until else "DEGRADED",
            attempt["location_id"], attempt["reserved_at"],
        ))


def mark_poll_sent(path: Path, request_id: str, now: datetime) -> None:
    with _transaction(path) as db:
        db.execute("UPDATE attempt_audit SET sent_at = ? WHERE request_id = ?",
                   (_timestamp(now), request_id))


def recover_saved_captures(path: Path, output_dir: Path) -> int:
    """Recover complete local directories from interrupted poll finalization."""
    count = 0
    for folder in output_dir.glob("tomorrow-1min.*"):
        request_id = folder.name.removeprefix("tomorrow-1min.")
        if len(request_id) != 32 or not all(char in "0123456789abcdef" for char in request_id):
            continue
        if not all((folder / name).is_file() for name in ("response.json", "metadata.txt")):
            continue
        with _transaction(path, write=False) as db:
            attempt = db.execute("SELECT status FROM attempt WHERE request_id = ?",
                                 (request_id,)).fetchone()
        if attempt is not None and attempt["status"] == "RESERVED":
            finished_at = datetime.fromtimestamp((folder / "metadata.txt").stat().st_mtime, UTC)
            finish_poll(path, request_id, raw_dir=folder, http_status=200, finished_at=finished_at)
            count += 1
    return count


def poll_audit_rows(path: Path, *, since: datetime) -> list[dict]:
    ensure_outbox(path)
    with _transaction(path) as db:
        db.execute(_ATTEMPT_AUDIT)
        return [dict(row) for row in db.execute("""
            SELECT a.request_id, a.location_id, a.reserved_at, a.status,
                   d.session_ids, d.sent_at, d.finished_at, d.http_status,
                   o.document
            FROM attempt a LEFT JOIN attempt_audit d USING (request_id)
            LEFT JOIN archived_poll b USING (request_id) LEFT JOIN outbox o USING (event_id)
            WHERE a.reserved_at >= ?
            ORDER BY a.reserved_at, a.request_id
        """, (_timestamp(since),))]


def sessions(path: Path, now: datetime) -> list[dict]:
    with _transaction(path, write=False) as db:
        return [dict(row) for row in db.execute("""
            SELECT s.session_id, s.basin_id, s.location_id,
                CASE WHEN s.closed_at IS NOT NULL OR s.expires_at <= ? THEN 'CLOSED'
                     ELSE p.status END AS status,
                p.next_poll, s.expires_at
            FROM session s JOIN point p USING (location_id)
            ORDER BY s.expires_at, s.session_id
        """, (_timestamp(now),))]


_OUTBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS outbox (
    event_id TEXT PRIMARY KEY,
    document TEXT NOT NULL,
    sent_at INTEGER
);
CREATE TABLE IF NOT EXISTS archived_poll (
    request_id TEXT PRIMARY KEY REFERENCES attempt(request_id),
    event_id TEXT NOT NULL REFERENCES outbox(event_id)
);
"""


def ensure_outbox(path: Path) -> None:
    """Add the outbox to existing pilot ledgers while preserving their quota history."""
    with _transaction(path) as db:
        for statement in _OUTBOX_SCHEMA.strip().rstrip(";").split(";"):
            db.execute(statement)


def captures_to_archive(path: Path) -> list[dict]:
    with _transaction(path, write=False) as db:
        polls = [dict(row) for row in db.execute("""
            SELECT a.request_id, a.raw_dir, a.location_id, p.latitude, p.longitude
            FROM attempt a JOIN point p USING (location_id)
            LEFT JOIN archived_poll b USING (request_id)
            WHERE a.status = 'SAVED' AND b.request_id IS NULL
            ORDER BY a.reserved_at, a.request_id
        """)]
    base = path.resolve().parent
    for poll in polls:
        raw_dir = Path(poll["raw_dir"])
        if not raw_dir.is_absolute():
            raw_dir = base / raw_dir
        elif not raw_dir.is_dir() and raw_dir.parent.name == "raw":
            relocated = base / "raw" / raw_dir.name
            if relocated.is_dir():
                raw_dir = relocated
        poll["raw_dir"] = str(raw_dir)
    return polls


def enqueue_archived_poll(path: Path, request_id: str, event_id: str, document: str) -> None:
    with _transaction(path) as db:
        db.execute("INSERT INTO outbox VALUES (?, ?, NULL) ON CONFLICT(event_id) DO NOTHING",
                   (event_id, document))
        db.execute("INSERT INTO archived_poll VALUES (?, ?) ON CONFLICT(request_id) DO NOTHING",
                   (request_id, event_id))
        stored = db.execute("SELECT document FROM outbox WHERE event_id = ?", (event_id,)).fetchone()
        linked = db.execute("SELECT event_id FROM archived_poll WHERE request_id = ?",
                            (request_id,)).fetchone()
        if stored["document"] != document or linked["event_id"] != event_id:
            raise ValueError("archive receipt conflicts with an existing event")


def pending_events(path: Path) -> list[str]:
    with _transaction(path, write=False) as db:
        return [row["document"] for row in db.execute("""
            SELECT document FROM outbox WHERE sent_at IS NULL ORDER BY rowid
        """)]


def acknowledge_event(path: Path, event_id: str, now: datetime) -> None:
    with _transaction(path) as db:
        db.execute("UPDATE outbox SET sent_at = COALESCE(sent_at, ?) WHERE event_id = ?",
                   (_timestamp(now), event_id))
