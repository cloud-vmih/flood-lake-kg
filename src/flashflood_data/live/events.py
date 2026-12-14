"""Durable handoff from locally captured Tomorrow.io responses to MinIO and outbox."""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from fcntl import LOCK_EX, LOCK_NB, flock
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from flashflood_data.live.monitoring import (
    acknowledge_event,
    captures_to_archive,
    enqueue_archived_poll,
    ensure_outbox,
    pending_events,
)
from flashflood_data.live.tomorrow_normalize import TOPIC
from flashflood_data.pipelines.weather_ingest.tomorrow import TomorrowCapture
from flashflood_data.storage.object_store import ObjectPublisher

JSON_MEDIA_TYPE = "application/json"


def _canonical(document: dict) -> str:
    return json.dumps(document, sort_keys=True, separators=(",", ":"))


def _archive(publisher: ObjectPublisher, poll: dict, scope_id: str) -> dict:
    folder = Path(poll["raw_dir"])
    metadata = dict(line.split("=", 1) for line in
                    (folder / "metadata.txt").read_text().splitlines() if line)
    capture = TomorrowCapture(
        (folder / "response.json").read_bytes(), poll["location_id"], poll["request_id"],
        datetime.fromisoformat(metadata["retrieved_at"]),
    )
    if (metadata["request_id"], metadata["location_id"], metadata["source_id"],
        metadata["source_version"], metadata["product"]) != (
        capture.request_id, capture.location_id, capture.source_id,
        capture.source_version, capture.product,
    ):
        raise ValueError("capture metadata does not match its poll")
    rows = capture.parse()
    revision = rows[0]["forecast_revision_id"]
    scope_token = sha256(scope_id.encode()).hexdigest()[:24]
    base = f"{capture.source_id}/{capture.product}/{scope_token}/{revision}"
    payload_key = f"{base}/response.json"
    manifest_key = f"{base}/manifest.json"
    manifest = publisher.find_existing(manifest_key, JSON_MEDIA_TYPE)
    if manifest is not None:
        event = json.loads(publisher.read_existing(manifest_key))
        raw = publisher.read_existing(payload_key)
        if (
            sha256(raw).hexdigest() != event["sha256"]
            or (event["forecast_revision_id"], event["scope_id"], event["location_id"])
            != (revision, scope_id, capture.location_id)
            or event["payload_uri"] != f"s3://{publisher.bucket}/{payload_key}"
            or event["manifest_uri"] != manifest.object_uri
        ):
            raise ValueError("archived payload does not match its manifest")
        return event

    payload = publisher.find_existing(payload_key, JSON_MEDIA_TYPE)
    if payload is None:
        payload = publisher.publish_file(
            folder / "response.json", final_key=payload_key, run_id=capture.request_id,
            media_type=JSON_MEDIA_TYPE,
        )
    elif payload.checksum != capture.checksum:
        raise ValueError("unfinalized revision: retry the original capture before its duplicates")
    if payload.checksum != capture.checksum:
        raise ValueError("capture changed during archival")
    asset_id = sha256(_canonical({
        "scope_id": scope_id, "source_id": capture.source_id, "product": capture.product,
        "location_id": capture.location_id, "revision": revision,
    }).encode()).hexdigest()
    object_id = sha256(f"{asset_id}:{payload.checksum}".encode()).hexdigest()
    event = {
        "event_type": TOPIC,
        "event_id": sha256(f"{TOPIC}:{object_id}".encode()).hexdigest(),
        "source_id": capture.source_id,
        "source_version": capture.source_version,
        "product": capture.product,
        "scope_id": scope_id,
        "asset_id": asset_id,
        "object_id": object_id,
        "location_id": capture.location_id,
        "latitude": poll["latitude"],
        "longitude": poll["longitude"],
        "forecast_revision_id": revision,
        "provider_revision": revision,
        "issued_at": None,
        "retrieved_at": capture.retrieved_at.astimezone(UTC).isoformat(),
        "window_start": rows[0]["valid_start"],
        "window_end": rows[-1]["valid_end"],
        "payload_uri": payload.object_uri,
        "manifest_uri": f"s3://{publisher.bucket}/{manifest_key}",
        "payload_format": "json",
        "sha256": payload.checksum,
        "size_bytes": payload.size_bytes,
        "source_uri": capture.source_uri,
        "manifest_schema_version": 1,
    }
    with TemporaryDirectory(prefix="tomorrow-manifest-") as temporary:
        path = Path(temporary) / "manifest.json"
        path.write_text(_canonical(event), encoding="utf-8")
        publisher.publish_file(
            path, final_key=manifest_key, run_id=capture.request_id, media_type=JSON_MEDIA_TYPE,
        )
    return event


def archive_pending_captures(ledger: Path, publisher: ObjectPublisher, *, scope_id: str) -> list[str]:
    """Archive saved polls and enqueue one receipt per forecast revision and scope."""
    if not scope_id.strip():
        raise ValueError("scope_id is required")
    ensure_outbox(ledger)
    result = []
    lock_path = ledger.resolve().with_suffix(ledger.suffix + ".archive.lock")
    with lock_path.open("ab") as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        for poll in captures_to_archive(ledger):
            event = _archive(publisher, poll, scope_id)
            enqueue_archived_poll(ledger, poll["request_id"], event["event_id"], _canonical(event))
            result.append(event["event_id"])
    return result


def deliver_pending_events(ledger: Path, send: Callable[[str, str, str], None]) -> int:
    """Deliver through an injected sender that returns only after broker acknowledgment."""
    ensure_outbox(ledger)
    count = 0
    lock_path = ledger.resolve().with_suffix(ledger.suffix + ".sender.lock")
    with lock_path.open("ab") as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        for document in pending_events(ledger):
            event = json.loads(document)
            key = "/".join(event[field] for field in ("source_id", "product", "location_id"))
            send(TOPIC, key, document)
            acknowledge_event(ledger, event["event_id"], datetime.now(UTC))
            count += 1
    return count
