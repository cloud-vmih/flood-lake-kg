"""Validate Kafka Raw receipts and normalize the payload with the Bronze parser."""

import hashlib
import re
from collections.abc import Callable
from datetime import datetime

from flashflood_data.pipelines.weather_ingest.tomorrow import PRODUCT, TomorrowCapture

TOPIC = "weather.payload.ready.v1"
MAX_PAYLOAD_BYTES = 1024 * 1024
_SHA256 = re.compile(r"[a-f0-9]{64}")


class RejectedReceipt(ValueError):
    """Invalid evidence, as distinct from a retryable storage read failure."""


def normalize_receipt(event: dict, *, bucket: str, read_raw: Callable[[str], bytes]) -> dict:
    """Verify an immutable point revision and produce normalized forecast rows."""
    if not isinstance(event, dict):
        raise RejectedReceipt("receipt must be a JSON object")
    if (event.get("event_type"), event.get("source_id"), event.get("source_version"),
        event.get("product"), event.get("payload_format")) != (
        TOPIC, "tomorrow_io", "v4", PRODUCT, "json",
    ):
        raise RejectedReceipt("unsupported receipt source or product")
    if any(not isinstance(event.get(field), str) or not _SHA256.fullmatch(event[field])
           for field in ("event_id", "object_id", "forecast_revision_id", "sha256")):
        raise RejectedReceipt("receipt identifiers or checksum are invalid")
    expected_id = hashlib.sha256(f'{TOPIC}:{event["object_id"]}'.encode()).hexdigest()
    if event["event_id"] != expected_id or event.get("provider_revision") != event["forecast_revision_id"]:
        raise RejectedReceipt("event or provider revision does not match")
    if any(not isinstance(event.get(field), str) or not event[field].strip()
           for field in ("scope_id", "location_id", "retrieved_at")):
        raise RejectedReceipt("receipt metadata is incomplete")
    token = hashlib.sha256(event["scope_id"].encode()).hexdigest()[:24]
    prefix = f"s3://{bucket}/tomorrow_io/{PRODUCT}/{token}/{event['forecast_revision_id']}"
    # Only open a canonical object in the configured bucket, never an arbitrary URI.
    if event.get("payload_uri") != f"{prefix}/response.json" or event.get("manifest_uri") != f"{prefix}/manifest.json":
        raise RejectedReceipt("receipt URI is outside the expected Raw location")
    size = event.get("size_bytes")
    if type(size) is not int or not 0 < size <= MAX_PAYLOAD_BYTES:
        raise RejectedReceipt("invalid Raw payload size")
    raw = read_raw(event["payload_uri"])
    if len(raw) != size or hashlib.sha256(raw).hexdigest() != event["sha256"]:
        raise RejectedReceipt("Raw checksum or size mismatch")
    try:
        capture = TomorrowCapture(raw, event["location_id"], event["event_id"],
                                  datetime.fromisoformat(event["retrieved_at"]))
        rows = capture.parse()
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError) as exc:
        raise RejectedReceipt("invalid Tomorrow.io payload") from exc
    if (rows[0]["forecast_revision_id"], rows[0]["valid_start"], rows[-1]["valid_end"]) != (
        event["forecast_revision_id"], event.get("window_start"), event.get("window_end"),
    ):
        raise RejectedReceipt("Raw revision or valid window does not match receipt")
    for row in rows:
        row["object_id"] = event["object_id"]
    return {"receipt": event, "forecast": rows}
