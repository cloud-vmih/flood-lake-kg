"""Mirror controller quota evidence to Iceberg without repeating HTTP requests."""

import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from flashflood_data.live.monitoring import poll_audit_rows
from flashflood_data.pipelines.weather_ingest.tomorrow import PRODUCT
from flashflood_data.shared.metadata.service import MetaRecorder


def _utc(value):
    return datetime.fromtimestamp(value, UTC) if value is not None else None


def sync_poll_audit(ledger: Path, store, *, namespace: str, now: datetime) -> int:
    polls = poll_audit_rows(ledger, since=now - timedelta(days=7))
    meta = MetaRecorder(store, namespace)
    for start in range(0, len(polls), 200):
        usage = []
        attempts = []
        for poll in polls[start:start + 200]:
            request_id = poll["request_id"]
            fingerprint = sha256(f"tomorrow_io:{PRODUCT}:{request_id}".encode()).hexdigest()
            reserved = _utc(poll["reserved_at"])
            finished = _utc(poll["finished_at"])
            revision = json.loads(poll["document"])["forecast_revision_id"] if poll["document"] else None
            usage.append({
                "request_id": request_id, "budget_day": reserved.date(),
                "source_id": "tomorrow_io", "product": PRODUCT, "location_id": poll["location_id"],
                "session_ids": json.loads(poll["session_ids"] or "[]"),
                "request_fingerprint": fingerprint, "forecast_revision_id": revision,
                "reserved_at": reserved, "sent_at": _utc(poll["sent_at"]),
                "finished_at": finished, "http_status": poll["http_status"],
                "usage_status": poll["status"],
            })
            attempts.append({
                "ingest_run_id": f"tomorrow-poll-{request_id}", "source_id": "tomorrow_io",
                "asset_id": request_id, "attempt_no": 1, "request_fingerprint": fingerprint,
                "http_status": poll["http_status"], "started_at": reserved, "ended_at": finished,
                "status": {"RESERVED": "running", "SAVED": "succeeded", "FAILED": "failed"}[
                    poll["status"]
                ],
            })
        store.upsert_meta_rows((namespace, "api_usage"), ("request_id",), usage)
        meta.record_attempts(attempts)
    return len(polls)
