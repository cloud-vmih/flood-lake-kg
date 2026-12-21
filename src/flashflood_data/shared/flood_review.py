"""Write-once decisions, shared by the dashboard and the Silver driver."""

import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

Hash = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
VIETNAM = timezone(timedelta(hours=7))


def times_overlap(start, end, other_start, other_end):
    """Intervals are half-open. A missing end only establishes the start instant."""
    if start is None or other_start is None:
        return False
    if end is None and other_end is None:
        return start == other_start
    if end is None:
        return other_start <= start < other_end
    if other_end is None:
        return start <= other_start < end
    return max(start, other_start) < min(end, other_end)


class Decision(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, allow_inf_nan=False)
    mention_id: Hash
    document_id: Hash
    document_version: Hash
    evidence_text_hash: Hash
    action: Literal["approve", "reject"]
    reviewer: str = Field(min_length=2, max_length=80)
    note: str = Field(default="", max_length=800)
    admin_id: str | None = Field(default=None, pattern=r"^sonla_admin_2025:[\w.\-]{1,128}$")
    event_type: Literal["flash_flood", "flood", "inundation", "river_flood"] | None = None
    start_time: AwareDatetime | None = None
    end_time: AwareDatetime | None = None
    precision: Literal["range", "day", "exact"] = "range"
    latitude: float | None = Field(default=None, ge=20, le=23)
    longitude: float | None = Field(default=None, ge=102, le=106)
    damage_value: float | None = Field(default=None, ge=0)
    casualties: int | None = Field(default=None, ge=0, le=10**9)
    affected_population: int | None = Field(default=None, ge=0, le=10**9)
    merge_into: Hash | None = None

    @model_validator(mode="after")
    def check(self):
        if (self.action == "reject" or self.note) and len(self.note) < 3:
            raise ValueError("a rejection requires a reason of at least three characters")
        if self.action == "approve":
            if not (self.admin_id and self.event_type and self.start_time):
                raise ValueError("approval needs a place, a type and a start")
            if self.end_time is not None and self.end_time <= self.start_time:
                raise ValueError("end must follow start")
            if (self.latitude is None) != (self.longitude is None):
                raise ValueError("point requires both coordinates")
            if self.precision == "day":
                local = self.start_time.astimezone(VIETNAM)
                if self.end_time is None:
                    if local != local.replace(hour=0, minute=0, second=0, microsecond=0):
                        raise ValueError("a calendar day must start at midnight in Vietnam")
                    self.end_time = local + timedelta(days=1)
                elif self.end_time - self.start_time != timedelta(days=1):
                    raise ValueError("day must be exactly 24 hours")
            elif self.end_time is None:
                self.precision = "exact"
        return self


def review_directory(root=None):
    if os.getenv("FLOOD_REVIEW_DIR"):
        return Path(os.environ["FLOOD_REVIEW_DIR"])
    if root and Path(root) != Path("/opt/flashflood"):
        return Path(root) / "dataset/lakehouse/staging/flood-reviews"
    return Path("/opt/airflow/staging/flood-reviews")


BATCH_PATTERN = r"^[0-9]{20}-[a-f0-9]{64}$"


def _stamp(entry):
    return (
        datetime.fromisoformat(entry["reviewed_at"])
        .astimezone(timezone.utc)  # noqa: UP017 - Spark uses Python 3.10
        .strftime("%Y%m%d%H%M%S%f")
    )


def review_batch(entries):
    """A compact pin for the write-once decision log, safe to send through XCom."""
    latest = max(map(_stamp, entries.values()), default="0" * 20)
    checksum = hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()
    return latest + "-" + checksum


def load_reviews(directory, *, batch=None):
    if batch is not None and not re.fullmatch(BATCH_PATTERN, batch):
        raise ValueError("invalid review batch")
    entries = {}
    for path in sorted(directory.glob("*.json")):
        entry = json.loads(path.read_text())
        if batch and _stamp(entry) > batch[:20]:
            continue
        decision = Decision.model_validate({k: v for k, v in entry.items() if k != "reviewed_at"})
        if path.stem != decision.mention_id:
            raise ValueError("decision key mismatch")
        entries[path.stem] = entry
    if batch and review_batch(entries) != batch:
        raise ValueError("review batch has changed since publication was requested")
    return entries


def save_decision(directory, item):
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / (item.mention_id + ".json")
    payload = item.model_dump(mode="json")
    entry = dict(payload, reviewed_at=datetime.now(timezone.utc).isoformat())  # noqa: UP017
    with tempfile.NamedTemporaryFile("w", delete=False, dir=directory) as tmp:
        json.dump(entry, tmp, ensure_ascii=False, sort_keys=True)
        tmp.flush()
        os.fchmod(tmp.fileno(), 0o644)
        os.fsync(tmp.fileno())
    try:
        os.link(tmp.name, target)
    except FileExistsError:
        previous = json.loads(target.read_text())
        if payload != {k: v for k, v in previous.items() if k != "reviewed_at"}:
            raise ValueError("conflicting decision")
        return previous
    finally:
        Path(tmp.name).unlink()
    return entry
