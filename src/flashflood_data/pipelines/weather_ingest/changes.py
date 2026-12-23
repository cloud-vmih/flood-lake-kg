"""Durable Bronze publication evidence for incremental Silver consumers."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import Field

from flashflood_data.catalog.models import ImmutableModel

_ROOT = "staging/weather/bronze-changes/v1"
BRONZE_ASSET_URI = "iceberg://flood_lakehouse/bronze/weather_bronze_updated"
_SUCCESS = frozenset({"succeeded", "succeeded_with_warning"})
_MAX_GROUPS = 160
_SOURCE_FIELDS = ("source_id", "source_product", "source_grid_version", "spatial_scope_id")
_GROUP_FIELDS = (
    "source_cycle_id", "model_run_time", "valid_time", "window_start", "window_end",
    "variable", "vertical_level",
)
SLICE_EVIDENCE_FIELDS = (*_SOURCE_FIELDS, *_GROUP_FIELDS, "object_id", "available_at")


def _json(document) -> bytes:
    return json.dumps(document, sort_keys=True, separators=(",", ":")).encode()


class BronzeWeatherGroup(ImmutableModel):
    source_cycle_id: str
    model_run_time: datetime | None
    valid_time: datetime
    window_start: datetime
    window_end: datetime
    variable: str
    vertical_level: str


class BronzeWeatherChange(ImmutableModel):
    change_id: str = Field(pattern=r"^[a-f0-9]{64}$")
    bronze_snapshot_id: int = Field(gt=0)
    bronze_pipeline_run_id: str
    source_id: str
    source_product: str
    source_grid_version: str
    spatial_scope_id: str
    object_ids: tuple[str, ...]
    groups: tuple[BronzeWeatherGroup, ...]
    first_seen_at: datetime | None
    bronze_committed_at: datetime

    @property
    def manifest_key(self) -> str:
        day = self.bronze_committed_at.astimezone(UTC).strftime("%Y-%m-%d")
        return f"{_ROOT}/{day}/{self.change_id}.json"

    def group_documents(self) -> tuple[dict[str, object], ...]:
        source = {key: getattr(self, key) for key in _SOURCE_FIELDS}
        return tuple({**source, **group.model_dump(mode="json")} for group in self.groups)


def make_bronze_changes(result, rows, committed_at) -> tuple[BronzeWeatherChange, ...]:
    """Describe only accepted slice groups from the Bronze commit."""
    if result.get("status") not in _SUCCESS or not result.get("snapshot_id"):
        return ()
    accepted = set(result["object_ids"])
    grouped = defaultdict(list)
    for row in rows:
        if row["object_id"] in accepted:
            grouped[tuple(row[key] for key in _SOURCE_FIELDS)].append(row)
    changes = []
    for identity, source_rows in sorted(grouped.items()):
        groups_by_json = {}
        rows_by_group = defaultdict(list)
        for row in source_rows:
            group = BronzeWeatherGroup.model_validate({key: row[key] for key in _GROUP_FIELDS})
            key = _json(group.model_dump(mode="json"))
            groups_by_json[key] = group
            rows_by_group[key].append(row)
        keys = sorted(groups_by_json)
        for offset in range(0, len(keys), _MAX_GROUPS):
            batch = keys[offset : offset + _MAX_GROUPS]
            groups = tuple(groups_by_json[key] for key in batch)
            batch_rows = [row for key in batch for row in rows_by_group[key]]
            object_ids = tuple(sorted({row["object_id"] for row in batch_rows}))
            snapshot_id = int(result["snapshot_id"])
            change_id = sha256(_json({
                "snapshot": snapshot_id,
                "source": identity,
                "object_ids": object_ids,
                "groups": [group.model_dump(mode="json") for group in groups],
            })).hexdigest()
            changes.append(BronzeWeatherChange(
                change_id=change_id, bronze_snapshot_id=snapshot_id,
                bronze_pipeline_run_id=str(result["pipeline_run_id"]),
                **dict(zip(_SOURCE_FIELDS, identity, strict=True)),
                object_ids=object_ids, groups=groups,
                first_seen_at=min(
                    (row["available_at"] for row in batch_rows if row["available_at"] is not None),
                    default=None,
                ),
                bronze_committed_at=committed_at,
            ))
    return tuple(changes)


class WeatherChangeStore:
    """Persist manifests, pending pointers and audited receipts in MinIO."""

    def __init__(self, object_store, *, direct_backfill: bool = False):
        self.object_store = object_store
        self.direct_backfill = direct_backfill
        self.queue_root = f"{_ROOT}/direct-backfill" if direct_backfill else _ROOT

    def _write(self, key, document) -> None:
        payload = _json(document)
        existing = self.object_store.exists(key)
        if existing:
            if self.object_store.read(key) != payload:
                raise ValueError(f"conflicting weather change evidence: {key}")
            return
        with TemporaryDirectory(prefix="weather-change-") as folder:
            path = Path(folder) / "change.json"
            path.write_bytes(payload)
            self.object_store.upload(path, key, {"content-type": "application/json"})

    def _pending_key(self, change_id):
        return f"{self.queue_root}/pending/{change_id}.json"

    @staticmethod
    def _receipt_key(change_id):
        return f"{_ROOT}/receipts/{change_id}.json"

    def publish(self, change: BronzeWeatherChange) -> str | None:
        if self.object_store.exists(self._receipt_key(change.change_id)):
            return None
        document = change.model_dump(mode="json")
        if self.object_store.exists(change.manifest_key):
            original = BronzeWeatherChange.model_validate_json(self.object_store.read(change.manifest_key))
            if original.model_copy(update={"bronze_pipeline_run_id": change.bronze_pipeline_run_id}) != change:
                raise ValueError(f"conflicting weather change evidence: {change.manifest_key}")
            document = original.model_dump(mode="json")
        else:
            self._write(change.manifest_key, document)
        self._write(self._pending_key(change.change_id), {
            "manifest_key": change.manifest_key, "checksum": sha256(_json(document)).hexdigest(),
        })
        return change.change_id

    def read(self, change_id: str) -> BronzeWeatherChange | None:
        if re.fullmatch(r"[a-f0-9]{64}", change_id) is None:
            raise ValueError("invalid Bronze weather change ID")
        key = self._pending_key(change_id)
        if self.object_store.exists(self._receipt_key(change_id)):
            self.object_store.delete(key)
            return None
        if not self.object_store.exists(key):
            return None
        pointer = json.loads(self.object_store.read(key))
        payload = self.object_store.read(pointer["manifest_key"])
        if sha256(payload).hexdigest() != pointer["checksum"]:
            raise ValueError("Bronze weather change checksum mismatch")
        change = BronzeWeatherChange.model_validate_json(payload)
        if change.change_id != change_id or change.manifest_key != pointer["manifest_key"]:
            raise ValueError("Bronze weather change identity mismatch")
        return change

    def pending(self, *, preferred=(), limit: int = 8) -> tuple[BronzeWeatherChange, ...]:
        if limit < 1:
            raise ValueError("weather change discovery requires a positive limit")
        keys = self.object_store.list_files(f"{self.queue_root}/pending")
        queued = (Path(key).stem for key in keys)
        changes = []
        for change_id in dict.fromkeys((*preferred, *queued)):
            change = self.read(change_id)
            if change is not None:
                changes.append(change)
                if len(changes) >= limit:
                    break
        return tuple(changes)

    def acknowledge(
        self, change: BronzeWeatherChange, *, silver_snapshot_id: int,
        orchestrator_run_id: str | None = None, event: dict[str, object] | None = None,
    ) -> None:
        key = self._receipt_key(change.change_id)
        if not self.object_store.exists(key):
            self._write(key, {
                "change_id": change.change_id, "silver_snapshot_id": silver_snapshot_id,
                "orchestrator_run_id": orchestrator_run_id, "event": event,
            })
        self.object_store.delete(self._pending_key(change.change_id))

    def replay_event(self, change_id: str, *, orchestrator_run_id: str) -> dict[str, object] | None:
        receipt = self._read_receipt(change_id)
        if receipt is None or receipt.get("orchestrator_run_id") != orchestrator_run_id:
            return None
        return receipt.get("event")

    def published_event(self, change_id: str) -> dict[str, object] | None:
        """Read an acknowledged Silver update independently of Airflow asset delivery."""
        receipt = self._read_receipt(change_id)
        if receipt is None or (event := receipt.get("event")) is None:
            return None
        snapshot_id = receipt.get("silver_snapshot_id")
        if (
            not isinstance(event, dict)
            or event.get("change_id") != change_id
            or type(snapshot_id) is not int
            or snapshot_id <= 0
            or event.get("silver_snapshot_id") != snapshot_id
            or not all(isinstance(event.get(field), str) and event[field] for field in ("source_id", "source_product"))
        ):
            raise ValueError("Silver weather receipt event does not match its publication")
        valid_times = event.get("valid_times")
        if not isinstance(valid_times, list) or not all(
            isinstance(value, str) and datetime.fromisoformat(value).utcoffset() is not None
            for value in valid_times
        ):
            raise ValueError("Silver weather receipt has invalid valid times")
        return event

    def _read_receipt(self, change_id: str) -> dict[str, object] | None:
        if re.fullmatch(r"[a-f0-9]{64}", change_id) is None:
            raise ValueError("invalid Bronze weather change ID")
        key = self._receipt_key(change_id)
        if not self.object_store.exists(key):
            return None
        receipt = json.loads(self.object_store.read(key))
        if not isinstance(receipt, dict) or receipt.get("change_id") != change_id:
            raise ValueError("Silver weather receipt identity mismatch")
        return receipt
