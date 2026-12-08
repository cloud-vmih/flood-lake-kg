"""Guarded lifecycle transitions for transient dynamic Raw objects."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Protocol

from flashflood_data.pipelines.weather_ingest.models import (
    ObjectLifecycleRow,
    RetentionClass,
)


class _LifecycleBackend(Protocol):
    def get_meta_row(self, identifier, key): ...

    def get_meta_rows(self, identifier, key_field, values): ...

    def get_keyed_rows(self, identifier, key): ...

    def upsert_meta_row(self, identifier, key_fields, row): ...

    def upsert_meta_rows(self, identifier, key_fields, rows): ...


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("lifecycle timestamps must be timezone-aware")
    return value.astimezone(UTC)


class ObjectLifecycleStore:
    """Persist current storage state while keeping source-object provenance immutable."""

    IDENTIFIER = ("meta", "object_lifecycle")
    KEY_FIELDS = ("object_id",)

    def __init__(self, store: _LifecycleBackend) -> None:
        self.store = store

    def _load(self, object_id: str) -> ObjectLifecycleRow:
        row = self.store.get_meta_row(self.IDENTIFIER, {"object_id": object_id})
        if row is None:
            raise KeyError(f"object lifecycle does not exist: {object_id}")
        return ObjectLifecycleRow.model_validate(row)

    def _save(self, row: ObjectLifecycleRow) -> int:
        return self.store.upsert_meta_row(
            self.IDENTIFIER, self.KEY_FIELDS, row.model_dump(mode="python")
        )

    def register(
        self,
        object_id: str,
        retention_class: RetentionClass,
        published_at: datetime,
        run_id: str,
    ) -> int:
        """Create the initial state, or reuse the exact retention policy on retry."""
        return self._save(self._registration_row(object_id, retention_class, published_at, run_id))

    def register_many(
        self,
        entries: Sequence[tuple[str, RetentionClass, datetime, str]],
    ) -> int:
        """Register one Raw batch in a single keyed Iceberg commit."""
        if not entries:
            raise ValueError("lifecycle registration batch cannot be empty")
        existing_rows = self.store.get_meta_rows(
            self.IDENTIFIER, "object_id", [object_id for object_id, *_ in entries]
        )
        existing: dict[str, dict[str, object]] = {}
        for row in existing_rows:
            object_id = str(row["object_id"])
            if object_id in existing:
                raise ValueError(f"duplicate existing object lifecycle: {object_id}")
            existing[object_id] = row
        rows: list[dict[str, object]] = []
        for object_id, retention_class, published_at, run_id in entries:
            rows.append(
                self._registration_row_from_existing(
                    object_id, retention_class, published_at, run_id, existing.get(object_id)
                ).model_dump(mode="python")
            )
        return self.store.upsert_meta_rows(self.IDENTIFIER, self.KEY_FIELDS, rows)

    def _registration_row(
        self,
        object_id: str,
        retention_class: RetentionClass,
        published_at: datetime,
        run_id: str,
    ) -> ObjectLifecycleRow:
        existing = self.store.get_meta_row(self.IDENTIFIER, {"object_id": object_id})
        return self._registration_row_from_existing(
            object_id, retention_class, published_at, run_id, existing
        )

    @staticmethod
    def _registration_row_from_existing(
        object_id: str,
        retention_class: RetentionClass,
        published_at: datetime,
        run_id: str,
        existing: dict[str, object] | None,
    ) -> ObjectLifecycleRow:
        if not object_id or not run_id:
            raise ValueError("lifecycle registration requires object and run IDs")
        published_at = _utc(published_at)
        expires_at = published_at + timedelta(days=7) if retention_class == "transient_7d" else None
        if existing is not None:
            current = ObjectLifecycleRow.model_validate(existing)
            if current.retention_class != retention_class or current.expires_at != expires_at:
                raise ValueError(f"conflicting lifecycle policy for object: {object_id}")
            return current
        return ObjectLifecycleRow(
            object_id=object_id,
            retention_class=retention_class,
            storage_status="available",
            expires_at=expires_at,
            bronze_snapshot_id=None,
            quality_status="pending",
            lineage_edge_id=None,
            deleted_at=None,
            last_checked_at=published_at,
            reason=None,
        )

    def mark_bronze_evidence(
        self,
        object_id: str,
        snapshot_id: int,
        quality_status: str,
        lineage_edge_id: str,
        checked_at: datetime,
    ) -> int:
        """Attach the three proofs required before a transient payload may expire."""
        return self._save(
            self._bronze_evidence_row(
                object_id,
                snapshot_id,
                quality_status,
                lineage_edge_id,
                checked_at,
            )
        )

    def mark_bronze_evidence_many(
        self,
        entries: Sequence[tuple[str, int, str, str, datetime]],
    ) -> int:
        """Attach per-object Bronze evidence for one published batch in one commit."""
        if not entries:
            raise ValueError("Bronze lifecycle evidence batch cannot be empty")
        object_ids = [object_id for object_id, *_ in entries]
        if len(set(object_ids)) != len(object_ids):
            raise ValueError("duplicate object lifecycle in Bronze evidence batch")
        existing_rows = self.store.get_meta_rows(self.IDENTIFIER, "object_id", object_ids)
        existing: dict[str, ObjectLifecycleRow] = {}
        for row in existing_rows:
            current = ObjectLifecycleRow.model_validate(row)
            if current.object_id in existing:
                raise ValueError(f"duplicate existing object lifecycle: {current.object_id}")
            existing[current.object_id] = current
        rows = []
        for object_id, snapshot_id, quality_status, lineage_edge_id, checked_at in entries:
            current = existing.get(object_id)
            if current is None:
                raise KeyError(f"object lifecycle does not exist: {object_id}")
            rows.append(
                self._bronze_evidence_row_from_current(
                    current, snapshot_id, quality_status, lineage_edge_id, checked_at
                ).model_dump(mode="python")
            )
        return self.store.upsert_meta_rows(self.IDENTIFIER, self.KEY_FIELDS, rows)

    def _bronze_evidence_row(
        self,
        object_id: str,
        snapshot_id: int,
        quality_status: str,
        lineage_edge_id: str,
        checked_at: datetime,
    ) -> ObjectLifecycleRow:
        current = self._load(object_id)
        return self._bronze_evidence_row_from_current(
            current, snapshot_id, quality_status, lineage_edge_id, checked_at
        )

    @staticmethod
    def _bronze_evidence_row_from_current(
        current: ObjectLifecycleRow,
        snapshot_id: int,
        quality_status: str,
        lineage_edge_id: str,
        checked_at: datetime,
    ) -> ObjectLifecycleRow:
        if current.storage_status == "expired":
            raise ValueError("cannot attach Bronze evidence to an expired object")
        if snapshot_id < 0 or not lineage_edge_id:
            raise ValueError("Bronze lifecycle evidence is incomplete")
        if quality_status not in {"passed", "warning", "failed"}:
            raise ValueError("unsupported lifecycle quality status")
        return current.model_copy(
            update={
                "bronze_snapshot_id": snapshot_id,
                "quality_status": quality_status,
                "lineage_edge_id": lineage_edge_id,
                "last_checked_at": _utc(checked_at),
                "reason": None,
            }
        )

    def eligible(self, now: datetime) -> tuple[ObjectLifecycleRow, ...]:
        """Return and mark transient rows whose time and Bronze evidence gates pass."""
        now = _utc(now)
        candidates = self.store.get_keyed_rows(self.IDENTIFIER, {"retention_class": "transient_7d"})
        eligible: list[ObjectLifecycleRow] = []
        for document in candidates:
            row = ObjectLifecycleRow.model_validate(document)
            if (
                row.storage_status == "expired"
                or row.expires_at is None
                or row.expires_at > now
                or row.bronze_snapshot_id is None
                or row.quality_status not in {"passed", "warning"}
                or not row.lineage_edge_id
            ):
                continue
            marked = row.model_copy(
                update={
                    "storage_status": "eligible_for_expiry",
                    "last_checked_at": now,
                    "reason": None,
                }
            )
            self._save(marked)
            eligible.append(marked)
        return tuple(sorted(eligible, key=lambda item: item.object_id))

    def expired_object_ids(self, object_ids) -> set[str]:
        """Return candidate IDs whose Raw payload has already been deleted."""
        requested = set(map(str, object_ids))
        if not requested:
            return set()
        rows = self.store.get_keyed_rows(self.IDENTIFIER, {"storage_status": "expired"})
        return {str(row["object_id"]) for row in rows if str(row["object_id"]) in requested}

    def is_expired(self, object_id: str) -> bool:
        row = self.store.get_meta_row(self.IDENTIFIER, {"object_id": object_id})
        return row is not None and row["storage_status"] == "expired"

    def mark_expired(self, object_id: str, deleted_at: datetime) -> int:
        """Confirm the Raw payload is absent after a successful object-store delete."""
        current = self._load(object_id)
        if current.storage_status not in {"eligible_for_expiry", "delete_failed"}:
            raise ValueError("object is not eligible for expiry")
        deleted_at = _utc(deleted_at)
        return self._save(
            current.model_copy(
                update={
                    "storage_status": "expired",
                    "deleted_at": deleted_at,
                    "last_checked_at": deleted_at,
                    "reason": None,
                }
            )
        )

    def mark_delete_failed(self, object_id: str, checked_at: datetime, reason: str) -> int:
        """Record a retryable deletion failure without dropping Bronze evidence."""
        current = self._load(object_id)
        if current.storage_status not in {"eligible_for_expiry", "delete_failed"}:
            raise ValueError("object is not eligible for deletion")
        if not reason:
            raise ValueError("delete failure requires a reason")
        return self._save(
            current.model_copy(
                update={
                    "storage_status": "delete_failed",
                    "last_checked_at": _utc(checked_at),
                    "reason": reason,
                }
            )
        )
