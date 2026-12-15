"""Guarded lifecycle transitions for transient dynamic Raw objects."""

from collections.abc import Mapping, Sequence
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


def _can_expire(row: ObjectLifecycleRow, now: datetime) -> bool:
    return (
        row.retention_class == "transient_7d"
        and row.storage_status != "expired"
        and row.expires_at is not None
        and row.expires_at <= now
        and row.bronze_snapshot_id is not None
        and row.quality_status in {"passed", "warning"}
        and bool(row.lineage_edge_id)
    )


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

    def expiry_candidates(self, now: datetime) -> tuple[str, ...]:
        """Read expired-retention candidates before resolving their owning source."""
        now = _utc(now)
        candidates = self.store.get_keyed_rows(self.IDENTIFIER, {"retention_class": "transient_7d"})
        rows = (ObjectLifecycleRow.model_validate(document) for document in candidates)
        return tuple(sorted(row.object_id for row in rows if _can_expire(row, now)))

    def mark_eligible(self, object_ids: Sequence[str], now: datetime) -> tuple[str, ...]:
        """Persist the first expiry attempt for a source's candidates in one write."""
        if not object_ids:
            return ()
        checked_at = _utc(now)
        documents = self.store.get_meta_rows(self.IDENTIFIER, "object_id", object_ids)
        candidates = [ObjectLifecycleRow.model_validate(document) for document in documents]
        eligible = [row for row in candidates if _can_expire(row, checked_at)]
        rows = [
            row.model_copy(update={
                "storage_status": "eligible_for_expiry",
                "last_checked_at": checked_at,
                "reason": None,
            }).model_dump(mode="python")
            for row in eligible
            if row.storage_status == "available"
        ]
        if rows:
            self.store.upsert_meta_rows(self.IDENTIFIER, self.KEY_FIELDS, rows)
        return tuple(sorted(row.object_id for row in eligible))

    def expired_object_ids(self, object_ids) -> set[str]:
        """Return candidate IDs whose Raw payload has already been deleted."""
        requested = set(map(str, object_ids))
        if not requested:
            return set()
        if len(requested) <= 512:
            rows = self.store.get_meta_rows(self.IDENTIFIER, "object_id", sorted(requested))
            return {str(row["object_id"]) for row in rows if row["storage_status"] == "expired"}
        rows = self.store.get_keyed_rows(self.IDENTIFIER, {"storage_status": "expired"})
        return {str(row["object_id"]) for row in rows if str(row["object_id"]) in requested}

    def is_expired(self, object_id: str) -> bool:
        row = self.store.get_meta_row(self.IDENTIFIER, {"object_id": object_id})
        return row is not None and row["storage_status"] == "expired"

    def record_expiry_results(self, outcomes: Mapping[str, str | None], now: datetime) -> None:
        """Commit confirmed deletions and retryable failures together."""
        if not outcomes:
            return
        checked_at = _utc(now)
        documents = self.store.get_meta_rows(self.IDENTIFIER, "object_id", tuple(outcomes))
        current_rows = {
            row["object_id"]: ObjectLifecycleRow.model_validate(row) for row in documents
        }
        rows = []
        for object_id, reason in outcomes.items():
            current = current_rows[object_id]
            if current.storage_status not in {"eligible_for_expiry", "delete_failed"}:
                raise ValueError("object is not eligible for expiry")
            rows.append(current.model_copy(update={
                "storage_status": "expired" if reason is None else "delete_failed",
                "deleted_at": checked_at if reason is None else None,
                "last_checked_at": checked_at,
                "reason": reason,
            }).model_dump(mode="python"))
        self.store.upsert_meta_rows(self.IDENTIFIER, self.KEY_FIELDS, rows)
