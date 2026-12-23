"""Immutable Raw publication for dynamic weather provider objects."""

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from time import perf_counter
from typing import Protocol

from flashflood_data.pipelines.static_landing.models import (
    LandingManifest,
    SourceObjectRow,
)
from flashflood_data.pipelines.weather_ingest.live import TRANSPORT_OPTIONS
from flashflood_data.pipelines.weather_ingest.models import (
    PublishedWeatherObject,
    RetentionClass,
    ScopedWeatherObject,
)
from flashflood_data.pipelines.weather_ingest.planner import matches_legacy_gsmap_rate_options
from flashflood_data.pipelines.weather_ingest.subset import validate_scoped_payload
from flashflood_data.shared.contracts import PublishedObject
from flashflood_data.storage.object_store import ObjectConflict, ObjectPublisher

_LOGGER = logging.getLogger(__name__)
_PUBLISH_PHASES = (
    "prepare_objects",
    "inventory_commit",
    "lifecycle_commit",
    "attempts_commit",
)


@contextmanager
def _time_phase(timings: dict[str, float], phase: str) -> Iterator[None]:
    started = perf_counter()
    try:
        yield
    finally:
        timings[phase] += perf_counter() - started


class _Inventory(Protocol):
    def register_many(self, rows): ...


class _Meta(Protocol):
    def record_attempt(self, **values): ...

    def record_attempts(self, rows): ...


class _Lifecycle(Protocol):
    def is_expired(self, object_id: str) -> bool: ...

    def register(
        self,
        object_id: str,
        retention_class: RetentionClass,
        published_at: datetime,
        run_id: str,
    ) -> int: ...

    def register_many(self, entries): ...


def _checksum(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _utc_text(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def weather_object_selection(scoped: ScopedWeatherObject, checksum: str) -> dict[str, object]:
    """Build the parser selection shared by registered and local weather objects."""
    planned = scoped.planned
    selection = {
        "stream_id": planned.stream_id,
        "window_start": _utc_text(planned.window.start),
        "window_end": _utc_text(planned.window.end),
        "variables": list(planned.variables),
        "spatial_scope_id": scoped.spatial_scope_id,
        "source_grid_version": scoped.source_grid_version,
        "cell_count": len(scoped.cell_indices),
        "source_cycle_id": planned.source_cycle_id,
        "source_revision": (
            planned.source_revision
            if planned.source_revision > 0
            else int(checksum[:8], 16) & 0x7FFFFFFF
        ),
        "options": {
            key: value for key, value in planned.options.items() if key not in TRANSPORT_OPTIONS
        },
    }
    if scoped.cell_selection_digest is not None:
        selection.update(
            {
                "cell_selection_digest": scoped.cell_selection_digest,
                "selection_version": scoped.selection_version,
                "required_cell_count": scoped.required_cell_count,
                "cell_indices": list(scoped.cell_indices),
            }
        )
    if planned.repair_plan_checksum is not None:
        selection["coverage_repair"] = {
            "plan_checksum": planned.repair_plan_checksum,
            "previous_object_id": planned.repair_object_id,
            "action": planned.repair_action,
        }
    return selection


@dataclass(frozen=True)
class _PreparedPublication:
    scoped: ScopedWeatherObject
    row: SourceObjectRow
    started_at: datetime
    published_at: datetime
    reused: bool


class WeatherLandingService:
    """Publish one fetched response and register its immutable Raw identity."""

    def __init__(
        self,
        *,
        publisher: ObjectPublisher,
        inventory: _Inventory,
        meta: _Meta,
        lifecycle: _Lifecycle,
        retention_class: RetentionClass,
        license_id: str,
    ) -> None:
        self.publisher = publisher
        self.inventory = inventory
        self.meta = meta
        self.lifecycle = lifecycle
        self.retention_class = retention_class
        self.license_id = license_id

    @staticmethod
    def _object_id(scoped: ScopedWeatherObject, checksum: str) -> str:
        identity = (
            f"{scoped.planned.source_id}\0{scoped.planned.source_version}\0"
            f"{scoped.planned.asset_id}\0{checksum}"
        )
        return sha256(identity.encode("utf-8")).hexdigest()

    @staticmethod
    def _prefix(scoped: ScopedWeatherObject, checksum: str) -> str:
        when = scoped.planned.window.start.astimezone(UTC)
        return "/".join(
            (
                "weather",
                scoped.planned.source_id,
                scoped.planned.product,
                when.strftime("%Y"),
                when.strftime("%m"),
                when.strftime("%d"),
                scoped.planned.asset_id,
                checksum,
            )
        )

    def _prepare_publication(
        self, scoped: ScopedWeatherObject, *, run_id: str
    ) -> _PreparedPublication:
        """Publish immutable bytes and build the row for a later batch commit."""
        started = datetime.now(UTC)
        planned = scoped.planned
        if planned.spatial_scope_id != scoped.spatial_scope_id:
            raise ValueError("planned and scoped weather AOI identities do not match")
        checksum = _checksum(scoped.path)
        if checksum != scoped.scoped_payload_checksum:
            raise ValueError("scoped weather payload checksum changed before publication")
        if scoped.path.stat().st_size != scoped.scoped_payload_size_bytes:
            raise ValueError("scoped weather payload size changed before publication")
        if scoped.cell_selection_digest is not None or planned.cell_selection_digest is not None:
            validate_scoped_payload(
                scoped.path, scoped.media_type, scoped.cell_indices, planned.variables
            )
        prefix = self._prefix(scoped, checksum)
        object_id = self._object_id(scoped, checksum)
        object_key = f"{prefix}/{scoped.filename}"
        expired = planned.source_id == "pdir_now" and self.lifecycle.is_expired(object_id)
        if expired:
            # An identical recheck can reuse the durable manifest without reviving Raw bytes.
            payload = PublishedObject(
                object_key=object_key, object_uri=f"s3://{self.publisher.bucket}/{object_key}",
                media_type=scoped.media_type, checksum=checksum,
                size_bytes=scoped.scoped_payload_size_bytes, reused=True,
            )
        else:
            payload = self.publisher.publish_file(
                scoped.path, final_key=object_key, run_id=run_id, media_type=scoped.media_type,
            )
        selection = weather_object_selection(scoped, checksum)
        expected_manifest = LandingManifest(
            object_id=object_id,
            asset_id=planned.asset_id,
            source_id=planned.source_id,
            source_version=planned.source_version,
            source_type="dynamic",
            product=planned.product,
            media_type=scoped.media_type,
            selection=selection,
            source_uri=scoped.source_uri,
            request_fingerprint=planned.request_fingerprint,
            license_id=self.license_id,
            retrieval_run_id=run_id,
            retrieved_at=scoped.retrieved_at,
            source_valid_time=_utc_text(planned.window.start),
            object_uri=payload.object_uri,
            size_bytes=payload.size_bytes,
            checksum=payload.checksum,
            source_archive_checksum=scoped.provider_payload_checksum,
            source_archive_size_bytes=scoped.provider_payload_size_bytes,
            provider_metadata={
                **dict(scoped.provider_metadata),
                **{
                    key: planned.options[key]
                    for key in ("provider_first_seen_at", "provider_listing_revision")
                    if key in planned.options
                },
                **(
                    {
                        "supersedes_object_id": planned.repair_object_id,
                        "coverage_repair_plan_checksum": planned.repair_plan_checksum,
                    }
                    if planned.repair_object_id is not None
                    else {}
                ),
                "provider_available_at": _utc_text(scoped.available_at),
                "provider_payload_checksum": scoped.provider_payload_checksum,
                "provider_payload_size_bytes": scoped.provider_payload_size_bytes,
            },
        )
        manifest_key = f"{prefix}/{scoped.filename}.manifest.json"
        existing = self.publisher.find_existing(manifest_key, "application/json")
        if existing is None and expired:
            raise ObjectConflict(f"missing durable manifest for expired weather object: {object_id}")
        if existing is not None:
            stored = LandingManifest.model_validate_json(self.publisher.read_existing(manifest_key))
            for field in (
                "object_id",
                "asset_id",
                "source_id",
                "source_version",
                "product",
                "object_uri",
                "size_bytes",
                "checksum",
            ):
                if getattr(stored, field) != getattr(expected_manifest, field):
                    raise ObjectConflict(f"immutable weather manifest conflict: {manifest_key}")
            if stored.request_fingerprint != expected_manifest.request_fingerprint:
                legacy_selection = dict(stored.selection)
                legacy_options = legacy_selection.get("options")
                if (
                    planned.source_id != "gsmap"
                    or not isinstance(legacy_options, dict)
                    or not matches_legacy_gsmap_rate_options(legacy_options, planned.options)
                ):
                    raise ObjectConflict(f"immutable weather manifest conflict: {manifest_key}")
                legacy_selection["options"] = dict(planned.options)
                if json.dumps(legacy_selection, sort_keys=True) != json.dumps(
                    selection, sort_keys=True
                ):
                    raise ObjectConflict(f"immutable weather manifest conflict: {manifest_key}")
            manifest = stored
            published_manifest = existing
        else:
            manifest = expected_manifest
            manifest_path = scoped.path.parent / f"manifest-{scoped.filename}.json"
            manifest_path.write_text(manifest.model_dump_json(), encoding="utf-8")
            try:
                published_manifest = self.publisher.publish_file(
                    manifest_path,
                    final_key=manifest_key,
                    run_id=run_id,
                    media_type="application/json",
                )
            finally:
                manifest_path.unlink(missing_ok=True)
        row = SourceObjectRow(
            object_id=object_id,
            asset_id=planned.asset_id,
            source_id=planned.source_id,
            source_version=planned.source_version,
            source_type="dynamic",
            product=planned.product,
            object_uri=payload.object_uri,
            manifest_uri=published_manifest.object_uri,
            media_type=scoped.media_type,
            size_bytes=payload.size_bytes,
            checksum=payload.checksum,
            source_uri=scoped.source_uri,
            provider_issued_at=_utc_text(scoped.provider_issued_at),
            model_run_time=_utc_text(planned.model_run_time),
            valid_time=_utc_text(planned.window.start),
            available_at=(
                _utc_text(manifest.retrieved_at)
                if planned.source_id == "pdir_now"
                else manifest.provider_metadata.get("provider_available_at") or _utc_text(scoped.available_at)
            ),
            retrieved_at=manifest.retrieved_at,
            first_seen_at=manifest.retrieved_at,
            ingest_run_id=run_id,
            selection_json=json.dumps(manifest.selection, sort_keys=True, separators=(",", ":")),
            provider_metadata_json=json.dumps(
                dict(manifest.provider_metadata), sort_keys=True, separators=(",", ":")
            ),
        )
        return _PreparedPublication(
            scoped=scoped,
            row=row,
            started_at=started,
            published_at=manifest.retrieved_at,
            reused=payload.reused,
        )

    def stage_live_object(self, scoped: ScopedWeatherObject, *, run_id: str) -> SourceObjectRow:
        """Write the canonical Raw payload and manifest before the archival writer runs."""
        return self._prepare_publication(scoped, run_id=run_id).row

    def publish_many(
        self,
        scoped_objects: list[ScopedWeatherObject],
        *,
        run_id: str,
        attempt_no: int = 1,
    ) -> tuple[PublishedWeatherObject, ...]:
        """Publish one mapped batch and commit its shared Iceberg rows once."""
        if not scoped_objects:
            return ()
        prepared: list[_PreparedPublication] = []
        current = scoped_objects[0]
        started = datetime.now(UTC)
        batch_started = perf_counter()
        timings = {phase: 0.0 for phase in _PUBLISH_PHASES}
        status = "failed"
        try:
            with _time_phase(timings, "prepare_objects"):
                for current in scoped_objects:
                    started = datetime.now(UTC)
                    prepared.append(self._prepare_publication(current, run_id=run_id))
            entries = [
                (item.row.object_id, self.retention_class, item.published_at, run_id)
                for item in prepared
            ]
            if current.planned.source_id == "pdir_now":
                # Once inventory makes an object discoverable, Bronze needs its lifecycle row.
                with _time_phase(timings, "lifecycle_commit"):
                    self.lifecycle.register_many(entries)
            with _time_phase(timings, "inventory_commit"):
                batch = self.inventory.register_many([item.row for item in prepared])
            if current.planned.source_id != "pdir_now":
                with _time_phase(timings, "lifecycle_commit"):
                    self.lifecycle.register_many(entries)
            ended_at = datetime.now(UTC)
            with _time_phase(timings, "attempts_commit"):
                self.meta.record_attempts(
                    [
                        {
                            "ingest_run_id": run_id,
                            "source_id": item.scoped.planned.source_id,
                            "asset_id": item.scoped.planned.asset_id,
                            "attempt_no": attempt_no,
                            "request_fingerprint": item.scoped.planned.request_fingerprint,
                            "status": "succeeded",
                            "started_at": item.started_at,
                            "ended_at": ended_at,
                            "http_status": None,
                            "error_code": None,
                        }
                        for item in prepared
                    ]
                )
            results = tuple(
                PublishedWeatherObject(
                    source_id=item.scoped.planned.source_id,
                    stream_id=item.scoped.planned.stream_id,
                    product=item.scoped.planned.product,
                    object_id=item.row.object_id,
                    asset_id=item.scoped.planned.asset_id,
                    window=item.scoped.planned.window,
                    object_uri=item.row.object_uri,
                    snapshot_id=batch.snapshot_id,
                    reused=item.reused,
                )
                for item in prepared
            )
            status = "succeeded"
            return results
        except Exception as error:
            self.meta.record_attempt(
                ingest_run_id=run_id,
                source_id=current.planned.source_id,
                asset_id=current.planned.asset_id,
                attempt_no=attempt_no,
                request_fingerprint=current.planned.request_fingerprint,
                status="failed",
                started_at=started,
                ended_at=datetime.now(UTC),
                error_code=type(error).__name__,
            )
            raise
        finally:
            metrics = {
                "object_count": len(scoped_objects),
                "prepared_count": len(prepared),
                "reused_count": sum(item.reused for item in prepared),
                "phase_seconds": {phase: round(timings[phase], 3) for phase in _PUBLISH_PHASES},
            }
            _LOGGER.info(
                "weather_raw_publish_timings source_id=%s run_id=%s status=%s "
                "total_seconds=%.3f metrics_json=%s",
                current.planned.source_id,
                run_id,
                status,
                perf_counter() - batch_started,
                json.dumps(metrics, sort_keys=True),
            )

    def publish_and_register(
        self, scoped: ScopedWeatherObject, *, run_id: str, attempt_no: int = 1
    ) -> PublishedWeatherObject:
        """Publish one object through the same batched commit path used by Airflow."""
        return self.publish_many([scoped], run_id=run_id, attempt_no=attempt_no)[0]
