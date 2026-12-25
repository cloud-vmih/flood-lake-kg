"""Keyed Iceberg writes shared by raw-Meta and Bronze pipelines."""

import json
import logging
from collections.abc import Iterable, Mapping, Sequence
from itertools import chain
from random import uniform
from time import sleep
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
    NoSuchTableError,
    RESTError,
)
from pyiceberg.expressions import And, EqualTo, In, Or
from pyiceberg.types import BooleanType, DoubleType, ListType, LongType, StringType, TimestamptzType

from flashflood_data.core.disk_index import DiskUniqueIndex
from flashflood_data.shared.iceberg_maintenance import (
    MANIFEST_MERGE_PROPERTY,
    WEATHER_MANIFEST_TABLES,
)
from flashflood_data.storage.iceberg_schemas import BRONZE_KEYS, table_schema

_LOG = logging.getLogger(__name__)
_SHARED_META_TABLES = {"pipeline_runs", "lineage_edges", "object_lifecycle"}
_SUCCESS_STATUSES = {"succeeded", "succeeded_with_warning"}


def _filter(key: Mapping[str, Any]) -> EqualTo | And:
    clauses = [EqualTo(name, value) for name, value in key.items()]
    if not clauses:
        raise ValueError("Iceberg key cannot be empty")
    result = clauses[0]
    for clause in clauses[1:]:
        result = And(result, clause)
    return result


def _filters(keys: Sequence[Mapping[str, Any]]) -> EqualTo | And | Or:
    if not keys:
        raise ValueError("Iceberg key batch cannot be empty")
    expressions = [_filter(key) for key in keys]
    while len(expressions) > 1:
        expressions = [
            Or(expressions[index], expressions[index + 1])
            if index + 1 < len(expressions)
            else expressions[index]
            for index in range(0, len(expressions), 2)
        ]
    return expressions[0]


def _snapshot_id(table: Any) -> int:
    table.refresh()
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise RuntimeError("Iceberg write has no committed snapshot")
    return int(snapshot.snapshot_id)


def _canonical_rows(rows: Sequence[dict[str, Any]], keys: tuple[str, ...]) -> list[dict[str, Any]]:
    return sorted(
        ({name: value for name, value in row.items() if name != "ingest_run_id"} for row in rows),
        key=lambda row: tuple(str(row[name]) for name in keys),
    )


class IcebergTableStore:
    """Create contract tables and replace one logical key in one Iceberg transaction."""

    def __init__(self, catalog: Catalog) -> None:
        self.catalog = catalog

    def ensure_table(self, identifier: tuple[str, str]) -> Any:
        schema = table_schema(identifier)
        properties = {"format-version": "2", "write.format.default": "parquet"}
        if identifier in WEATHER_MANIFEST_TABLES:
            properties[MANIFEST_MERGE_PROPERTY] = "true"
        self.catalog.create_namespace_if_not_exists((identifier[0],))
        table = self.catalog.create_table_if_not_exists(
            identifier,
            schema=schema,
            properties=properties,
        )
        if identifier[1] == "osm_feature_raw":
            self._ensure_osm_node_refs_column(table)
        elif identifier[1] == "river_crossing":
            self._ensure_crossing_waterway_columns(table)
        elif identifier == ("silver", "road_access_point"):
            self._ensure_access_catalog_columns(table)
        elif identifier == ("gold", "basin_flood_assessment"):
            self._ensure_assessment_reference_columns(table)
        elif identifier == ("meta", "risk_release_manifest"):
            self._ensure_nullable_columns(table, {
                "simulation_id": StringType(),
                "assessment_window_refs": StringType(),
            })
        elif identifier == ("gold", "basin_scs_cn_reference"):
            self._ensure_seasonal_reference_columns(table)
        return table

    @staticmethod
    def _ensure_access_catalog_columns(table: Any) -> None:
        columns = ("settlement_id", "settlement_version", "facility_id", "facility_version")
        for attempt in range(3):
            fields = {field.name: field for field in table.schema().fields}
            missing = [name for name in columns if name not in fields]
            if not missing:
                return
            try:
                with table.update_schema() as update:
                    for name in missing:
                        update.add_column(name, StringType())
                return
            except CommitFailedException:
                if attempt == 2:
                    raise
                table.refresh()

    @staticmethod
    def _ensure_seasonal_reference_columns(table: Any) -> None:
        reference_fields = {
            "reference_set_kind": StringType(),
            "source_profile_json": StringType(),
            "p95_mm": DoubleType(),
            "artifact_sha256": StringType(),
            "cn_build_version": StringType(),
            "independent_storm_count": LongType(),
            "tail_sample_count": LongType(),
            "tail_storm_count": LongType(),
            "stable_within_factor_two": BooleanType(),
            "quality_flags_json": StringType(),
            "selection_end": TimestamptzType(),
        }
        IcebergTableStore._ensure_nullable_columns(table, reference_fields)

    @staticmethod
    def _ensure_nullable_columns(table: Any, reference_fields: dict) -> None:
        for attempt in range(3):
            fields = {field.name: field for field in table.schema().fields}
            missing = []
            for name, field_type in reference_fields.items():
                field = fields.get(name)
                if field is None:
                    missing.append((name, field_type))
                elif field.required or field.field_type != field_type:
                    raise ValueError(f"incompatible Gold column: {name}")
            if not missing:
                return
            try:
                with table.update_schema() as update:
                    for name, field_type in missing:
                        update.add_column(name, field_type)
                return
            except CommitFailedException:
                if attempt == 2:
                    raise
                table.refresh()

    @staticmethod
    def _ensure_assessment_reference_columns(table: Any) -> None:
        """Evolve scoring evidence in metadata and keep the retained data snapshots."""
        reference_fields = {
            "rain_reference_mm": DoubleType(),
            "rain_ratio": DoubleType(),
            "rain_reference_id": StringType(),
            "moisture_reference_id": StringType(),
            "excess_threshold_ref_id": StringType(),
            "runoff_threshold_ref_id": StringType(),
            "simulation_id": StringType(),
        }
        for attempt in range(3):
            fields = {field.name: field for field in table.schema().fields}
            missing = []
            for name, field_type in reference_fields.items():
                field = fields.get(name)
                if field is None:
                    missing.append((name, field_type))
                elif field.required or field.field_type != field_type:
                    raise ValueError(f"incompatible Gold assessment column: {name}")
            obsolete = [name for name in ("excess_threshold_mm", "runoff_threshold_mm") if name in fields]
            if not missing and not obsolete:
                return
            try:
                with table.update_schema() as update:
                    for name, field_type in missing:
                        update.add_column(name, field_type)
                    for name in obsolete:
                        update.delete_column(name)
                return
            except CommitFailedException:
                if attempt == 2:
                    raise
                table.refresh()

    @staticmethod
    def _ensure_osm_node_refs_column(table: Any) -> None:
        """Add the nullable OSM field in place so legacy rows stay readable."""
        for attempt in range(3):
            field = next((f for f in table.schema().fields if f.name == "osm_node_refs"), None)
            if field is not None:
                kind = field.field_type
                if (
                    field.required
                    or not isinstance(kind, ListType)
                    or kind.element_type != LongType()
                    or kind.element_required
                ):
                    raise ValueError("incompatible Bronze osm_node_refs column")
                return
            try:
                with table.update_schema() as update:
                    update.add_column(
                        "osm_node_refs",
                        ListType(element_id=1, element_type=LongType(), element_required=False),
                    )
                return
            except CommitFailedException:
                if attempt == 2:
                    raise
                table.refresh()

    @staticmethod
    def _ensure_crossing_waterway_columns(table: Any) -> None:
        """Evolve the Crossing contract while preserving existing field IDs and rows."""
        waterway_columns = ("waterway_osm_id", "waterway_object_id")
        for attempt in range(3):
            fields = {field.name: field for field in table.schema().fields}
            reach = fields.get("river_reach_id")
            if reach is None or reach.field_type != StringType():
                raise ValueError("incompatible Crossing river_reach_id column")
            missing = []
            for name in waterway_columns:
                field = fields.get(name)
                if field is None:
                    missing.append(name)
                elif field.required or field.field_type != StringType():
                    raise ValueError(f"incompatible Crossing {name} column")
            if not reach.required and not missing:
                return
            try:
                with table.update_schema() as update:
                    if reach.required:
                        update.make_column_optional("river_reach_id")
                    for name in missing:
                        update.add_column(name, StringType())
                return
            except CommitFailedException:
                if attempt == 2:
                    raise
                table.refresh()

    def get_meta_row(
        self, identifier: tuple[str, str], key: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        """Return one logical Meta row, rejecting already duplicated keys."""
        if (identifier[0] != "meta" and not identifier[0].startswith("smoke_")) or identifier[1] == "source_objects":
            raise ValueError("get_meta_row requires a mutable Meta table")
        table = self.ensure_table(identifier)
        table.refresh()
        rows = table.scan(row_filter=_filter(key)).to_arrow().to_pylist()
        if len(rows) > 1:
            raise ValueError(f"duplicate existing Meta key in {identifier[1]}")
        return None if not rows else rows[0]

    def get_meta_rows(
        self, identifier: tuple[str, str], key_field: str, values: Sequence[Any]
    ) -> list[dict[str, Any]]:
        """Read one Meta batch by a single business-key field."""
        if (identifier[0] != "meta" and not identifier[0].startswith("smoke_")) or identifier[1] == "source_objects":
            raise ValueError("get_meta_rows requires a mutable Meta table")
        unique_values = tuple(dict.fromkeys(values))
        if not unique_values:
            return []
        table = self.ensure_table(identifier)
        table.refresh()
        return table.scan(row_filter=In(key_field, unique_values)).to_arrow().to_pylist()

    def get_keyed_rows(
        self, identifier: tuple[str, str], key: Mapping[str, Any], *,
        create_if_missing: bool = True,
    ) -> list[dict[str, Any]]:
        """Read rows from a mutable Meta or Silver table by a shared key prefix."""
        if (
            identifier[0] not in {"meta", "silver"}
            and not identifier[0].startswith("smoke_")
            and identifier not in {
                ("bronze", "openweather_minutely_forecast"),
                ("bronze", "openweather_15min_forecast"),
                ("bronze", "tomorrow_1min_forecast"),
            }
        ) or identifier == ("meta", "source_objects"):
            raise ValueError("keyed reads require a mutable Meta or Silver table")
        if create_if_missing:
            table = self.ensure_table(identifier)
            table.refresh()
        else:
            try:
                table = self.catalog.load_table(identifier)
            except NoSuchTableError:
                return []
        return table.scan(row_filter=_filter(key)).to_arrow().to_pylist()

    def replace_object_rows(
        self,
        identifier: tuple[str, str],
        object_id: str,
        rows: Sequence[Mapping[str, Any]],
    ) -> int:
        """Replace one raw object's parsed slice; identical reruns keep the snapshot."""
        if (identifier[0] != "bronze" and not identifier[0].startswith("smoke_")) or identifier[1] not in BRONZE_KEYS:
            raise ValueError("object replacement requires a Bronze contract table")
        keys = BRONZE_KEYS[identifier[1]]
        requested = [dict(row) for row in rows]
        if any(row.get("object_id") != object_id for row in requested):
            raise ValueError("every Bronze row must match the requested object_id")
        record_keys = [tuple(row.get(name) for name in keys) for row in requested]
        if any(None in key for key in record_keys) or len(set(record_keys)) != len(record_keys):
            raise ValueError("duplicate or missing Bronze business key in object batch")
        schema = table_schema(identifier)
        payload = pa.Table.from_pylist(requested, schema=schema)
        table = self.ensure_table(identifier)
        expression = EqualTo("object_id", object_id)
        table.refresh()
        stored = table.scan(row_filter=expression, limit=len(requested) + 1).to_arrow().to_pylist()
        if _canonical_rows(stored, keys) == _canonical_rows(payload.to_pylist(), keys):
            return _snapshot_id(table)
        table.overwrite(payload, overwrite_filter=expression)
        return _snapshot_id(table)

    def replace_object_batches(
        self,
        identifier: tuple[str, str],
        object_id: str,
        batches: Iterable[Sequence[Mapping[str, Any]]],
    ) -> tuple[int, int]:
        """Atomically replace one object's rows without materializing all batches."""
        if (identifier[0] != "bronze" and not identifier[0].startswith("smoke_")) or identifier[1] not in BRONZE_KEYS:
            raise ValueError("object replacement requires a Bronze contract table")
        nonempty = (batch for batch in batches if batch)
        first = next(nonempty, None)
        if first is None:
            raise ValueError("Bronze parse produced no rows")
        second = next(nonempty, None)
        if second is None:
            return self.replace_object_rows(identifier, object_id, first), len(first)
        ordered_batches = chain((first, second), nonempty)
        del first, second

        keys = BRONZE_KEYS[identifier[1]]
        schema = table_schema(identifier)
        table = self.ensure_table(identifier)
        table.refresh()
        count = 0
        with DiskUniqueIndex() as seen, table.transaction() as transaction:
            transaction.delete(EqualTo("object_id", object_id))
            for batch in ordered_batches:
                requested = [dict(row) for row in batch]
                if any(row.get("object_id") != object_id for row in requested):
                    raise ValueError("every Bronze row must match the requested object_id")
                identities = [tuple(row.get(name) for name in keys) for row in requested]
                if any(None in key for key in identities) or not seen.add_many([
                    json.dumps(key, default=str, separators=(",", ":")) for key in identities
                ]):
                    raise ValueError("duplicate or missing Bronze business key in object batch")
                transaction.append(pa.Table.from_pylist(requested, schema=schema))
                count += len(requested)
        return _snapshot_id(table), count

    def replace_objects_rows(
        self,
        identifier: tuple[str, str],
        object_ids: Sequence[str],
        rows: Sequence[Mapping[str, Any]],
    ) -> int:
        """Replace several complete raw-object slices in one Iceberg commit."""
        if (
            identifier[0] != "bronze" and not identifier[0].startswith("smoke_")
        ) or identifier[1] not in BRONZE_KEYS:
            raise ValueError("object replacement requires a Bronze contract table")
        requested_ids = tuple(object_ids)
        if not requested_ids or len(set(requested_ids)) != len(requested_ids):
            raise ValueError("requested Bronze object IDs must be non-empty and unique")
        requested = [dict(row) for row in rows]
        present_ids = {str(row.get("object_id")) for row in requested}
        if present_ids != set(requested_ids):
            raise ValueError("Bronze rows are required for every requested object")
        keys = ("object_id", *BRONZE_KEYS[identifier[1]])
        record_keys = [tuple(row.get(name) for name in keys) for row in requested]
        if any(None in key for key in record_keys) or len(set(record_keys)) != len(record_keys):
            raise ValueError("duplicate or missing Bronze business key in object batch")

        schema = table_schema(identifier)
        payload = pa.Table.from_pylist(requested, schema=schema)
        table = self.ensure_table(identifier)
        expression = (
            EqualTo("object_id", requested_ids[0])
            if len(requested_ids) == 1
            else In("object_id", requested_ids)
        )
        table.refresh()
        stored = table.scan(row_filter=expression).to_arrow().to_pylist()
        if _canonical_rows(stored, keys) == _canonical_rows(payload.to_pylist(), keys):
            return _snapshot_id(table)
        if not stored:
            table.append(payload)
            return _snapshot_id(table)
        with table.transaction() as transaction:
            transaction.delete(expression)
            transaction.append(payload)
        return _snapshot_id(table)

    def replace_object_partitions(
        self,
        identifier: tuple[str, str],
        accepted_by_object: Mapping[str, Sequence[Mapping[str, Any]]],
        blocked_object_ids: Sequence[str] = (),
    ) -> int | None:
        """Replace accepted object slices and remove explicitly blocked slices atomically."""
        if (
            identifier[0] != "bronze" and not identifier[0].startswith("smoke_")
        ) or identifier[1] not in BRONZE_KEYS:
            raise ValueError("object partition replacement requires a Bronze contract table")
        blocked = tuple(map(str, blocked_object_ids))
        accepted_ids = tuple(map(str, accepted_by_object))
        if not accepted_ids and not blocked:
            raise ValueError("object partition replacement cannot be empty")
        if len(set(blocked)) != len(blocked) or set(blocked) & set(accepted_ids):
            raise ValueError("accepted and blocked object IDs must be unique and disjoint")

        requested: list[dict[str, Any]] = []
        for object_id, object_rows in accepted_by_object.items():
            current = [dict(row) for row in object_rows]
            if not current or any(row.get("object_id") != object_id for row in current):
                raise ValueError("accepted object partitions require matching non-empty rows")
            requested.extend(current)
        keys = ("object_id", *BRONZE_KEYS[identifier[1]])
        record_keys = [tuple(row.get(name) for name in keys) for row in requested]
        if any(None in key for key in record_keys) or len(set(record_keys)) != len(record_keys):
            raise ValueError("duplicate or missing Bronze business key in object partitions")

        object_ids = (*accepted_ids, *blocked)
        expression = (
            EqualTo("object_id", object_ids[0])
            if len(object_ids) == 1
            else In("object_id", object_ids)
        )
        table = self.ensure_table(identifier)
        table.refresh()
        stored = table.scan(row_filter=expression).to_arrow().to_pylist()
        schema = table_schema(identifier)
        payload = pa.Table.from_pylist(requested, schema=schema)
        if _canonical_rows(stored, keys) == _canonical_rows(payload.to_pylist(), keys):
            snapshot = table.current_snapshot()
            return None if snapshot is None else int(snapshot.snapshot_id)
        if not stored:
            if not requested:
                return None
            table.append(payload)
            return _snapshot_id(table)
        if not requested:
            table.delete(expression)
            return _snapshot_id(table)
        with table.transaction() as transaction:
            transaction.delete(expression)
            transaction.append(payload)
        return _snapshot_id(table)

    def upsert_meta_row(
        self,
        identifier: tuple[str, str],
        key_fields: tuple[str, ...],
        row: Mapping[str, Any],
    ) -> int:
        """Upsert one Meta row by its full logical key, leaving other keys intact."""
        return self.upsert_meta_rows(identifier, key_fields, (row,))

    def upsert_meta_rows(
        self,
        identifier: tuple[str, str],
        key_fields: tuple[str, ...],
        rows: Sequence[Mapping[str, Any]],
    ) -> int:
        """Upsert many Meta keys in one Iceberg commit."""
        if (identifier[0] != "meta" and not identifier[0].startswith("smoke_")) or identifier[1] == "source_objects":
            raise ValueError("Meta upsert cannot replace source_objects")
        return self.upsert_keyed_rows(identifier, key_fields, rows)

    def upsert_quarantine_rows(
        self,
        identifier: tuple[str, str],
        key_fields: tuple[str, ...],
        rows: Sequence[Mapping[str, Any]],
    ) -> int:
        """Idempotently upsert evidence into a physical quarantine table."""
        if (
            identifier[0] != "quarantine"
            and not identifier[0].startswith("smoke_")
        ) or identifier[1] not in {"rejected_objects", "rejected_rows"}:
            raise ValueError("quarantine upsert requires a quarantine contract table")
        if not key_fields:
            raise ValueError("quarantine upsert key cannot be empty")
        if any(any(row.get(field) is None for field in key_fields) for row in rows):
            raise ValueError("quarantine upsert key cannot contain null")
        return self._upsert_keyed_rows(identifier, key_fields, rows)

    def upsert_keyed_rows(
        self,
        identifier: tuple[str, str],
        key_fields: tuple[str, ...],
        rows: Sequence[Mapping[str, Any]],
    ) -> int:
        """Upsert unique keys in a table configured for keyed writes."""
        if (
            identifier[0] not in {"meta", "silver"}
            and not identifier[0].startswith("smoke_")
            and identifier not in {
                ("bronze", "openweather_minutely_forecast"),
                ("bronze", "openweather_15min_forecast"),
                ("bronze", "tomorrow_1min_forecast"),
                ("gold", "forecast_rainfall_outlook"),
            }
        ) or identifier == ("meta", "source_objects"):
            raise ValueError("table is not configured for keyed upsert")
        return self._upsert_keyed_rows(identifier, key_fields, rows)

    def _upsert_keyed_rows(
        self,
        identifier: tuple[str, str],
        key_fields: tuple[str, ...],
        rows: Sequence[Mapping[str, Any]],
    ) -> int:
        requested = [dict(row) for row in rows]
        if not requested:
            raise ValueError("keyed upsert batch cannot be empty")
        keys = [{name: row[name] for name in key_fields} for row in requested]
        key_values = [tuple(key.values()) for key in keys]
        if len(set(key_values)) != len(key_values):
            raise ValueError(f"duplicate requested key in {identifier[1]}")
        schema = table_schema(identifier)
        payload = pa.Table.from_pylist(requested, schema=schema)
        payload_rows = payload.to_pylist()
        run_ids = (
            {row["pipeline_run_id"] for row in requested}
            if identifier[1] == "quality_results" and "pipeline_run_id" in key_fields
            else set()
        )
        run_scoped = len(run_ids) == 1
        attempt_groups = (
            {
                (row["ingest_run_id"], row["source_id"], row["attempt_no"])
                for row in requested
            }
            if identifier[1] == "ingest_attempts"
            and key_fields == ("ingest_run_id", "source_id", "asset_id", "attempt_no")
            else set()
        )
        # A batch's quality findings share one run. Keep the scan/overwrite
        # predicate bounded instead of OR-ing every six-column finding key.
        if run_scoped:
            expression = EqualTo("pipeline_run_id", next(iter(run_ids)))
        elif len(attempt_groups) == 1:
            ingest_run_id, source_id, attempt_no = next(iter(attempt_groups))
            expression = And(
                And(EqualTo("ingest_run_id", ingest_run_id), EqualTo("source_id", source_id)),
                And(
                    EqualTo("attempt_no", attempt_no),
                    In("asset_id", tuple(row["asset_id"] for row in requested)),
                ),
            )
        elif len(key_fields) == 1 and len(keys) > 1:
            expression = In(key_fields[0], tuple(key[key_fields[0]] for key in keys))
        else:
            expression = _filters(keys)
        table = self.ensure_table(identifier)
        last_error: CommitFailedException | None = None
        # Independent Airflow writers share these Meta tables even when their
        # data commits are serialized by different pools.
        shared_meta = identifier[0] == "meta" and identifier[1] in _SHARED_META_TABLES
        max_attempts = 6 if shared_meta else 3
        table_name = ".".join(identifier)
        for attempt in range(max_attempts):
            table.refresh()
            existing = table.scan(row_filter=expression).to_arrow().to_pylist()
            existing_keys = [tuple(row[name] for name in key_fields) for row in existing]
            if len(set(existing_keys)) != len(existing_keys):
                raise ValueError(f"duplicate existing key in {identifier[1]}")
            existing_by_key = {
                tuple(row[name] for name in key_fields): row for row in existing
            }
            payload_by_key = {
                tuple(row[name] for name in key_fields): row for row in payload_rows
            }
            if identifier[1] == "ingest_attempts":
                for key, row in payload_by_key.items():
                    stored = existing_by_key.get(key)
                    if (
                        stored is not None
                        and stored["status"] == row["status"] == "succeeded"
                        and stored["request_fingerprint"] == row["request_fingerprint"]
                    ):
                        # Fetch and Raw publication can report the same successful
                        # attempt. Its first audit row is already durable.
                        payload_by_key[key] = stored
            elif identifier == ("meta", "pipeline_runs"):
                for key, row in payload_by_key.items():
                    stored = existing_by_key.get(key)
                    if (
                        stored and stored["published_at"] is not None
                        and stored["status"] in _SUCCESS_STATUSES
                        and row["status"] not in _SUCCESS_STATUSES
                    ):
                        payload_by_key[key] = stored
            elif identifier == ("meta", "object_lifecycle"):
                for key, row in payload_by_key.items():
                    stored = existing_by_key.get(key)
                    if stored is None:
                        continue
                    if any(stored[field] != row[field] for field in ("retention_class", "expires_at")):
                        raise ValueError("conflicting lifecycle policy for object")
                    # A stale writer cannot revive Raw bytes already deleted by another worker.
                    if stored["storage_status"] == "expired" or stored["last_checked_at"] > row["last_checked_at"]:
                        payload_by_key[key] = stored
            changed = any(
                key in existing_by_key and existing_by_key[key] != row
                for key, row in payload_by_key.items()
            )
            missing = [
                row for key, row in payload_by_key.items() if key not in existing_by_key
            ]
            if not changed and not missing:
                return _snapshot_id(table)
            try:
                if changed:
                    replacement = pa.Table.from_pylist(list(payload_by_key.values()), schema=schema)
                    if run_scoped:
                        merged = {**existing_by_key, **payload_by_key}
                        replacement = pa.Table.from_pylist(list(merged.values()), schema=schema)
                    table.overwrite(replacement, overwrite_filter=expression)
                else:
                    table.append(pa.Table.from_pylist(missing, schema=schema))
            except CommitFailedException as error:
                last_error = error
                delay = (
                    uniform(0.1, 0.25) * 2**attempt
                    if shared_meta and attempt < max_attempts - 1 else 0.0
                )
                _LOG.warning(
                    "iceberg_write outcome=conflict table=%s attempt=%d max_attempts=%d delay_s=%.3f",
                    table_name, attempt + 1, max_attempts, delay,
                )
                if delay:
                    sleep(delay)
                continue
            except CommitStateUnknownException:
                if self._matches_after_unknown_commit(table, expression, key_fields, payload_by_key):
                    _LOG.info("iceberg_write outcome=reconciled table=%s", table_name)
                    # Use the refresh that was verified by the scan.
                    return int(table.current_snapshot().snapshot_id)
                _LOG.warning("iceberg_write outcome=unknown table=%s", table_name)
                raise
            return _snapshot_id(table)
        _LOG.error("iceberg_write outcome=exhausted table=%s max_attempts=%d", table_name, max_attempts)
        raise CommitFailedException(
            f"keyed upsert conflict after {max_attempts} attempts: {identifier[1]}"
        ) from last_error

    @staticmethod
    def _matches_after_unknown_commit(table, expression, key_fields, expected) -> bool:
        try:
            table.refresh()
            if table.current_snapshot() is None:
                return False
            rows = table.scan(row_filter=expression).to_arrow().to_pylist()
        except (RESTError, NoSuchTableError, OSError, RuntimeError, TypeError, ValueError):
            # Preserve the original commit exception when the catalog cannot verify its result.
            return False
        matched = set()
        for row in rows:
            key = tuple(row[field] for field in key_fields)
            if key not in expected:
                continue
            if key in matched or row != expected[key]:
                return False
            matched.add(key)
        return matched == expected.keys()
