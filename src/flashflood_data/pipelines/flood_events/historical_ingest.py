"""Local historical workbook → verified Raw → source-faithful Bronze.

Uses shared publication, inventory, keyed Bronze writes and repairable audit.
No location decisions, news crawling or Silver publication happen here.
"""

import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

from flashflood_data.catalog import sha256_file
from flashflood_data.pipelines.flood_events.bronze import parse_events
from flashflood_data.shared.contracts import SourceObjectRow
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.quality.quarantine import ObjectRejection, QuarantineRepository
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.shared.spark.quality import quality_rows
from flashflood_data.storage.object_store import ObjectPublisher

_TABLE = "bronze.historical_event_raw"
_MEDIA = {
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".xls": "application/vnd.ms-excel",
    ".csv": "text/csv",
}


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _hash(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


class HistoricalIngestConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    source_id: str = Field(pattern=r"^[A-Za-z0-9_+-]+$")
    source_version: str = Field(pattern=r"^[A-Za-z0-9_.+-]+$")
    asset_id: str = Field(pattern=r"^[A-Za-z0-9_+-]+$")
    license_id: str = Field(min_length=1)
    workbook: str
    parser_version: str = Field(min_length=1)
    quality_policy_path: str = "config/quality/bronze_historical_events.yaml"

    @field_validator("quality_policy_path")
    @classmethod
    def relative_policy(cls, value):
        path = Path(value)
        if path.is_absolute() or ".." in path.parts or path.suffix != ".yaml":
            raise ValueError("historical quality policy must be a relative YAML path")
        return value

    @field_validator("workbook")
    @classmethod
    def relative_workbook(cls, value):
        path = Path(value)
        if path.is_absolute() or ".." in path.parts or path.suffix.lower() not in _MEDIA:
            raise ValueError("historical workbook must be a relative XLSX/XLS/CSV path")
        return value


def load_historical_config(root):
    return HistoricalIngestConfig.model_validate(
        yaml.safe_load((root / "config/pipelines/flood_events/historical.yaml").read_text())
    )


class HistoricalEventIngest:
    def __init__(
        self,
        *,
        root,
        config,
        inventory,
        object_store,
        table_store,
        meta,
        raw_bucket="raw",
        quarantine=None,
    ):
        self.root, self.config = Path(root), config
        self.inventory, self.objects, self.tables, self.meta = (
            inventory,
            object_store,
            table_store,
            meta,
        )
        self.publisher = ObjectPublisher(object_store, raw_bucket)
        self.raw_bucket = raw_bucket
        self.catalog = table_store.catalog
        self.quarantine = quarantine or QuarantineRepository(table_store)
        self.policy = load_quality_policy(self.root / config.quality_policy_path)
        required = {
            "historical_raw_integrity": "fatal",
            "historical_source_schema": "fatal",
            "historical_non_event_rows_preserved": "warning",
        }
        self.rules = {rule.rule_id: rule for rule in self.policy.rules if rule.enabled}
        if (
            self.policy.layer != "bronze"
            or {k: r.severity for k, r in self.rules.items()} != required
        ):
            raise ValueError(
                "historical Bronze requires integrity/schema fatal rules and source-row warning"
            )
        self.config_hash = _hash([config.model_dump(), self.policy.policy_id])
        self.parser_version = config.parser_version + "-" + self.config_hash[:16]

    def plan(self):
        return self.preview(self.root, self.config, self.catalog.name)

    @classmethod
    def preview(cls, root, config, catalog_name):
        """Read local inputs only; never initialize a catalog or publish an object."""
        policy = load_quality_policy(root / config.quality_policy_path)
        parser_version = (
            config.parser_version + "-" + _hash([config.model_dump(), policy.policy_id])[:16]
        )
        path = root / config.workbook
        checksum = sha256_file(path)
        identity = {
            "source_id": config.source_id,
            "source_version": config.source_version,
            "asset_id": config.asset_id,
            "checksum": checksum,
            "selection": {},
            "manifest_schema_version": 1,
        }
        object_id = _hash(identity)
        rows = parse_events(
            path, object_id=object_id, run_id="preflight", parser_version=parser_version
        )
        cls._check_schema(rows)
        return {
            "object_id": object_id,
            "checksum": checksum,
            "source_id": config.source_id,
            "source_rows": len(rows),
            "parser_version": parser_version,
            "catalog": catalog_name,
            "target_table": _TABLE,
        }

    @staticmethod
    def _check_schema(rows):
        required = {"STT", "Ngày xảy ra", "Mô tả ngắn"}
        if not rows or any(
            not required <= set(json.loads(r["original_fields_json"])) for r in rows
        ):
            raise ValueError("historical workbook lacks required source columns")
        if not any(
            r["event_text"] or json.loads(r["original_fields_json"]).get("Loại sự kiện")
            for r in rows
        ):
            raise ValueError("historical workbook has no event descriptions or event types")

    def land(self, *, run_id):
        plan = self.plan()  # Validate the actual input before any catalog/object mutation.
        started = datetime.now(UTC)
        attempt = {
            "ingest_run_id": run_id,
            "source_id": self.config.source_id,
            "asset_id": self.config.asset_id,
            "attempt_no": 1,
            "request_fingerprint": _hash([plan["object_id"], self.config_hash]),
            "started_at": started,
        }
        self.meta.record_attempt(**attempt, status="running")
        try:
            return self._land(plan, run_id=run_id)
        except Exception as error:
            try:
                self.meta.record_attempt(
                    **attempt,
                    status="failed",
                    ended_at=datetime.now(UTC),
                    error_code="historical_" + type(error).__name__.lower(),
                )
            except Exception as audit_error:  # noqa: BLE001 - preserve original publication failure
                error.add_note(f"Historical landing audit also failed: {audit_error}")
            raise

    def _land(self, plan, *, run_id):
        metadata = yaml.safe_load((self.root / "config/shared/metadata.yaml").read_text())
        source = metadata["sources"][self.config.source_id]
        source_key = {
            "source_id": self.config.source_id,
            "source_version": self.config.source_version,
        }
        registered_source = self.tables.get_meta_row(("meta", "source_registry"), source_key)
        if registered_source:
            if any(registered_source[name] != source[name] for name in ("provider", "dataset")):
                raise ValueError("historical source registry conflicts with provider configuration")
        else:
            self.meta.register_source(
                {
                    **source_key,
                    "provider": source["provider"],
                    "dataset": source["dataset"],
                    "license_uri": source.get("license_uri"),
                    "coverage_ref": source.get("coverage_ref"),
                    "refresh_sla_minutes": source.get("refresh_sla_minutes"),
                    "valid_from": datetime.fromisoformat(str(metadata["valid_from"])).astimezone(
                        UTC
                    ),
                    "valid_to": None,
                }
            )
        path = self.root / self.config.workbook
        object_id = plan["object_id"]
        prefix = f"flood_events/historical/{self.config.source_id}/{self.config.source_version}/{object_id}"
        published = self.publisher.publish_file(
            path,
            final_key=prefix + "/source" + path.suffix.lower(),
            run_id=run_id,
            media_type=_MEDIA[path.suffix.lower()],
        )
        if published.checksum != plan["checksum"]:
            raise ValueError("historical workbook changed while being published")
        now = datetime.now(UTC)
        manifest_key = f"{self.raw_bucket}/{prefix}/manifest.json"
        identity = {
            "schema_version": 1,
            "object_id": object_id,
            "asset_id": self.config.asset_id,
            "source_id": self.config.source_id,
            "source_version": self.config.source_version,
            "source_type": "historical",
            "product": self.config.source_id,
            "media_type": published.media_type,
            "selection": {},
            "source_uri": "project://" + self.config.workbook,
            "license_id": self.config.license_id,
            "object_uri": published.object_uri,
            "size_bytes": published.size_bytes,
            "checksum_algorithm": "sha256",
            "checksum": published.checksum,
            "object_status": "verified",
        }
        if self.objects.exists(manifest_key):
            manifest = json.loads(self.objects.read(manifest_key))
            if any(manifest.get(k) != v for k, v in identity.items()):
                raise ValueError("historical Raw manifest identity mismatch")
        else:
            manifest = {**identity, "retrieval_run_id": run_id, "retrieved_at": now.isoformat()}
            with TemporaryDirectory() as directory:
                local = Path(directory) / "manifest.json"
                local.write_text(_json(manifest))
                self.publisher.publish_file(
                    local,
                    final_key=prefix + "/manifest.json",
                    run_id=run_id,
                    media_type="application/json",
                )
        retrieved = datetime.fromisoformat(manifest["retrieved_at"])
        row = SourceObjectRow(
            object_id=object_id,
            asset_id=self.config.asset_id,
            source_id=self.config.source_id,
            source_version=self.config.source_version,
            source_type="historical",
            product=self.config.source_id,
            object_uri=published.object_uri,
            manifest_uri="s3://" + manifest_key,
            media_type=published.media_type,
            size_bytes=published.size_bytes,
            checksum=published.checksum,
            source_uri=identity["source_uri"],
            retrieved_at=retrieved,
            first_seen_at=retrieved,
            ingest_run_id=manifest["retrieval_run_id"],
        )
        batch = self.inventory.register_many([row])
        self.meta.record_attempt(
            ingest_run_id=run_id,
            source_id=row.source_id,
            asset_id=row.asset_id,
            attempt_no=1,
            request_fingerprint=_hash([plan["object_id"], self.config_hash]),
            status="succeeded",
            started_at=now,
            ended_at=datetime.now(UTC),
        )
        return {**plan, "inventory_snapshot_id": batch.snapshot_id, "raw_reused": published.reused}

    def bronze(self, object_id, *, run_id):
        if not re.fullmatch(r"[0-9a-f]{64}", object_id):
            raise ValueError("invalid historical object ID")
        available = self.inventory.available_objects(self.config.source_id, object_ids=[object_id])
        if len(available) != 1:
            raise ValueError("historical object must be registered and available")
        row = available[0]
        if row.source_version != self.config.source_version:
            raise ValueError("historical source version differs from configuration")
        pin = self.inventory.table.current_snapshot().snapshot_id
        signature = _hash([self.catalog.name, object_id, pin, self.config_hash])
        pipeline_run_id = "historical-" + signature
        previous = self.tables.get_meta_row(
            ("meta", "pipeline_runs"), {"pipeline_run_id": pipeline_run_id}
        )
        target = self.tables.ensure_table(tuple(_TABLE.split(".")))
        target.refresh()
        current = target.current_snapshot()
        if previous and previous["status"] in {"succeeded", "succeeded_with_warning"} and current:
            expected = json.loads(previous["metrics_json"])["output_snapshots"].get(_TABLE)
            if expected == current.snapshot_id:
                return {
                    "status": "skipped",
                    "object_id": object_id,
                    "snapshot_id": current.snapshot_id,
                    "pipeline_run_id": pipeline_run_id,
                }
        for dataset in load_dataset_registry(
            self.root / "config/shared/metadata.yaml", catalog_name=self.catalog.name
        ):
            if dataset["dataset_id"] == self.catalog.name + "." + _TABLE:
                self.meta.register_dataset(dataset)
        audit = SparkAudit(self.meta)
        request = SparkAuditRequest(
            pipeline_run_id,
            run_id,
            "historical_flood_to_bronze",
            signature,
            self.config_hash,
            self.policy.policy_id,
            self.parser_version,
            (PinnedSnapshot("meta.source_objects", pin),),
            (_TABLE,),
            datetime.now(UTC),
            input_object_ids=(object_id,),
        )
        audit.start(request)
        phase = "historical_raw_integrity"
        try:

            def key(uri):
                parsed = urlsplit(uri)
                if (
                    parsed.scheme != "s3"
                    or parsed.netloc != self.raw_bucket
                    or parsed.query
                    or parsed.fragment
                    or ".." in Path(parsed.path).parts
                ):
                    raise ValueError("historical object is outside the Raw bucket")
                return parsed.netloc + parsed.path

            manifest = json.loads(self.objects.read(key(row.manifest_uri)))
            for name in (
                "object_id",
                "source_id",
                "source_version",
                "object_uri",
                "checksum",
                "size_bytes",
            ):
                if manifest.get(name) != getattr(row, name):
                    raise ValueError("registered historical manifest does not match inventory")
            with TemporaryDirectory() as directory:
                local = Path(directory) / ("source" + Path(urlsplit(row.object_uri).path).suffix)
                self.objects.download(key(row.object_uri), local)
                if local.stat().st_size != row.size_bytes or sha256_file(local) != row.checksum:
                    raise ValueError("historical Raw checksum/size mismatch")
                phase = "historical_source_schema"
                parsed_rows = parse_events(
                    local, object_id=object_id, run_id=run_id, parser_version=self.parser_version
                )
            self._check_schema(parsed_rows)
            source_only = sum(
                not r["event_text"]
                and not json.loads(r["original_fields_json"]).get("Loại sự kiện")
                for r in parsed_rows
            )
            findings = [
                QualityFinding("historical_raw_integrity", "passed", "fatal", True, 0),
                QualityFinding("historical_source_schema", "passed", "fatal", len(parsed_rows), 0),
                QualityFinding(
                    "historical_non_event_rows_preserved",
                    "failed" if source_only else "passed",
                    "warning",
                    source_only,
                    source_only,
                ),
            ]
            findings = [
                QualityFinding(
                    f.rule_id,
                    f.status,
                    f.severity,
                    f.observed_value,
                    f.failed_row_count,
                    self.rules[f.rule_id].rule_version,
                )
                for f in findings
            ]
            snapshot = self.tables.replace_object_rows(
                tuple(_TABLE.split(".")), object_id, parsed_rows
            )
            phase = "audit"
            target.refresh()
            qualities = quality_rows(
                findings,
                pipeline_run_id=pipeline_run_id,
                dataset_id=_TABLE,
                checked_at=datetime.now(UTC),
            )
            audit.finalize_success(
                request,
                [
                    PublishedSnapshot(
                        _TABLE, snapshot, len(parsed_rows), len(list(target.scan().plan_files()))
                    )
                ],
                quality_rows=qualities,
            )
            return {
                "status": "succeeded",
                "object_id": object_id,
                "snapshot_id": snapshot,
                "pipeline_run_id": pipeline_run_id,
                "source_rows": len(parsed_rows),
                "non_event_rows": source_only,
            }
        except Exception as error:
            if isinstance(error, ValueError) and phase in self.rules:
                try:
                    self.quarantine.reject_object(
                        ObjectRejection(
                            pipeline_run_id=pipeline_run_id,
                            layer="bronze",
                            target_dataset_id=_TABLE,
                            scope_key=object_id,
                            quality_policy_id=self.policy.policy_id,
                            rule_id=phase,
                            rule_version=self.rules[phase].rule_version,
                            reason_code=phase,
                            detail={
                                "error_type": type(error).__name__,
                                "message": str(error)[:1000],
                                "inventory_snapshot_id": pin,
                            },
                            source_id=self.config.source_id,
                            object_id=object_id,
                        )
                    )
                    self.meta.record_qualities(
                        quality_rows(
                            [
                                QualityFinding(
                                    phase,
                                    "failed",
                                    "fatal",
                                    False,
                                    1,
                                    self.rules[phase].rule_version,
                                    object_id,
                                )
                            ],
                            pipeline_run_id=pipeline_run_id,
                            dataset_id=_TABLE,
                            checked_at=datetime.now(UTC),
                        )
                    )
                except Exception as quarantine_error:  # noqa: BLE001 - preserve the original data error
                    error.add_note(f"Historical rejection audit also failed: {quarantine_error}")
            try:
                audit.finalize_failure(request, "historical_" + type(error).__name__.lower())
            except Exception as audit_error:  # noqa: BLE001 - preserve the original processing failure
                error.add_note(f"Historical failure audit also failed: {audit_error}")
            raise


def build_historical_ingest(root=None, *, catalog_name=None):
    from flashflood_data.core.lakehouse import LakehouseSettings
    from flashflood_data.core.paths import ProjectPaths
    from flashflood_data.shared.metadata.service import MetaRecorder
    from flashflood_data.storage.iceberg import SourceObjectInventory, load_polaris_catalog
    from flashflood_data.storage.iceberg_tables import IcebergTableStore
    from flashflood_data.storage.object_store import PyArrowS3ObjectStore

    root = ProjectPaths.discover(root).root
    if catalog_name and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog_name):
        raise ValueError("unsafe historical catalog name")
    settings = LakehouseSettings(_env_file=root / ".env", project_root=root)
    if catalog_name:
        settings = settings.model_copy(update={"polaris_catalog": catalog_name})
    catalog = load_polaris_catalog(settings)
    tables = IcebergTableStore(catalog)
    return HistoricalEventIngest(
        root=root,
        config=load_historical_config(root),
        inventory=SourceObjectInventory(catalog),
        object_store=PyArrowS3ObjectStore.from_settings(settings),
        table_store=tables,
        meta=MetaRecorder(tables),
        raw_bucket=settings.raw_bucket,
    )
