"""Land reports immutably, retain raw versions, and publish reviewed graph evidence."""

from __future__ import annotations

import csv
import json
import re
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import yaml
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import EqualTo
from shapely import from_wkb
from shapely.errors import ShapelyError

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.road_status_ingest import match, parser, quality
from flashflood_data.pipelines.road_status_ingest.schemas import EVIDENCE, RAW, TABLE_KEYS
from flashflood_data.pipelines.road_status_ingest.source import MEDIA_TYPES, FileBatch
from flashflood_data.pipelines.silver_road_access_points import reader
from flashflood_data.pipelines.silver_road_access_points.runtime import (
    quality_record,
    register_datasets,
)
from flashflood_data.shared.contracts import SourceObjectRow
from flashflood_data.shared.dashboard_operations import HASH, directory
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.quarantine import (
    ObjectRejection,
    QuarantineRepository,
    RowRejection,
)
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import BuildSignature, PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg import SourceObjectInventory, load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectPublisher, PyArrowS3ObjectStore

JOB = "road_status_ingest"
BRONZE_JOB = "road_status_bronze"
BRONZE_ALGORITHM = "road-status-file-v1"
ALGORITHM = "road-status-match-v1"
POLICY = "road-status-evidence-v1"
RAW_NAME = ".".join(RAW)
EVIDENCE_NAME = ".".join(EVIDENCE)
CROSSINGS = "silver.river_crossing"
QUARANTINE = "quarantine.rejected_rows"


def _key(uri: str) -> str:
    parsed = urlsplit(uri)
    segments = (parsed.netloc, *parsed.path.lstrip("/").split("/"))
    if (
        parsed.scheme != "s3" or parsed.query or parsed.fragment
        or any(not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9._=@+-]*", part) for part in segments)
    ):
        raise ValueError("status source URI must be a safe s3 object reference")
    return "/".join(segments)


def _select_evidence(rows: list[dict], index: match.MatchIndex, config: dict) -> tuple[dict, list]:
    evidence = {}
    invalid = []
    for row in rows:
        try:
            report = quality.validate(
                parser.restore_report(row), vehicle_profile_ids=set(config["vehicle_profile_ids"]),
            )
            geometry = report.geometry
            if geometry is not None:
                geometry = reader.project(geometry, reader.WGS84, config["metric_crs"])
        except (TypeError, ValueError, KeyError, ShapelyError) as error:
            invalid.append((row, str(error)))
            continue
        key = (report.available_at, row["object_id"], row["source_row_number"])
        existing = evidence.get(report.evidence_id)
        if existing is None or key < existing[0]:
            evidence[report.evidence_id] = (key, report, row, index.match(report, geometry=geometry))
    return evidence, invalid


class RoadStatusRuntime:
    def __init__(self, paths: ProjectPaths, catalog, object_store, raw_bucket: str) -> None:
        self.paths = paths
        self.catalog = catalog
        self.objects = object_store
        self.publisher = ObjectPublisher(object_store, raw_bucket)
        self.tables = IcebergTableStore(catalog)
        self.meta = MetaRecorder(self.tables)
        config_bytes = (paths.root / "config/pipelines/road_status_ingest.yaml").read_bytes()
        self.config = yaml.safe_load(config_bytes)
        self.config_hash = sha256(config_bytes).hexdigest()

    def land(self, run_id: str, *, uri: str, checksum: str | None) -> dict:
        key = _key(uri)
        if not uri.startswith(self.config["inbox_uri_prefix"]):
            raise ValueError("road status files must be delivered to the configured inbox")
        if not checksum or not re.fullmatch(r"[0-9a-f]{64}", checksum):
            raise ValueError("road status requires a lowercase SHA-256 of the delivered file")
        file_format = Path(key).suffix.lower().lstrip(".")
        if file_format not in MEDIA_TYPES:
            raise ValueError("road status inbox files must be CSV or GeoJSON")
        if self.objects.size(key) > self.config["max_file_bytes"]:
            raise ValueError("road status batch exceeds its configured byte limit")
        return self._land_payload(run_id, self.objects.read(key), uri, file_format, checksum)

    def land_dashboard(self, run_id: str, *, report_id: str, checksum: str, road_version: str) -> dict:
        if not isinstance(report_id, str) or not re.fullmatch(HASH, report_id):
            raise ValueError("invalid verified dashboard road report ID")
        path = directory() / "road-outbox" / (report_id + ".csv")
        with path.open("rb") as stream:
            payload = stream.read(self.config["max_file_bytes"] + 1)
        if len(payload) > self.config["max_file_bytes"]:
            raise ValueError("dashboard road status batch exceeds its configured byte limit")
        if sha256(payload).hexdigest() != checksum:
            raise ValueError("dashboard road status outbox checksum mismatch")
        rows = tuple(csv.DictReader(payload.decode("utf-8").splitlines(keepends=True), strict=True))
        if (len(rows) != 1 or rows[0].get("report_id") != report_id
            or rows[0].get("road_version") != road_version or not rows[0].get("verified_by")):
            raise ValueError("outbox evidence must match the approved report and its road version")
        return self._land_payload(run_id, payload, "dashboard://road-reports/" + report_id, "csv", checksum)

    def _land_payload(self, run_id: str, payload: bytes, uri: str, file_format: str, checksum: str) -> dict:
        batch = FileBatch.from_bytes(self.config["source_id"], file_format, payload, datetime.now(UTC))
        if batch.checksum != checksum:
            raise ValueError("road status input no longer matches the supplied SHA-256")
        source_object_uri = batch.publish(self.publisher, run_id=run_id)
        manifest_key = f"road_status/{batch.object_id}/manifest.json"
        previous = self.publisher.find_existing(manifest_key, "application/json")
        if previous is None:
            manifest = {
                "object_id": batch.object_id, "source_uri": uri, "object_uri": source_object_uri,
                "source_id": batch.source_id, "checksum": batch.checksum, "format": file_format,
                "available_at": batch.available_at.isoformat(), "ingest_run_id": run_id,
            }
            with TemporaryDirectory(prefix="road-status-") as directory:
                path = Path(directory) / "manifest.json"
                path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
                receipt = self.publisher.publish_file(
                    path, final_key=manifest_key, run_id=run_id, media_type="application/json",
                )
            manifest_uri = receipt.object_uri
        else:
            manifest = json.loads(self.publisher.read_existing(manifest_key))
            manifest_uri = previous.object_uri
        available_at = datetime.fromisoformat(manifest["available_at"])
        self.meta.register_source({
            "source_id": batch.source_id, "source_version": self.config["source_version"],
            "provider": self.config["provider"], "dataset": "Operational road status evidence",
            "license_uri": None, "coverage_ref": None, "refresh_sla_minutes": None,
            "valid_from": datetime(2026, 1, 1, tzinfo=UTC), "valid_to": None,
        })
        inventory = SourceObjectInventory(self.catalog)
        registered = inventory.register_many((SourceObjectRow(
            object_id=batch.object_id, asset_id=batch.checksum, source_id=batch.source_id,
            source_version=self.config["source_version"], source_type="operational",
            product="road_status", object_uri=source_object_uri, manifest_uri=manifest_uri,
            media_type=MEDIA_TYPES[file_format], size_bytes=len(payload), checksum=batch.checksum,
            source_uri=manifest["source_uri"], available_at=available_at.isoformat(),
            retrieved_at=available_at, first_seen_at=available_at, ingest_run_id=manifest["ingest_run_id"],
        ),))
        return {
            "object_id": batch.object_id, "source_snapshot_id": registered.snapshot_id,
            "file_format": file_format,
        }

    def parse(self, landed: dict) -> dict:
        inventory = SourceObjectInventory(self.catalog)
        matches = inventory.available_objects(
            self.config["source_id"], object_ids=(landed["object_id"],),
            snapshot_id=landed["source_snapshot_id"],
        )
        if len(matches) != 1:
            raise ValueError("landed road-status object does not exist in its pinned inventory")
        obj = matches[0]
        payload = self.objects.read(_key(obj.object_uri))
        batch = FileBatch.from_bytes(obj.source_id, landed["file_format"], payload, obj.first_seen_at)
        if batch.object_id != obj.object_id or batch.checksum != obj.checksum:
            raise ValueError("landed road-status object checksum mismatch")
        signature = sha256(f"{batch.object_id}:{BRONZE_ALGORITHM}".encode()).hexdigest()
        bronze_run_id = f"{BRONZE_JOB}-{signature}"
        previous = self.tables.get_meta_row(("meta", "pipeline_runs"), {"pipeline_run_id": bronze_run_id})
        if previous and previous["status"] in {"succeeded", "succeeded_with_warning"}:
            raw_pin = self._current_audited_raw()
            if raw_pin is not None:
                return {"raw_snapshot_id": raw_pin.snapshot_id, "object_id": obj.object_id}
        register_datasets(self.meta, self.paths.root, {RAW_NAME})
        request = SparkAuditRequest(
            pipeline_run_id=bronze_run_id, orchestrator_run_id=obj.ingest_run_id,
            job_name=BRONZE_JOB, build_signature=signature, config_hash=self.config_hash,
            policy_id=POLICY, algorithm_version=BRONZE_ALGORITHM,
            input_snapshots=(PinnedSnapshot("meta.source_objects", landed["source_snapshot_id"]),),
            required_outputs=(RAW_NAME,), started_at=datetime.now(UTC), input_object_ids=(obj.object_id,),
        )
        audit = SparkAudit(self.meta)
        audit.start(request)
        try:
            parsed = parser.parse_batch(batch)
            rows = [{
                "object_id": report.object_id, "source_row_number": report.source_row_number,
                "source_id": report.source_id, "source_object_uri": obj.object_uri,
                "source_checksum": obj.checksum, "available_at": report.available_at,
                "provider_record_id": report.record_id, "payload_json": report.payload_json,
                "ingest_run_id": obj.ingest_run_id,
            } for report in parsed]
        except (csv.Error, KeyError, TypeError, ValueError, AttributeError) as error:
            audit.finalize_failure(request, "road_status_parse_invalid_file")
            QuarantineRepository(self.tables).reject_object(ObjectRejection(
                pipeline_run_id=bronze_run_id, layer="bronze",
                target_dataset_id=f"{self.catalog.name}.{RAW_NAME}", source_id=obj.source_id,
                object_id=obj.object_id, scope_key=obj.object_id, quality_policy_id=POLICY,
                rule_id="road_status_parse", rule_version="v1", reason_code="invalid_file",
                detail={"error_type": type(error).__name__}, evidence_uri=obj.object_uri,
            ))
            raise ValueError("road status file could not be parsed") from error
        try:
            snapshot_id = self.tables.replace_object_rows(RAW, obj.object_id, rows) if rows else None
            finding = quality_record(
                catalog=self.catalog.name, run_id=bronze_run_id, table_name=RAW_NAME,
                rule_id="road_status_file_structure", observed={"parsed_records": len(rows)},
                failed=0, now=datetime.now(UTC), snapshot_id=snapshot_id,
            )
            if snapshot_id is None:
                audit.finalize_no_data(request, detail="road status file contains no records", quality_rows=(finding,))
            else:
                audit.finalize_success(
                    request, (PublishedSnapshot(RAW_NAME, snapshot_id, len(rows), 0),), quality_rows=(finding,),
                )
        except Exception as error:
            audit.finalize_failure(request, f"road_status_bronze_{type(error).__name__.lower()}")
            raise
        return {"raw_count": len(rows), "raw_snapshot_id": snapshot_id, "object_id": obj.object_id}

    def _current_audited_raw(self) -> PinnedSnapshot | None:
        try:
            _, _, pins = reader.latest_audited_build(
                self.catalog, BRONZE_JOB, {(RAW_NAME, "output")},
            )
        except (reader.NoAuditedBuildError, NoSuchTableError):
            return None
        return pins[(RAW_NAME, "output")]

    def _match_inputs(self, road_version: str | None):
        metadata, osm_object_id, road_pins = reader.graph_sources(self.catalog, road_version=road_version)
        road_version = metadata["road_version"]
        try:
            _, _, crossing_pins = reader.latest_audited_build(
                self.catalog, "silver_river_crossings", {(CROSSINGS, "output")}, road_version=road_version,
            )
        except (reader.NoAuditedBuildError, NoSuchTableError):
            crossing_pins = {}
        return road_version, osm_object_id, road_pins, crossing_pins.get((CROSSINGS, "output"))

    def _index(self, version, osm_id, road_pins, crossings_pin) -> match.MatchIndex:
        roads = reader.pinned_rows(
            self.catalog, road_pins["edges"], row_filter=EqualTo("road_version", version),
        ).to_arrow().to_pylist()
        way_ids = {str(edge["osm_way_id"]) for edge in roads if edge["osm_way_id"] is not None}
        refs = {}
        for osm in reader.osm_rows(self.catalog, road_pins["osm"], osm_id):
            feature_id = osm["osm_id"]
            if osm["osm_type"] == "way" and feature_id in way_ids:
                tags = json.loads(osm["tags_json"])
                refs[feature_id] = tuple(ref.strip() for ref in tags.get("ref", "").split(";") if ref.strip())
        edges = []
        for road in roads:
            way_id = str(road["osm_way_id"])
            references = (way_id, f"way/{way_id}", *refs.get(way_id, ())) if way_id in way_ids else ()
            geometry = reader.project(
                from_wkb(road["geometry_wkb"]), road["crs"], self.config["metric_crs"],
            )
            edges.append(match.MatchEdge(road["road_edge_id"], geometry, references))
        crossings = {}
        if crossings_pin is not None:
            for row in reader.pinned_rows(
                self.catalog, crossings_pin, row_filter=EqualTo("road_version", version),
                selected_fields=("crossing_id", "road_edge_id"),
            ).to_arrow().to_pylist():
                crossings.setdefault(row["crossing_id"], set()).add(row["road_edge_id"])
        return match.MatchIndex(
            version, edges, crossings=crossings, max_distance_m=self.config["max_distance_m"],
            ambiguity_m=self.config["ambiguity_m"],
        )

    def publish(self, bronze: dict, *, run_id: str, road_version: str | None) -> dict:
        raw_snapshot_id = bronze.get("raw_snapshot_id")
        if raw_snapshot_id is None:
            raw_pin = self._current_audited_raw()
            if raw_pin is None:
                return {"status": "no_data", "emit": False}
            raw_snapshot_id = raw_pin.snapshot_id
        raw_pin = PinnedSnapshot(RAW_NAME, int(raw_snapshot_id))
        version, osm_id, road_pins, crossing_pin = self._match_inputs(road_version)
        match_pins = tuple(road_pins.values()) + ((crossing_pin,) if crossing_pin else ())
        scoped_config_hash = sha256(f"{self.config_hash}:{version}".encode()).hexdigest()
        match_version = BuildSignature.create(
            snapshots=match_pins, config_hash=scoped_config_hash, policy_id=POLICY,
            algorithm_version=ALGORITHM, contract_version="1",
        ).value
        pins = tuple(sorted((*match_pins, raw_pin)))
        signature = BuildSignature.create(
            snapshots=pins, config_hash=scoped_config_hash, policy_id=POLICY,
            algorithm_version=ALGORITHM, contract_version="1",
        ).value
        pipeline_run_id = f"{JOB}-{signature}"
        previous = self.tables.get_meta_row(("meta", "pipeline_runs"), {"pipeline_run_id": pipeline_run_id})
        if previous and previous["status"] in {"succeeded", "succeeded_with_warning", "no_data"}:
            metrics = json.loads(previous["metrics_json"])
            snapshot_id = metrics["output_snapshots"].get(EVIDENCE_NAME)
            # Airflow may retry after the audit commit but before the task returns its event payload.
            emit = (
                snapshot_id is not None and previous["orchestrator_run_id"] == run_id
                and metrics["build_metadata"].get("status_update") == "yes"
            )
            return {"status": "skipped", "emit": emit, "snapshot_id": snapshot_id,
                    "road_version": version, "match_version": match_version,
                    "pipeline_run_id": pipeline_run_id}
        raw_rows = reader.pinned_rows(self.catalog, raw_pin).to_arrow().to_pylist()
        request = SparkAuditRequest(
            pipeline_run_id=pipeline_run_id, orchestrator_run_id=run_id, job_name=JOB,
            build_signature=signature, config_hash=self.config_hash, policy_id=POLICY,
            algorithm_version=ALGORITHM, input_snapshots=pins,
            required_outputs=(EVIDENCE_NAME,), started_at=datetime.now(UTC),
            build_metadata={"road_version": version, "match_version": match_version},
        )
        audit = SparkAudit(self.meta)
        audit.start(request)
        try:
            index = self._index(version, osm_id, road_pins, crossing_pin)
            evidence, invalid = _select_evidence(raw_rows, index, self.config)
            request = replace(request, input_object_ids=tuple(sorted({row["object_id"] for row in raw_rows})))
            return self._publish_evidence(audit, request, version, match_version, evidence, invalid)
        except Exception as error:
            audit.finalize_failure(request, f"road_status_{type(error).__name__.lower()}")
            raise

    def _publish_evidence(self, audit, request, version, match_version, evidence, invalid) -> dict:
        rows = []
        for _, report, raw, result in evidence.values():
            rows.append({
                "evidence_id": report.evidence_id, "match_version": match_version,
                "road_edge_id": result.road_edge_id, "road_version": version,
                "crossing_id": result.crossing_id, "direction": report.direction,
                "vehicle_profile_id": report.vehicle_profile_id, "status": report.status,
                "valid_from": report.valid_from, "valid_to": report.valid_to,
                "available_at": report.available_at, "review_status": result.review_status,
                "source_id": raw["source_id"], "source_object_id": raw["object_id"],
                "source_object_uri": raw["source_object_uri"], "source_record_id": raw["provider_record_id"],
                "source_row_number": raw["source_row_number"], "confidence": report.confidence,
                "match_reason": result.match_reason, "pipeline_run_id": request.pipeline_run_id,
            })
        register_datasets(self.meta, self.paths.root, {EVIDENCE_NAME})
        rejected_snapshot = self._reject_invalid(request.pipeline_run_id, invalid)
        output = self.tables.ensure_table(EVIDENCE)
        existing = {
            row["evidence_id"]: row for row in output.scan(
                row_filter=EqualTo("match_version", match_version),
            ).to_arrow().to_pylist()
        }
        changed = []
        for row in rows:
            previous = existing.get(row["evidence_id"])
            if previous != row and (
                previous is None or any(
                    row[key] != previous[key] for key in row if key != "pipeline_run_id"
                )
            ):
                changed.append(row)
        snapshot_id = None
        for start in range(0, len(changed), 250):
            snapshot_id = self.tables.upsert_keyed_rows(
                EVIDENCE, TABLE_KEYS[EVIDENCE], changed[start:start + 250],
            )
        if snapshot_id is None and rows:
            output.refresh()
            snapshot_id = int(output.current_snapshot().snapshot_id)
        review_count = sum(row["review_status"] != "matched" for row in rows)
        stable_rows = [
            {key: value for key, value in row.items() if key != "pipeline_run_id"}
            for row in sorted(rows, key=lambda row: row["evidence_id"])
        ]
        status_revision = sha256(json.dumps(stable_rows, sort_keys=True, default=str).encode()).hexdigest()
        try:
            _, previous_build, _ = reader.latest_audited_build(
                self.catalog, JOB, {(EVIDENCE_NAME, "output")}, road_version=version,
            )
        except (reader.NoAuditedBuildError, NoSuchTableError):
            previous_build = {}
        emit = snapshot_id is not None and previous_build.get("status_revision") != status_revision
        request = replace(request, build_metadata={
            **request.build_metadata, "status_revision": status_revision,
            "status_update": "yes" if emit else "no",
        })
        quality_row = quality_record(
            catalog=self.catalog.name, run_id=request.pipeline_run_id, table_name=EVIDENCE_NAME,
            rule_id="road_status_validation_and_matching",
            observed={"valid_count": len(rows), "invalid_count": len(invalid), "review_count": review_count},
            failed=len(invalid) + review_count, now=datetime.now(UTC), snapshot_id=snapshot_id,
        )
        auxiliary = (
            (PublishedSnapshot(QUARANTINE, rejected_snapshot, len(invalid), 0),)
            if rejected_snapshot is not None else ()
        )
        if snapshot_id is None:
            audit.finalize_no_data(
                request, detail="no valid operational road status evidence", quality_rows=(quality_row,),
                auxiliary_outputs=auxiliary,
            )
        else:
            audit.finalize_success(
                request, (PublishedSnapshot(EVIDENCE_NAME, snapshot_id, len(rows), 0),),
                quality_rows=(quality_row,), auxiliary_outputs=auxiliary,
            )
        return {
            "status": "succeeded" if snapshot_id else "no_data", "emit": emit,
            "snapshot_id": snapshot_id, "road_version": version, "match_version": match_version,
            "pipeline_run_id": request.pipeline_run_id, "review_count": review_count,
        }

    def _reject_invalid(self, run_id, invalid) -> int | None:
        if not invalid:
            return None
        _, snapshot_id = QuarantineRepository(self.tables).reject_rows(tuple(
            RowRejection(
                pipeline_run_id=run_id, layer="silver",
                target_dataset_id=f"{self.catalog.name}.{EVIDENCE_NAME}",
                source_record_key=f"{row['object_id']}:{row['source_row_number']}",
                quality_policy_id=POLICY,
                findings=(QualityFinding("valid_road_status", "failed", "reject", reason),),
                reason_codes=("invalid_road_status",), record_uri=row["source_object_uri"],
                object_id=row["object_id"], parser_version=ALGORITHM,
            )
            for row, reason in invalid
        ))
        return snapshot_id


def build_status_runtime() -> RoadStatusRuntime:
    paths = ProjectPaths.discover()
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    return RoadStatusRuntime(
        paths, load_polaris_catalog(settings), PyArrowS3ObjectStore.from_settings(settings), settings.raw_bucket,
    )
