"""Pin basin/raster inputs, stage per-basin CN, and audit the Spark publication."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, replace
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.expressions import And, EqualTo, In, IsNull
from shapely import from_wkb
from shapely.geometry import box

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_curve_number.config import (
    AOI,
    BASIN_INPUT,
    HSG,
    INPUTS,
    LOOKUP,
    META_INPUT,
    OUTPUT,
    PIPELINE,
    POLICY,
    QUARANTINE,
    RASTER_INPUT,
    STAGING_BATCH,
    WORLDCOVER,
    canonical,
    config_hash,
    digest,
    load_config,
)
from flashflood_data.pipelines.silver_static_features.raster_inputs import _digest, _key
from flashflood_data.pipelines.silver_static_features.revisions import select_static_revisions
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import (
    BuildSignature,
    PinnedSnapshot,
    SparkApplicationRequest,
    SparkApplicationResult,
    StagedDataset,
)
from flashflood_data.shared.spark.staging import SparkStaging, StagingManifest
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

_SCHEMA = table_schema(("silver", "basin_curve_number"))
_BASIN_FIELDS = ("basin_id", "basin_version", "geometry_hash")


def _input_version(config_digest, basins, object_ids, scope):
    return digest({
        "config": config_digest, "scope": scope, "objects": sorted(object_ids),
        "basins": sorted((b["basin_id"], b["basin_version"], b["geometry_hash"]) for b in basins),
    })


def _current_sources(rows, config, aoi_checksum):
    versions = {HSG: config.hsg_version, WORLDCOVER: config.worldcover_version}
    return select_static_revisions([
        row for row in rows
        if row["source_id"] in versions
        and row["source_version"] == versions[row["source_id"]]
        and row["media_type"] == "image/tiff"
        and (row["source_id"] != HSG
             or json.loads(row["selection_json"]).get("aoi_checksum") == aoi_checksum)
    ])


def _select_rasters(sources, rasters, config, bounds, aoi_checksum):
    """Select the current Raw versions first so a stale Bronze row cannot win."""
    candidates = _current_sources(sources, config, aoi_checksum)
    hsg = [row for row in candidates if row["source_id"] == HSG]
    if len(hsg) != 1:
        raise ValueError("land exactly one HYSOGs release for the current environmental AOI")
    if not any(row["source_id"] == WORLDCOVER for row in candidates):
        raise ValueError("Curve Number needs WorldCover entered in Bronze")
    coverages = {}
    for row in rasters:
        if row["object_id"] in coverages:
            raise ValueError("Curve Number inputs require one raster band per object")
        coverages[row["object_id"]] = row

    scope = box(*bounds)
    worldcover = []
    soil = None
    for source in candidates:
        coverage = coverages.get(source["object_id"])
        if coverage is None:
            raise ValueError(f"Bronze is missing the current raster object {source['object_id']}")
        is_soil = source["source_id"] == HSG
        if (
            coverage["quality_status"] not in {"passed", "warning"}
            or coverage["checksum"] != source["checksum"]
            or coverage["object_uri"] != source["object_uri"]
            or coverage["crs"] != "EPSG:4326"
            or coverage["property"] != ("hydrologic_soil_group" if is_soil else "landcover")
        ):
            raise ValueError(f"Bronze raster disagrees with the source contract: {source['object_id']}")
        bbox = coverage["bbox_wgs84"]
        intersects = scope.intersection(box(*bbox)).area > 0
        if is_soil or intersects:
            item = {
                **{key: source[key] for key in ("object_id", "object_uri", "checksum", "size_bytes")},
                "bbox_wgs84": bbox,
            }
            if is_soil:
                soil = item
            else:
                worldcover.append(item)
    if soil is None:
        raise ValueError("Curve Number needs HYSOGs entered in Bronze")
    return soil, sorted(worldcover, key=lambda item: item["object_id"])


class CurveNumberRuntime:
    def __init__(self, root, settings, catalog, object_store, submitter):
        self.root = root
        self.settings = settings
        self.catalog = catalog
        self.store = object_store
        self.submitter = submitter
        self.tables = IcebergTableStore(catalog)
        self.config = load_config(root)
        self.policy = load_quality_policy(root / POLICY)
        self.aoi_checksum = _digest(root / AOI)
        self.config_digest = config_hash(root, self.aoi_checksum)

    def _pin(self):
        tables = {name: self.catalog.load_table(tuple(name.split("."))) for name in INPUTS}
        pins = {}
        for name, table in tables.items():
            snapshot = table.current_snapshot()
            if snapshot is None:
                raise ValueError(f"Curve Number input has no Iceberg snapshot: {name}")
            pins[name] = PinnedSnapshot(name, int(snapshot.snapshot_id))
        return tables, pins

    def _current_basin_ids(self, version):
        target = self.tables.ensure_table(tuple(OUTPUT.split(".")))
        return [row["basin_id"] for row in target.scan(
            row_filter=EqualTo("cn_build_version", version), selected_fields=("basin_id",),
        ).to_arrow().to_pylist()]

    def _prior_run(self, version, basin_ids):
        """Require successful Meta, output ref and all basin keys still in the target."""
        run_id = f"cn-{version}"
        runs = self.tables.ensure_table(("meta", "pipeline_runs")).scan(
            row_filter=EqualTo("pipeline_run_id", run_id), selected_fields=("status",),
        ).to_arrow().to_pylist()
        if not runs or runs[0]["status"] not in {"succeeded", "succeeded_with_warning"}:
            return None
        refs = self.tables.ensure_table(("meta", "table_snapshot_ref")).scan(
            row_filter=And(EqualTo("pipeline_run_id", run_id),
                           EqualTo("table_name", OUTPUT), EqualTo("role", "output")),
            selected_fields=("iceberg_snapshot_id",),
        ).to_arrow().to_pylist()
        if not refs:
            return None
        findings = self.tables.ensure_table(("meta", "quality_results")).scan(
            row_filter=And(EqualTo("pipeline_run_id", run_id), EqualTo("dataset_id", OUTPUT),
                           EqualTo("rule_id", "curve_number_values_valid")),
            selected_fields=("failed_row_count",),
        ).to_arrow().to_pylist()
        if len(findings) != 1:
            return None
        accepted_count = len(basin_ids) - int(findings[0]["failed_row_count"])
        keys = self._current_basin_ids(version)
        return run_id if len(keys) == len(set(keys)) == accepted_count and set(keys) <= basin_ids else None

    def plan(self, basin_ids=None, basin_version=None):
        if basin_ids is not None and (
            not isinstance(basin_ids, list) or not 1 <= len(basin_ids) <= 3
            or any(not isinstance(item, str) or not item.isdecimal() for item in basin_ids)
            or len(set(basin_ids)) != len(basin_ids)
        ):
            raise ValueError("pilot basin_ids must contain 1 to 3 distinct numeric strings")
        tables, pins = self._pin()
        basin_filter = EqualTo("hydrobasins_level", 12)
        basin_filter = And(
            basin_filter,
            EqualTo("basin_version", basin_version) if basin_version else IsNull("valid_to"),
        )
        if basin_ids is not None:
            basin_filter = And(basin_filter, In("basin_id", basin_ids))
        basins = tables[BASIN_INPUT].scan(
            snapshot_id=pins[BASIN_INPUT].snapshot_id, row_filter=basin_filter,
            selected_fields=(*_BASIN_FIELDS, "bbox_wgs84", "crs", "quality_status"),
        ).to_arrow().to_pylist()
        if (
            not basins or len({row["basin_version"] for row in basins}) != 1
            or len({row["basin_id"] for row in basins}) != len(basins)
            or any(row["crs"] != "EPSG:4326" or row["quality_status"] not in {"passed", "warning"}
                   for row in basins)
        ):
            raise ValueError("Curve Number needs one usable WGS84 L12 basin version")
        if basin_ids is not None and set(basin_ids) != {row["basin_id"] for row in basins}:
            raise ValueError("requested pilot basins are missing from the selected basin version")
        bounds = [row["bbox_wgs84"] for row in basins]
        extent = (min(b[0] for b in bounds), min(b[1] for b in bounds),
                  max(b[2] for b in bounds), max(b[3] for b in bounds))
        sources = tables[META_INPUT].scan(
            snapshot_id=pins[META_INPUT].snapshot_id,
            row_filter=And(In("source_id", [HSG, WORLDCOVER]), EqualTo("status", "available")),
        ).to_arrow().to_pylist()
        source_ids = [item["object_id"] for item in
                      _current_sources(sources, self.config, self.aoi_checksum)]
        if not source_ids:
            raise ValueError("HYSOGs and WorldCover have not been landed")
        rasters = tables[RASTER_INPUT].scan(
            snapshot_id=pins[RASTER_INPUT].snapshot_id, row_filter=In("object_id", source_ids),
        ).to_arrow().to_pylist()
        hsg, worldcover = _select_rasters(sources, rasters, self.config, extent, self.aoi_checksum)
        object_ids = [hsg["object_id"], *(item["object_id"] for item in worldcover)]
        scope = "pilot" if basin_ids is not None else "study_area"
        version = _input_version(self.config_digest, basins, object_ids, scope)
        run_id = f"cn-{version}"
        prior = self._prior_run(version, {row["basin_id"] for row in basins})
        staged = None if prior else SparkStaging(self.store).load_completed(
            PIPELINE, run_id, STAGING_BATCH,
        )
        snapshots = staged.input_snapshots if staged else tuple(sorted(pins.values()))
        signature = BuildSignature.create(
            snapshots=snapshots, config_hash=digest([self.config_digest, version]),
            policy_id=self.policy.policy_id, algorithm_version=self.config.algorithm_version,
            contract_version=self.config.contract_version,
        ).value
        if staged and staged.build_signature != signature:
            raise ValueError("Curve Number retry staging does not match its original pinned inputs")
        return {
            "action": "skip" if prior else "build", "pipeline_run_id": run_id,
            "cn_build_version": version, "build_signature": signature, "scope": scope,
            "config_hash": self.config_digest, "snapshots": [asdict(item) for item in snapshots],
            "object_ids": object_ids, "hsg": hsg, "worldcover": worldcover,
            "basins": [{key: row[key] for key in _BASIN_FIELDS}
                       for row in sorted(basins, key=lambda item: item["basin_id"])],
        }

    def _read_basins(self, plan, pins):
        expected = {row["basin_id"]: row for row in plan["basins"]}
        table = self.catalog.load_table(tuple(BASIN_INPUT.split(".")))
        basins = table.scan(
            snapshot_id=next(item.snapshot_id for item in pins if item.table == BASIN_INPUT),
            row_filter=And(EqualTo("basin_version", plan["basins"][0]["basin_version"]),
                           In("basin_id", sorted(expected))),
            selected_fields=(*_BASIN_FIELDS, "geometry_wkb"),
        ).to_arrow().to_pylist()
        actual = {row["basin_id"]: {key: row[key] for key in _BASIN_FIELDS} for row in basins}
        if actual != expected or len(basins) != len(expected):
            raise ValueError("pinned basin geometry inventory differs from the Curve Number plan")
        return sorted(basins, key=lambda row: row["basin_id"])

    def _raw(self, item, local):
        self.store.download(_key(item["object_uri"], self.settings.raw_bucket), local)
        if local.stat().st_size != item["size_bytes"] or _digest(local) != item["checksum"]:
            raise ValueError(f"Raw raster failed checksum verification: {item['object_id']}")
        return local

    def _rows(self, plan, basins, work):
        from flashflood_data.pipelines.silver_curve_number.curve_number import (
            composite_cn,
            load_lookup,
        )
        from flashflood_data.pipelines.silver_curve_number.overlay import overlay_basin

        lookup = load_lookup(self.root / LOOKUP)
        hsg = self._raw(plan["hsg"], work / "soil.tif")
        tiles = [
            (item["object_id"], box(*item["bbox_wgs84"]), self._raw(item, work / f"cover-{i}.tif"))
            for i, item in enumerate(plan["worldcover"])
        ]
        for basin in basins:
            geometry = from_wkb(basin["geometry_wkb"])
            matching = [(object_id, path) for object_id, area, path in tiles
                        if geometry.intersects(area)]
            composition = overlay_basin(geometry, hsg, [path for _, path in matching])
            result = composite_cn(composition, lookup)
            eligible = result.coverage_fraction >= self.config.minimum_coverage
            pairs = [
                {"land_cover": cover, "hsg_code": group, "area_km2": area / 1e6,
                 "cn_ii": lookup.cn_for_class(cover, group)}
                for (cover, group), area in sorted(
                    composition.area_by_class_m2.items(),
                    key=lambda item: (item[0][0], -1 if item[0][1] is None else item[0][1]),
                )
            ]
            paired_area = sum(pair["area_km2"] for pair in pairs if pair["hsg_code"] is not None)
            yield {
                "basin_id": basin["basin_id"], "basin_version": basin["basin_version"],
                "cn_build_version": plan["cn_build_version"], "build_scope": plan["scope"],
                "cn_i": result.cn_i if eligible else None,
                "cn_ii": result.cn_ii if eligible else None,
                "cn_iii": result.cn_iii if eligible else None,
                "basin_area_km2": composition.basin_area_m2 / 1e6,
                "mapped_area_km2": result.mapped_area_km2,
                "coverage_fraction": result.coverage_fraction,
                "composition_json": canonical({
                    "pairs": pairs,
                    "unpaired_area_km2": max(0, composition.basin_area_m2 / 1e6 - paired_area),
                }),
                "lookup_version": lookup.version, "method_version": self.config.algorithm_version,
                "hsg_object_id": plan["hsg"]["object_id"],
                "worldcover_object_ids": [object_id for object_id, _ in matching],
                "pipeline_run_id": plan["pipeline_run_id"],
                "quality_status": "passed" if eligible else "warning",
            }

    def _stage(self, plan, pins):
        staging = SparkStaging(self.store)
        run_id, signature = plan["pipeline_run_id"], plan["build_signature"]
        batch_id = STAGING_BATCH
        uri = f"s3://staging/silver/{PIPELINE}/{run_id}/{batch_id}/basins.parquet"
        key = manifest_key(uri)
        manifest = staging.load_completed(PIPELINE, run_id, batch_id)
        if manifest is None:
            with TemporaryDirectory(prefix="curve-number-", dir=self.settings.staging_root) as tmp:
                work = Path(tmp)
                local = work / "basins.parquet"
                rows = list(self._rows(plan, self._read_basins(plan, pins), work))
                pq.write_table(pa.Table.from_pylist(rows, schema=_SCHEMA), local)
                dataset = StagedDataset(
                    uri=uri, checksum=_digest(local), row_count=len(rows),
                    schema_hash=sha256(_SCHEMA.serialize().to_pybytes()).hexdigest(),
                )
                if not self.store.exists(key):
                    self.store.upload(local, key, {"Content-Type": "application/parquet"})
            manifest = StagingManifest(PIPELINE, run_id, batch_id, signature, pins, (dataset,))
        if (
            manifest.build_signature != signature or manifest.input_snapshots != pins
            or len(manifest.datasets) != 1 or manifest.datasets[0].uri != uri
            or manifest.datasets[0].row_count != len(plan["basins"])
        ):
            raise ValueError("Curve Number staging manifest does not match the pinned plan")
        staging.commit(manifest)
        return manifest.datasets[0]

    def _spark(self, request, basin_ids, version):
        key = manifest_key(request.output_manifest_uri)
        result = None
        if self.store.exists(key):
            candidate = SparkApplicationResult.from_json(self.store.read(key).decode())
            rejected = sum(item["failed_row_count"] for item in candidate.quality_rows
                           if item["severity"] == "reject")
            keys = self._current_basin_ids(version)
            if len(keys) == len(set(keys)) == len(basin_ids) - rejected and set(keys) <= basin_ids:
                result = candidate
        if result is None:
            result = self.submitter.submit(request)
        if result.application_id != request.application_id:
            raise ValueError("Curve Number Spark returned the wrong application ID")
        if result.status == "succeeded":
            if result.output_manifest_uri != request.output_manifest_uri:
                raise ValueError("Curve Number Spark returned the wrong manifest URI")
            stored = SparkApplicationResult.from_json(self.store.read(key).decode())
            if stored != result:
                raise ValueError("Curve Number Spark result differs from its durable manifest")
        return result

    def execute(self, plan, orchestrator_run_id):
        run_id = plan["pipeline_run_id"]
        if self.config_digest != plan["config_hash"]:
            raise ValueError("Curve Number configuration or AOI changed after planning")
        basin_ids = {row["basin_id"] for row in plan["basins"]}
        if self._prior_run(plan["cn_build_version"], basin_ids):
            return {"status": "skipped", "pipeline_run_id": run_id}
        pins = tuple(PinnedSnapshot(**item) for item in plan["snapshots"])
        signature = plan["build_signature"]
        version = _input_version(self.config_digest, plan["basins"], plan["object_ids"], plan["scope"])
        if version != plan["cn_build_version"] or run_id != f"cn-{version}":
            raise ValueError("Curve Number build version differs from its planned source objects")
        expected = BuildSignature.create(
            snapshots=pins, config_hash=digest([self.config_digest, plan["cn_build_version"]]),
            policy_id=self.policy.policy_id, algorithm_version=self.config.algorithm_version,
            contract_version=self.config.contract_version,
        ).value
        if signature != expected:
            raise ValueError("Curve Number build signature differs from its pinned inputs")
        recorder = MetaRecorder(self.tables)
        audit = SparkAudit(recorder)
        audit_request = SparkAuditRequest(
            pipeline_run_id=run_id, orchestrator_run_id=orchestrator_run_id, job_name=PIPELINE,
            build_signature=signature, config_hash=self.config_digest,
            policy_id=self.policy.policy_id, algorithm_version=self.config.algorithm_version,
            input_snapshots=pins, required_outputs=(OUTPUT,), started_at=datetime.now(UTC),
            input_object_ids=tuple(plan["object_ids"]),
            build_metadata={"cn_build_version": plan["cn_build_version"], "scope": plan["scope"]},
        )
        audit.start(audit_request)
        try:
            staged = self._stage(plan, pins)
            for table in (OUTPUT, QUARANTINE):
                self.tables.ensure_table(tuple(table.split(".")))
            for row in load_dataset_registry(
                self.root / "config/shared/metadata.yaml", catalog_name=self.catalog.name,
            ):
                if row["dataset_id"] == f"{self.catalog.name}.{OUTPUT}":
                    recorder.register_dataset(row)
            request = SparkApplicationRequest(
                application_id=f"cn-{signature[:32]}", pipeline_run_id=run_id, pipeline=PIPELINE,
                entrypoint="flashflood_data.pipelines.silver_curve_number.spark_job",
                snapshots=pins, build_signature=signature,
                output_manifest_uri=f"s3://staging/silver/{PIPELINE}/{run_id}/{signature}/result.json",
                arguments=(staged.uri, str(staged.row_count), self.config_digest,
                           plan["cn_build_version"], plan["scope"], self.aoi_checksum),
            )
            result = self._spark(request, basin_ids, version)
            quality = [{**item, "checked_at": datetime.fromisoformat(item["checked_at"])}
                       for item in result.quality_rows]
            business = tuple(item for item in result.published_snapshots if item.table == OUTPUT)
            auxiliary = tuple(item for item in result.published_snapshots if item.table == QUARANTINE)
            if len(business) + len(auxiliary) != len(result.published_snapshots):
                raise ValueError("Curve Number Spark returned an undeclared output table")
            if result.status == "succeeded":
                completed_audit = replace(
                    audit_request,
                    build_metadata={
                        **audit_request.build_metadata,
                        "publication_mode": result.detail or "committed",
                    },
                )
                audit.finalize_success(completed_audit, business,
                                       auxiliary_outputs=auxiliary, quality_rows=quality)
            elif result.status == "no_data" and not business:
                audit.finalize_no_data(
                    audit_request, detail=result.detail or "no_valid_curve_number_rows",
                    quality_rows=quality, auxiliary_outputs=auxiliary,
                )
            else:
                if quality:
                    recorder.record_qualities(quality)
                raise RuntimeError(result.error_code or f"curve_number_{result.status}")
        except Exception as error:
            audit.finalize_failure(audit_request, f"curve_number_{type(error).__name__.lower()}")
            raise
        return {"status": result.status, "pipeline_run_id": run_id,
                "cn_build_version": plan["cn_build_version"], "snapshots": [asdict(s) for s in business]}


def build_runtime() -> CurveNumberRuntime:
    root = ProjectPaths.discover().root
    settings = LakehouseSettings(_env_file=root / ".env", project_root=root)
    return CurveNumberRuntime(
        root, settings, load_polaris_catalog(settings), PyArrowS3ObjectStore.from_settings(settings),
        SparkGatewaySubmitter(os.getenv("FLASHFLOOD_SPARK_GATEWAY_URL",
                                       "http://spark-submit-gateway:8090")),
    )
