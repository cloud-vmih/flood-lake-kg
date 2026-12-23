"""Production static build: pinned inputs, specialized staging, Spark and Meta."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict, replace
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.expressions import And, EqualTo, In
from pyproj import Transformer
from shapely import from_wkb
from shapely.geometry import box
from shapely.ops import transform as transform_geometry

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_river.pipeline import select_current_source_object
from flashflood_data.pipelines.silver_static_features.execution_plan import build_execution_plan
from flashflood_data.pipelines.silver_static_features.flow import compute_flow
from flashflood_data.pipelines.silver_static_features.group_cache import (
    CACHE_GROUPS,
    StaticGroupCache,
    dependency_identity,
    dependency_signature,
)
from flashflood_data.pipelines.silver_static_features.models import BasinKey
from flashflood_data.pipelines.silver_static_features.native_inputs import select_native_direction
from flashflood_data.pipelines.silver_static_features.native_reference import (
    METHOD as NATIVE_REFERENCE_METHOD,
)
from flashflood_data.pipelines.silver_static_features.native_reference import (
    ROLE as NATIVE_REFERENCE_ROLE,
)
from flashflood_data.pipelines.silver_static_features.native_reference import (
    compute_native_reference,
)
from flashflood_data.pipelines.silver_static_features.outlet import (
    HydroRiverIndex,
    derive_outlet_hint,
)
from flashflood_data.pipelines.silver_static_features.pipeline import StaticFeaturePipeline
from flashflood_data.pipelines.silver_static_features.pipeline_config import (
    load_static_feature_pipeline_config,
)
from flashflood_data.pipelines.silver_static_features.publication import reusable_versions
from flashflood_data.pipelines.silver_static_features.quality import POLICY_ID
from flashflood_data.pipelines.silver_static_features.raster_inputs import (
    _digest,
    _key,
    compute_basin_terrain,
)
from flashflood_data.pipelines.silver_static_features.revisions import (
    POLICY_ID as SOURCE_SELECTION_POLICY_ID,
)
from flashflood_data.pipelines.silver_static_features.revisions import select_static_revisions
from flashflood_data.pipelines.silver_static_features.source_features import (
    DEPTHS,
    SOIL_FIELDS,
    STATISTICS,
    compute_atlas,
    compute_landcover,
    compute_soil,
)
from flashflood_data.shared.geospatial.hydrosheds import SOURCE_ID as HYDROSHEDS_DIR_SOURCE
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import (
    PinnedSnapshot,
    SparkApplicationRequest,
    StagedDataset,
)
from flashflood_data.shared.spark.quality import quality_rows as serialize_quality_rows
from flashflood_data.shared.spark.staging import SparkStaging, StagingConflict, StagingManifest
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

PIPELINE_ID = "silver_basin_static_features"
LOGGER = logging.getLogger(__name__)
OUTPUTS = ("silver.basin_static_feature", "silver.basin_feature_lineage")


class StaticFeatureRuntime:
    def __init__(self):
        paths = ProjectPaths.discover()
        self.root = paths.root
        self.settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
        self.catalog = load_polaris_catalog(self.settings)
        self.store = PyArrowS3ObjectStore.from_settings(self.settings)
        self.tables = IcebergTableStore(self.catalog)
        self.meta = MetaRecorder(self.tables)
        config = load_static_feature_pipeline_config(
            paths.root / "config/pipelines/silver/basin_static_features.yaml",
        )
        policy = (paths.root / "config/quality/silver_static_features.yaml").read_bytes()
        self.config = config.model_copy(update={
            "revision_policy_version": f"{config.revision_policy_version}-{SOURCE_SELECTION_POLICY_ID}-{sha256(policy).hexdigest()}",
        })
        self.staging = SparkStaging(self.store)
        self.group_cache = StaticGroupCache(self.store)
        self.steps_document = None
        self.cache = {}
        self.manifests = []
        self.result = None

    def _execution_config(self):
        if "hydrology" not in self.config.feature_groups:
            return self.config
        return self.config.model_copy(update={
            "revision_policy_version": f"{self.config.revision_policy_version}-current-parsed-river-v1",
        })

    def _register(self):
        for name in (*OUTPUTS, "quarantine.rejected_rows", "meta.derived_objects"):
            self.tables.ensure_table(tuple(name.split(".")))
        for row in load_dataset_registry(
            self.root / "config/shared/metadata.yaml", catalog_name=self.catalog.name,
        ):
            if row["dataset_id"] in {f"{self.catalog.name}.{name}" for name in OUTPUTS}:
                self.meta.register_dataset(row)

    def _complete(self, document):
        record = self.tables.get_meta_row(
            ("meta", "pipeline_runs"), {"pipeline_run_id": document["pipeline_run_id"]},
        )
        if not record or record["status"] not in {"succeeded", "succeeded_with_warning"}:
            return False
        if json.loads(record["metrics_json"])["build_signature"] != document["build_signature"]:
            return False
        version = document["feature_build_version"]
        features = self.catalog.load_table(("silver", "basin_static_feature")).scan(
            row_filter=EqualTo("feature_build_version", version),
        ).to_arrow().to_pylist()
        lineages = self.catalog.load_table(("silver", "basin_feature_lineage")).scan(
            row_filter=EqualTo("feature_build_version", version),
        ).to_arrow().to_pylist()
        expected = {(row["basin_id"], row["basin_version"]) for row in document["basins"]}
        actual = {(row["basin_id"], row["basin_version"]) for row in features}
        rejected = set()
        for rejection in self.catalog.load_table(("quarantine", "rejected_rows")).scan(
            row_filter=EqualTo("pipeline_run_id", document["pipeline_run_id"]),
        ).to_arrow().to_pylist():
            if rejection["target_dataset_id"] != "silver.basin_static_feature":
                continue
            row = json.loads(rejection["record_json"])
            if row.get("feature_build_version") == version:
                rejected.add((row["basin_id"], row["basin_version"]))
        expected_lineage = {
            (row["basin_id"], row["basin_version"], object_id, "dem")
            for row in document["basins"] if (row["basin_id"], row["basin_version"]) in actual
            for object_id in row["dem_object_ids"]
        } | {
            (row["basin_id"], row["basin_version"], item["object_id"], item["group"])
            for row in document["basins"] if (row["basin_id"], row["basin_version"]) in actual
            for item in row.get("extra_inputs", [])
        }
        cache_records = self._registry_rows({
            entry["object_id"] for basin in document["basins"]
            if (basin["basin_id"], basin["basin_version"]) in actual
            for entry in document.get("group_cache", {}).get(basin["basin_id"], {}).values()
            if entry.get("object_id")
        })
        for basin in document["basins"]:
            if (basin["basin_id"], basin["basin_version"]) not in actual:
                continue
            for group, entry in document.get("group_cache", {}).get(basin["basin_id"], {}).items():
                if not entry.get("object_id"):
                    return False
                record = cache_records.get(entry["object_id"])
                if not record or record["checksum"] != entry["checksum"] or record["object_uri"] != entry["uri"]:
                    return False
                expected_lineage.add((basin["basin_id"], basin["basin_version"], entry["object_id"], f"cache_{group}"))
        if "hydrology" in document.get("feature_groups", []):
            for row in self.tables.get_keyed_rows(
                ("meta", "derived_objects"), {"feature_build_version": version},
            ):
                if (row["basin_id"], row["basin_version"]) in actual:
                    uri_key = _key(row["object_uri"], "derived")
                    if not self.store.exists(uri_key) or self.store.sha256(uri_key) != row["checksum"]:
                        return False
                    expected_lineage.add((row["basin_id"], row["basin_version"], row["object_id"], row["role"]))
            for basin_id, basin_version in actual:
                roles = {item[3] for item in expected_lineage if item[:2] == (basin_id, basin_version)}
                if not {"flow_direction", "flow_accumulation"}.issubset(roles):
                    return False
        actual_lineage = {
            (row["basin_id"], row["basin_version"], row["object_id"], row["role"])
            for row in lineages
        }
        quality = self.tables.get_keyed_rows(
            ("meta", "quality_results"), {"pipeline_run_id": document["pipeline_run_id"]},
        )
        refs = self.tables.get_keyed_rows(
            ("meta", "table_snapshot_ref"), {"pipeline_run_id": document["pipeline_run_id"]},
        )
        output_refs = {row["table_name"] for row in refs if row["role"] == "output"}
        edges = self.tables.get_keyed_rows(
            ("meta", "lineage_edges"), {"pipeline_run_id": document["pipeline_run_id"]},
        )
        return (
            actual.isdisjoint(rejected) and actual | rejected == expected
            and len(features) == len(actual) and bool(actual)
            and actual_lineage == expected_lineage and len(lineages) == len(expected_lineage)
            and bool(quality) and bool(edges) and set(OUTPUTS).issubset(output_refs)
        )

    def plan(self, orchestrator_run_id: str, basin_ids=None) -> str:
        self._register()
        tables = {
            name: self.catalog.load_table(tuple(name.split(".")))
            for name in self.config.input_tables.model_dump().values()
        }
        snapshots = []
        for name, table in tables.items():
            current = table.current_snapshot()
            if current is None:
                raise ValueError(f"static input has no snapshot: {name}")
            snapshots.append(PinnedSnapshot(name, current.snapshot_id))
        ids = {item.table: item.snapshot_id for item in snapshots}
        basins = tables["silver.dim_basin"].scan(
            snapshot_id=ids["silver.dim_basin"], selected_fields=(
                "basin_id", "basin_version", "geometry_wkb", "quality_status", "is_endorheic",
            ),
        ).to_arrow().to_pylist()
        if len({row["basin_version"] for row in basins}) != 1:
            raise ValueError("static build requires one explicit basin version")
        if basin_ids is not None:
            if not isinstance(basin_ids, list) or not basin_ids or any(
                not isinstance(value, str) or not value.isdecimal() for value in basin_ids
            ) or len(set(basin_ids)) != len(basin_ids):
                raise ValueError("basin_ids must be distinct numeric strings")
            basins = [row for row in basins if row["basin_id"] in basin_ids]
            if {row["basin_id"] for row in basins} != set(basin_ids):
                raise ValueError("requested basins are missing from pinned dim_basin")
        if not basins or any(row["quality_status"] not in {"passed", "warning"} for row in basins):
            raise ValueError("static basin input is empty or unusable")
        basins.sort(key=lambda row: row["basin_id"])
        groups = set(self.config.feature_groups)
        source_ids = {"cop_dem_glo30_2024_1"}
        if "hydrology" in groups:
            source_ids.add("hydrorivers_v10")
            source_ids.add(HYDROSHEDS_DIR_SOURCE)
        if "soil" in groups:
            source_ids.add("soilgrids_2_0")
        if "landcover" in groups:
            source_ids.add("esa_worldcover_2021_v200")
        if "atlas" in groups:
            source_ids.add("basinatlas_v10")
        available_sources = tables["meta.source_objects"].scan(
            snapshot_id=ids["meta.source_objects"], row_filter=And(
                In("source_id", sorted(source_ids)), EqualTo("status", "available"),
            ),
        ).to_arrow().to_pylist()
        sources = select_static_revisions(available_sources)
        by_id = {row["object_id"]: row for row in sources}
        if not by_id:
            raise ValueError("static DEM inputs are unavailable")
        rasters = tables["bronze.raster_coverage"].scan(
            snapshot_id=ids["bronze.raster_coverage"], row_filter=In("object_id", list(by_id)),
        ).to_arrow().to_pylist()
        atlas_by_id = {}
        if "atlas" in groups:
            for item in tables["bronze.basin_polygon_raw"].scan(
                snapshot_id=ids["bronze.basin_polygon_raw"],
                row_filter=And(EqualTo("source_id", "basinatlas_v10"), In("object_id", list(by_id))),
            ).to_arrow().to_pylist():
                fields = json.loads(item["source_fields_json"])
                identifier = str(int(fields.get("HYBAS_ID", item["source_feature_id"])))
                if identifier in atlas_by_id:
                    raise ValueError("ambiguous BasinATLAS revisions")
                atlas_by_id[identifier] = {"fields": fields, "object_id": item["object_id"]}
        river_network = None
        river_object_id = None
        if "hydrology" in groups:
            river_sources = {
                row["object_id"]: row for row in available_sources if row["source_id"] == "hydrorivers_v10"
            }
            parsed_ids = set()
            river_table = tables["bronze.river_reach_raw"]
            if river_sources:
                parsed_ids = set(river_table.scan(
                    snapshot_id=ids["bronze.river_reach_raw"], selected_fields=("object_id",),
                    row_filter=In("object_id", list(river_sources)),
                ).to_arrow().column("object_id").to_pylist())
            river_object_id = select_current_source_object(
                parsed_ids, list(river_sources.values()), "hydrorivers_v10",
            )
            by_id[river_object_id] = river_sources[river_object_id]
            rivers = river_table.scan(
                snapshot_id=ids["bronze.river_reach_raw"], row_filter=EqualTo("object_id", river_object_id),
            ).to_arrow().to_pylist()
            river_network = HydroRiverIndex(rivers)
        objects = {}
        scoped = []
        for row in basins:
            geometry = from_wkb(row["geometry_wkb"])
            context_m = (self.config.hydrology_context_buffer_m if "hydrology" in groups
                         else 2 * self.config.terrain_resolution_m)
            to_metric = Transformer.from_crs("EPSG:4326", self.config.processing_crs, always_xy=True).transform
            to_wgs84 = Transformer.from_crs(self.config.processing_crs, "EPSG:4326", always_xy=True).transform
            dem_extent = transform_geometry(to_wgs84, transform_geometry(to_metric, geometry).buffer(context_m))
            matching = [
                item for item in rasters
                if by_id[item["object_id"]]["source_id"] == "cop_dem_glo30_2024_1"
                and box(*item["bbox_wgs84"]).intersects(dem_extent)
            ]
            if not matching:
                raise ValueError(f"no DEM covers basin {row['basin_id']}")
            # Overlapping revisions of the exact same coverage must be resolved,
            # rather than letting raster merge pick a revision by input order.
            bboxes = [tuple(item["bbox_wgs84"]) for item in matching]
            if len(set(bboxes)) != len(bboxes):
                raise ValueError("ambiguous DEM revisions: duplicate tile coverage")
            for item in matching:
                source = by_id[item["object_id"]]
                if item["quality_status"] not in {"passed", "warning"} or item["checksum"] != source["checksum"]:
                    raise ValueError("DEM inventory is inconsistent with Meta")
                objects[item["object_id"]] = {
                    key: source[key] for key in ("object_id", "object_uri", "checksum", "size_bytes")
                }
            extra_inputs = []
            native_direction = None
            if "hydrology" in groups:
                native_direction = select_native_direction(rasters, by_id, geometry)
                source = by_id[native_direction["object_id"]]
                objects[source["object_id"]] = {key: source[key] for key in ("object_id", "object_uri", "checksum", "size_bytes")}
                extra_inputs.append({"group": "native_flow_direction", "object_id": source["object_id"]})
            for group, source_id in (("soil", "soilgrids_2_0"), ("landcover", "esa_worldcover_2021_v200")):
                if group not in groups:
                    continue
                selected = [
                    item for item in rasters if by_id[item["object_id"]]["source_id"] == source_id
                    and box(*item["bbox_wgs84"]).intersects(geometry)
                ]
                if group == "soil":
                    selected = [item for item in selected if item["property"] in SOIL_FIELDS
                                and item["depth_interval"] in DEPTHS and item["statistic"] in STATISTICS]
                    matrix = {(item["property"], item["depth_interval"], item["statistic"]) for item in selected}
                    required = {(prop, depth, stat) for prop in SOIL_FIELDS for depth in DEPTHS for stat in STATISTICS}
                    if matrix != required:
                        raise ValueError(f"incomplete SoilGrids matrix for basin {row['basin_id']}")
                if not selected:
                    raise ValueError(f"missing {group} inputs for basin {row['basin_id']}")
                tile_keys = [(item["property"], item["depth_interval"], item["statistic"], tuple(item["bbox_wgs84"])) for item in selected]
                if len(tile_keys) != len(set(tile_keys)):
                    raise ValueError(f"ambiguous {group} tile revisions")
                for item in selected:
                    source = by_id[item["object_id"]]
                    if item["quality_status"] not in {"passed", "warning"} or item["checksum"] != source["checksum"] or not item["crs"]:
                        raise ValueError(f"invalid {group} inventory")
                    objects[item["object_id"]] = {key: source[key] for key in ("object_id", "object_uri", "checksum", "size_bytes")}
                    extra_inputs.append({"group": group, "object_id": item["object_id"], "property": item["property"],
                                         "depth": item["depth_interval"], "statistic": item["statistic"]})
            if river_network is not None and river_network.intersects(geometry):
                source = by_id[river_object_id]
                objects[river_object_id] = {
                    key: source[key] for key in ("object_id", "object_uri", "checksum", "size_bytes")
                }
                extra_inputs.append({"group": "river", "object_id": river_object_id})
            outlet_reference = None
            if river_network is not None:
                outlet_reference = derive_outlet_hint(
                    row["basin_id"], geometry, river_network, processing_crs=self.config.processing_crs,
                    tolerance_m=self.config.outlet_snap_tolerance_m,
                )
                if outlet_reference:
                    known_river_objects = {item["object_id"] for item in extra_inputs if item["group"] == "river"}
                    for object_id in outlet_reference["object_ids"]:
                        source = by_id[object_id]
                        objects[object_id] = {key: source[key] for key in ("object_id", "object_uri", "checksum", "size_bytes")}
                        if object_id not in known_river_objects:
                            extra_inputs.append({"group": "river", "object_id": object_id})
            atlas = atlas_by_id.get(row["basin_id"])
            if "atlas" in groups:
                if atlas is None or atlas["object_id"] not in by_id:
                    raise ValueError(f"missing BasinATLAS for basin {row['basin_id']}")
                source = by_id[atlas["object_id"]]
                objects[source["object_id"]] = {key: source[key] for key in ("object_id", "object_uri", "checksum", "size_bytes")}
                extra_inputs.append({"group": "atlas", "object_id": source["object_id"]})
            scoped.append({
                "basin_id": row["basin_id"], "basin_version": row["basin_version"],
                "geometry_hex": row["geometry_wkb"].hex(),
                "dem_object_ids": sorted({item["object_id"] for item in matching}),
                "extra_inputs": extra_inputs, "atlas": atlas, "outlet_reference": outlet_reference,
                "native_direction_object_id": native_direction["object_id"] if native_direction else None,
                "is_endorheic": row["is_endorheic"],
            })
        plan_config = self._execution_config()
        execution = build_execution_plan(
            pipeline_run_id=orchestrator_run_id, config=plan_config, snapshots=snapshots,
            basins=[BasinKey(basin_id=row["basin_id"], basin_version=row["basin_version"]) for row in scoped],
        )
        build_id = f"static-{execution.build_signature[:32]}"
        execution = build_execution_plan(
            pipeline_run_id=build_id, config=plan_config, snapshots=snapshots,
            basins=[basin for batch in execution.batches for basin in batch.basins],
        )
        relative = f"silver/{PIPELINE_ID}/{sha256(orchestrator_run_id.encode()).hexdigest()[:24]}"
        document = {
            "pipeline_run_id": build_id, "orchestrator_run_id": orchestrator_run_id,
            "build_signature": execution.build_signature, "config_hash": execution.config_hash,
            "feature_build_version": f"static-{execution.build_signature}",
            "algorithm_version": self.config.transform_version, "feature_groups": list(self.config.feature_groups),
            "processing_crs": self.config.processing_crs,
            "min_valid_coverage_fraction": self.config.min_valid_coverage_fraction,
            "snapshots": [asdict(item) for item in execution.snapshots],
            "basins": scoped, "objects": objects, "relative_root": relative,
        }
        self._prepare_group_cache(document)
        reusable = self._reusable_publications(document)
        document["reused_publications"] = reusable
        selection = self._spark_dirty_selection(document)
        document["requested_basins"] = document["basins"]
        document["reused_publications"] = reusable
        dirty = {row["basin_id"] for row in selection["dirty_basins"]}
        document["basins"] = [row for row in scoped if row["basin_id"] in dirty]
        document["planning"] = selection
        # Publication scope contains only dirty basins. Pinned snapshots remain
        # in the build identity/audit; clean basins keep their original versions.
        execution = build_execution_plan(
            pipeline_run_id=build_id, config=plan_config, snapshots=snapshots,
            basins=[BasinKey(basin_id=row["basin_id"], basin_version=row["basin_version"])
                    for row in document["basins"]],
        )
        document.update(
            pipeline_run_id=f"static-{execution.build_signature[:32]}",
            build_signature=execution.build_signature,
            feature_build_version=f"static-{execution.build_signature}",
        )
        document["action"] = ("reuse_all" if not document["basins"] else
                              "skip" if self._complete(document) else "build_or_repair")
        directory = self.settings.staging_root / relative
        directory.mkdir(parents=True, exist_ok=True)
        # Spark runs as a separate user; only nonsecret staging data is shared.
        for path in (directory, *directory.parents):
            if path == self.settings.staging_root.parent:
                break
            path.chmod(0o755)
        local = directory / "plan.json"
        local.write_text(json.dumps(document, sort_keys=True), encoding="utf-8")
        self.store.upload(local, f"staging/{relative}/plan.json", {})
        return f"s3://staging/{relative}/plan.json"

    def _spark_dirty_selection(self, document):
        """Submit read-only Spark selection after cache/audit evidence is verified."""
        directory = self._local(document['relative_root'])
        directory.mkdir(parents=True, exist_ok=True)
        for path in (directory, *directory.parents):
            if path == self.settings.staging_root.parent:
                break
            path.chmod(0o755)
        local = directory / 'planning-input.json'
        local.write_text(json.dumps(document, sort_keys=True), encoding='utf-8')
        local.chmod(0o644)
        checksum = _digest(local)
        self.store.upload(local, f"staging/{document['relative_root']}/planning-input.json", {})
        uri = f"s3://staging/{document['relative_root']}/planning-result-{checksum}.json"
        request = SparkApplicationRequest(
            application_id=f"static-plan-{checksum[:24]}", pipeline_run_id=document['pipeline_run_id'],
            pipeline=PIPELINE_ID, entrypoint='flashflood_data.pipelines.silver_static_features.spark_planner',
            snapshots=tuple(PinnedSnapshot(**row) for row in document['snapshots']),
            build_signature=document['build_signature'], output_manifest_uri=uri,
            arguments=(f'plan_relative={local.relative_to(self.settings.staging_root)}', f'plan_checksum={checksum}'),
        )
        result = SparkGatewaySubmitter(os.environ.get(
            'FLASHFLOOD_SPARK_GATEWAY_URL', 'http://spark-submit-gateway:8090',
        )).submit(request)
        if result.status != 'succeeded' or result.output_manifest_uri != uri or result.published_snapshots:
            raise RuntimeError(result.error_code or 'static Spark planning failed')
        report = json.loads(self.store.read(_key(uri, 'staging')))
        from flashflood_data.pipelines.silver_static_features.spark_planner import (
            validate_selection,
        )
        validate_selection(document, report, request.application_id, checksum)
        return report

    def _local(self, relative: str) -> Path:
        path = (self.settings.staging_root / relative).resolve()
        if not path.is_relative_to(self.settings.staging_root):
            raise ValueError("static staging path is unsafe")
        return path

    def execute(self, plan_uri: str) -> dict:
        document = json.loads(self.store.read(_key(plan_uri, "staging")))
        self.steps_document = document
        snapshots = [PinnedSnapshot(**row) for row in document["snapshots"]]
        plan = build_execution_plan(
            pipeline_run_id=document["pipeline_run_id"], config=self._execution_config(), snapshots=snapshots,
            basins=[BasinKey(basin_id=row["basin_id"], basin_version=row["basin_version"]) for row in document["basins"]],
        )
        if plan.build_signature != document["build_signature"]:
            raise ValueError("static config changed after planning")
        self._prepare_group_cache(document)
        self._validate_reused_publications(document)
        if not document["basins"]:
            return {
                "status": "skipped", "reason": "all_basins_have_audited_versions",
                "counts": {"requested": len(document.get("requested_basins", [])), "dirty": 0,
                           "reused": len(document.get("reused_publications", {}))},
                "reused_publications": document.get("reused_publications", {}),
                "outputs": list(OUTPUTS),
            }
        if self._complete(document):
            return {"status": "skipped", "build_signature": plan.build_signature, "outputs": list(OUTPUTS)}
        self._register()
        document["batches"] = []
        self.result = None
        self.cache = {}
        self.manifests = []
        self.extracted_tiles = {}
        self._batch_cache_records = None
        self._known_cache_records = self._registry_rows({
            entry["object_id"] for entries in document.get("group_cache", {}).values()
            for entry in entries.values() if entry.get("object_id")
        })
        document["cache_counts"] = {"computed": {}, "reused": {}}
        self._start_audit(plan)
        try:
            with TemporaryDirectory(prefix="static-build-") as temporary:
                self.work = Path(temporary)
                StaticFeaturePipeline(self).run(plan)
        except Exception as error:
            # A post-audit cleanup failure must not erase durable success.
            if self.result is None:
                self.auditor.finalize_failure(
                    self.audit_request, f"static_{type(error).__name__.lower()}",
                )
            raise
        return self.result

    def _resume_batch(self, plan, batch):
        document = self.steps_document
        run_scope = document["relative_root"].split("/")[-1]
        manifest = self.staging.load_completed(PIPELINE_ID, run_scope, batch.batch_id)
        if manifest is None:
            return False
        if (
            manifest.pipeline != PIPELINE_ID or manifest.pipeline_run_id != run_scope
            or manifest.batch_id != batch.batch_id
            or manifest.build_signature != plan.build_signature
            or manifest.input_snapshots != plan.snapshots
        ):
            raise StagingConflict("completed static batch belongs to another build")
        expected = self._stage_schemas()
        datasets = {Path(item.uri).name: item for item in manifest.datasets}
        if set(datasets) != set(expected):
            raise StagingConflict("completed static batch has unexpected datasets")
        directory = self._local(f"{document['relative_root']}/{batch.batch_id}")
        directory.mkdir(parents=True, exist_ok=True)
        directory.chmod(0o755)
        checksums = {}
        for name, schema in expected.items():
            item = datasets[name]
            uri = f"s3://staging/{document['relative_root']}/{batch.batch_id}/{name}"
            if item.uri != uri or item.schema_hash != sha256(str(schema).encode()).hexdigest():
                raise StagingConflict("completed static dataset identity mismatch")
            object_key = _key(uri, "staging")
            if not self.store.exists(object_key) or self.store.sha256(object_key) != item.checksum:
                raise StagingConflict("completed static staging is missing or corrupt")
            local = directory / name
            if not local.exists() or _digest(local) != item.checksum:
                self.store.download(object_key, local)
            if _digest(local) != item.checksum:
                raise StagingConflict("restored static staging checksum mismatch")
            if not pq.read_schema(local).equals(schema) or pq.read_metadata(local).num_rows != item.row_count:
                raise StagingConflict("completed static staging schema/count mismatch")
            local.chmod(0o644)
            checksums[name] = item.checksum
        (directory / "_SUCCESS").write_text("", encoding="utf-8")
        for basin in getattr(batch, "basins", ()):
            entries = document.get("group_cache", {}).get(basin.basin_id, {})
            if any(not entry.get("object_id") for entry in entries.values()):
                raise StagingConflict("completed batch references missing group cache artifacts")
        self.manifests.append(manifest)
        document.setdefault("batches", []).append({"batch_id": batch.batch_id, "checksums": checksums})
        return True

    @staticmethod
    def _stage_schemas():
        return {
            "features.parquet": table_schema(("silver", "basin_static_feature")).append(
                pa.field("dem_coverage_fraction", pa.float64(), nullable=False),
            ).append(pa.field("soil_coverage_fraction", pa.float64(), nullable=False)).append(
                pa.field("landcover_coverage_fraction", pa.float64(), nullable=False),
            ).append(
                pa.field("hydrology_coverage_fraction", pa.float64(), nullable=True),
            ).append(pa.field("hydrology_status", pa.string(), nullable=False)).append(
                pa.field("hydrology_diagnostics_json", pa.string(), nullable=True),
            ),
            "lineage.parquet": table_schema(("silver", "basin_feature_lineage")),
        }

    def _prepare_group_cache(self, document):
        document["group_cache"] = {}
        if not self.config.enable_group_cache:
            return
        for basin in document.get("requested_basins", document["basins"]):
            entries = document["group_cache"].setdefault(basin["basin_id"], {})
            for group in self.config.feature_groups:
                if group not in CACHE_GROUPS or (group == "terrain" and "hydrology" in self.config.feature_groups):
                    continue
                identity = dependency_identity(document, basin, group, self.config)
                cached = self.group_cache.load(identity)
                entries[group] = {"signature": dependency_signature(identity),
                                  "action": "reuse" if cached else "compute"}
                if cached:
                    entries[group].update(object_id=cached.object_id, uri=cached.dataset.uri,
                                          checksum=cached.dataset.checksum)

    def _reusable_publications(self, document):
        if not self.config.enable_group_cache or "hydrology" in self.config.feature_groups:
            return {}
        basins = document["basins"]
        if not basins:
            return {}
        predicate = In("basin_id", [row["basin_id"] for row in basins])
        features = self.catalog.load_table(("silver", "basin_static_feature")).scan(
            row_filter=predicate,
        ).to_arrow().to_pylist()
        lineages = self.catalog.load_table(("silver", "basin_feature_lineage")).scan(
            row_filter=predicate,
        ).to_arrow().to_pylist()
        audited = {}
        for run_id in sorted({row["pipeline_run_id"] for row in features}):
            keys = {"pipeline_run_id": run_id}
            run = self.tables.get_meta_row(("meta", "pipeline_runs"), keys)
            if (not run or run["status"] not in {"succeeded", "succeeded_with_warning"}
                    or run["job_name"] != PIPELINE_ID or run["config_hash"] != document["config_hash"]):
                continue
            metrics = json.loads(run["metrics_json"])
            refs = self.tables.get_keyed_rows(("meta", "table_snapshot_ref"), keys)
            refs = {row["table_name"]: row for row in refs if row["role"] == "output"
                    and row["quality_status"] in {"passed", "warning"}}
            if any(name not in refs or refs[name]["iceberg_snapshot_id"] != metrics.get("output_snapshots", {}).get(name)
                   for name in OUTPUTS):
                continue
            quality = self.tables.get_keyed_rows(("meta", "quality_results"), keys)
            if not quality or any(row["severity"] == "fatal" and row["status"] != "passed" for row in quality):
                continue
            # Keep mixed accepted/rejected builds together so _complete can
            # reconcile quarantine on rerun. Until rejection dependencies have a
            # per-basin manifest, never drop accepted rows from that repair scope.
            if any(row["severity"] == "reject" and row["status"] != "passed" for row in quality):
                continue
            if not self.tables.get_keyed_rows(("meta", "lineage_edges"), keys):
                continue
            audited[run_id] = f"static-{metrics['build_signature']}"
        reusable = reusable_versions(document, features, lineages, audited_runs=audited)
        registry = self._registry_rows({entry["object_id"] for basin_id in reusable
                                        for entry in document["group_cache"][basin_id].values()})
        for basin_id in list(reusable):
            for entry in document["group_cache"][basin_id].values():
                record = registry.get(entry["object_id"])
                if not record or record["checksum"] != entry["checksum"] or record["object_uri"] != entry["uri"]:
                    del reusable[basin_id]
                    break
        return reusable

    def _registry_rows(self, object_ids):
        if not object_ids:
            return {}
        rows = self.catalog.load_table(("meta", "derived_objects")).scan(
            row_filter=In("object_id", sorted(object_ids)),
        ).to_arrow().to_pylist()
        if len({row["object_id"] for row in rows}) != len(rows):
            raise StagingConflict("duplicate static derived registry object IDs")
        return {row["object_id"]: row for row in rows}

    def _validate_reused_publications(self, document):
        selected = document.get("reused_publications", {})
        if not selected:
            return
        scope = {**document, "basins": document["requested_basins"]}
        current = self._reusable_publications(scope)
        if any(current.get(key) != value for key, value in selected.items()):
            raise StagingConflict("reused static publication changed after planning; replan required")

    def _raw_file(self, document, object_id, suffix):
        if object_id not in self.cache:
            source = document["objects"][object_id]
            local = self.work / f"{object_id}{suffix}"
            self.store.download(_key(source["object_uri"], self.settings.raw_bucket), local)
            if local.stat().st_size != source["size_bytes"] or _digest(local) != source["checksum"]:
                raise ValueError("Raw static checksum/size mismatch")
            self.cache[object_id] = local
        return self.cache[object_id]

    def _flush_group_cache_registry(self):
        pending = self._batch_cache_records
        if pending:
            self.tables.upsert_meta_rows(("meta", "derived_objects"), ("object_id",), list(pending.values()))
            self._known_cache_records.update(pending)
        self._batch_cache_records = None

    def _group_metrics(self, plan, basin, group, compute):
        document = self.steps_document
        if not self.config.enable_group_cache:
            return compute()
        identity = dependency_identity(document, basin, group, self.config)
        entry = document["group_cache"][basin["basin_id"]][group]
        if entry["signature"] != dependency_signature(identity):
            raise ValueError("static group dependencies changed after planning")
        cached = self.group_cache.load(identity)
        action = "reused"
        if cached is None:
            cached = self.group_cache.save(identity, compute(), plan.snapshots)
            action = "computed"
        counts = document["cache_counts"][action]
        counts[group] = counts.get(group, 0) + 1
        entry.update(action=action, object_id=cached.object_id, uri=cached.dataset.uri, checksum=cached.dataset.checksum)
        record = {
            "object_id": cached.object_id, "object_uri": cached.dataset.uri,
            "checksum": cached.dataset.checksum, "size_bytes": cached.size_bytes,
            "media_type": "application/json", "basin_id": basin["basin_id"],
            "basin_version": basin["basin_version"], "feature_build_version": document["feature_build_version"],
            "algorithm_version": identity["algorithm_version"], "role": f"cache_{group}",
            "input_object_ids_json": json.dumps(sorted({item["object_id"] for item in identity["inputs"]})),
            "pipeline_run_id": plan.pipeline_run_id,
        }
        known = getattr(self, "_known_cache_records", None)
        existing = (known.get(cached.object_id) if known is not None else
                    self.tables.get_meta_row(("meta", "derived_objects"), {"object_id": cached.object_id}))
        if existing:
            # Reuse preserves the first producing build/run instead of rewriting history.
            stable = set(record) - {"feature_build_version", "pipeline_run_id"}
            if any(existing[key] != record[key] for key in stable):
                raise StagingConflict("static group cache registry conflict")
        else:
            pending = getattr(self, "_batch_cache_records", None)
            if pending is not None:
                pending[cached.object_id] = record
            else:
                self.tables.upsert_meta_row(("meta", "derived_objects"), ("object_id",), record)
        LOGGER.info("Static group %s for basin %s: %s", group, basin["basin_id"], action)
        return dict(cached.metrics)

    def _compute_source_group(self, basin, group, geometry):
        document = self.steps_document
        if group == "atlas":
            return compute_atlas(basin["atlas"]["fields"])
        inputs = [item for item in basin["extra_inputs"] if item["group"] == group]
        if group == "landcover":
            return compute_landcover([self._raw_file(document, item["object_id"], ".tif") for item in inputs], geometry)
        paths = {}
        for item in inputs:
            paths.setdefault((item["property"], item["depth"], item["statistic"]), []).append(
                self._raw_file(document, item["object_id"], ".tif"),
            )
        return compute_soil(paths, geometry)

    def stage_batch(self, plan, batch):
        if self._resume_batch(plan, batch):
            LOGGER.info("Reused completed static batch %s", batch.batch_id)
            return
        self._batch_cache_records = {}
        document = self.steps_document
        basins = {row["basin_id"]: row for row in document["basins"]}
        features, lineage = [], []
        for key in batch.basins:
            LOGGER.info("Computing static basin %s with groups %s", key.basin_id, self.config.feature_groups)
            basin = basins[key.basin_id]
            work = self.work / key.basin_id
            work.mkdir(exist_ok=True)

            def terrain_compute(basin=basin, work=work):
                return compute_basin_terrain(
                    basin, [self._raw_file(document, oid, ".dem") for oid in basin["dem_object_ids"]],
                    work, processing_crs=self.config.processing_crs,
                    terrain_resolution_m=self.config.terrain_resolution_m,
                    context_buffer_m=self.config.hydrology_context_buffer_m if "hydrology" in self.config.feature_groups else None,
                    extracted_tiles=self.extracted_tiles,
                )

            # Hydrology requires an actual mosaic; metrics-only cache cannot supply it.
            terrain = (terrain_compute() if "hydrology" in self.config.feature_groups else
                       self._group_metrics(plan, basin, "terrain", terrain_compute))
            geometry = from_wkb(bytes.fromhex(basin["geometry_hex"]))
            if "hydrology" in self.config.feature_groups:
                native_object_id = basin.get("native_direction_object_id")
                if not native_object_id:
                    raise ValueError("hydrology plan has no pinned native direction input; replan required")
                native_reference, native_artifact = compute_native_reference(
                    self._raw_file(document, native_object_id, ".zip"), geometry, basin.get("outlet_reference"), work,
                    min_coverage=self.config.min_valid_coverage_fraction, source_object_id=native_object_id,
                )
                basin["outlet_reference"] = native_reference["validated_reference"]
                flow, derived_paths = compute_flow(
                    work / "basin-dem.tif", geometry, work,
                    stream_threshold_cells=self.config.stream_threshold_cells,
                    min_coverage=self.config.min_valid_coverage_fraction,
                    outlet_hint=(basin.get("outlet_reference") or {}).get("point"),
                    snap_tolerance_m=self.config.outlet_snap_tolerance_m,
                    require_outlet_reference=True,
                    sink_references=(basin.get("outlet_reference") or {}).get("sinks"),
                    basin_is_endorheic=bool(basin.get("is_endorheic")) or (basin.get("outlet_reference") or {}).get("kind") == "endorheic",
                )
                derived_paths.append(native_artifact)
                if native_reference["native_reference_status"] != "passed":
                    flow.update(hydrology_status="rejected", tc_hours=None, kb_fast_hours=None,
                                kb_central_hours=None, kb_slow_hours=None)
                    flow.setdefault("hydrology_reasons", []).append("native_direction_reference_failed")
                flow["native_reference_diagnostics"] = {
                    key: native_reference[key] for key in ("method", "source_object_id", "native_reference_status",
                                                          "native_reference_reasons", "native_reference_pixel_fraction")
                }
                terrain.update(flow)
                for role, path in derived_paths:
                    artifact_method = NATIVE_REFERENCE_METHOD if role == NATIVE_REFERENCE_ROLE else self.config.hydrology_method
                    checksum = _digest(path)
                    object_id = sha256(f"{key.basin_id}:{document['feature_build_version']}:{role}:{checksum}".encode()).hexdigest()
                    object_key = f"derived/silver_static_features/{object_id}/{role}{path.suffix}"
                    if self.store.exists(object_key):
                        if self.store.sha256(object_key) != checksum:
                            raise ValueError("derived hydrology checksum conflict")
                    else:
                        staged_key = f"staging/{document['relative_root']}/{batch.batch_id}/{key.basin_id}-{role}{path.suffix}"
                        self.store.upload(path, staged_key, {})
                        if self.store.sha256(staged_key) != checksum:
                            raise ValueError("derived staging checksum mismatch")
                        self.store.copy(staged_key, object_key)
                        if self.store.sha256(object_key) != checksum:
                            raise ValueError("derived publication checksum mismatch")
                    self.tables.upsert_meta_row(("meta", "derived_objects"), ("object_id",), {
                        "object_id": object_id, "object_uri": f"s3://{object_key}", "checksum": checksum,
                        "size_bytes": path.stat().st_size, "media_type": "application/json" if path.suffix == ".json" else "image/tiff",
                        "basin_id": key.basin_id, "basin_version": key.basin_version,
                        "feature_build_version": document["feature_build_version"],
                        "algorithm_version": artifact_method, "role": role,
                        "input_object_ids_json": json.dumps(sorted(
                            ({native_object_id} if role == NATIVE_REFERENCE_ROLE else set(basin["dem_object_ids"]) | {native_object_id})
                            | set((basin.get("outlet_reference") or {}).get("object_ids", []))), sort_keys=True),
                        "pipeline_run_id": plan.pipeline_run_id,
                    })
                    lineage.append({
                        "basin_id": key.basin_id, "basin_version": key.basin_version,
                        "feature_build_version": document["feature_build_version"], "object_id": object_id,
                        "role": role, "contribution": artifact_method, "qa_status": "pending",
                    })
            for group in ("soil", "landcover", "atlas"):
                if group in self.config.feature_groups:
                    terrain.update(self._group_metrics(
                        plan, basin, group,
                        lambda group=group, basin=basin, geometry=geometry: self._compute_source_group(basin, group, geometry),
                    ))
            row = dict.fromkeys(table_schema(("silver", "basin_static_feature")).names)
            row.update({name: value for name, value in terrain.items() if name in row})
            row.update({
                "feature_build_version": document["feature_build_version"],
                "pipeline_run_id": plan.pipeline_run_id, "quality_status": "warning",
                "dem_coverage_fraction": terrain["dem_coverage_fraction"],
                "soil_coverage_fraction": terrain.get("soil_coverage_fraction", 1.0),
                "landcover_coverage_fraction": terrain.get("landcover_coverage_fraction", 1.0),
                "hydrology_coverage_fraction": terrain.get("hydrology_coverage_fraction", 1.0),
                "hydrology_status": terrain.get("hydrology_status", "not_requested"),
                "hydrology_diagnostics_json": json.dumps({
                    "reasons": terrain.get("hydrology_reasons", []),
                    "outlet_reference": basin.get("outlet_reference"),
                    "snap_distance_m": terrain.get("outlet_snap_distance_m"),
                    "context_buffer_m": self.config.hydrology_context_buffer_m,
                    "components": terrain.get("hydrology_components", []),
                    "dem_valid_fraction": terrain.get("dem_valid_basin_fraction"),
                    "core_routed_fraction": terrain.get("core_routed_fraction"),
                    "native_reference": terrain.get("native_reference_diagnostics"),
                }, sort_keys=True) if "hydrology" in self.config.feature_groups else None,
            })
            features.append(row)
            lineage.extend({
                "basin_id": key.basin_id, "basin_version": key.basin_version,
                "feature_build_version": document["feature_build_version"], "object_id": entry["object_id"],
                "role": f"cache_{group}", "contribution": entry["signature"], "qa_status": "pending",
            } for group, entry in document.get("group_cache", {}).get(key.basin_id, {}).items()
              if entry.get("object_id"))
            lineage.extend({
                "basin_id": key.basin_id, "basin_version": key.basin_version,
                "feature_build_version": document["feature_build_version"], "object_id": item["object_id"],
                "role": item["group"], "contribution": item["group"], "qa_status": "pending",
            } for item in basin.get("extra_inputs", []))
            lineage.extend({
                "basin_id": key.basin_id, "basin_version": key.basin_version,
                "feature_build_version": document["feature_build_version"], "object_id": object_id,
                "role": "dem", "contribution": "terrain elevation and slope", "qa_status": "passed",
            } for object_id in basin["dem_object_ids"])
        # Commit registry evidence before the staging success marker. A retry can
        # discover cache payloads left by an interrupted, uncommitted batch.
        self._flush_group_cache_registry()
        relative = f"{document['relative_root']}/{batch.batch_id}"
        directory = self._local(relative)
        directory.mkdir(exist_ok=True, parents=True)
        directory.chmod(0o755)
        schemas = self._stage_schemas()
        datasets = []
        checksums = {}
        for name, rows in (("features.parquet", features), ("lineage.parquet", lineage)):
            local = directory / name
            pq.write_table(pa.Table.from_pylist(rows, schema=schemas[name]), local)
            local.chmod(0o644)
            checksum = _digest(local)
            checksums[name] = checksum
            uri = f"s3://staging/{relative}/{name}"
            self.store.upload(local, _key(uri, "staging"), {})
            datasets.append(StagedDataset(
                uri=uri, schema_hash=sha256(str(schemas[name]).encode()).hexdigest(),
                row_count=len(rows), checksum=checksum,
            ))
        manifest = StagingManifest(
            pipeline=PIPELINE_ID, pipeline_run_id=document["relative_root"].split("/")[-1],
            batch_id=batch.batch_id, build_signature=plan.build_signature,
            input_snapshots=plan.snapshots, datasets=tuple(datasets),
        )
        self.staging.commit(manifest)
        (directory / "_SUCCESS").write_text("", encoding="utf-8")
        self.manifests.append(manifest)
        document.setdefault("batches", []).append({"batch_id": batch.batch_id, "checksums": checksums})

    def _start_audit(self, plan):
        document = self.steps_document
        self.audit_request = SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id, orchestrator_run_id=document["orchestrator_run_id"],
            job_name=PIPELINE_ID, build_signature=plan.build_signature, config_hash=plan.config_hash,
            policy_id=POLICY_ID, algorithm_version=self.config.transform_version,
            input_snapshots=plan.snapshots,
            input_object_ids=tuple(sorted(document["objects"])), required_outputs=OUTPUTS,
            started_at=datetime.now(UTC),
        )
        self.auditor = SparkAudit(self.meta)
        self.auditor.start(self.audit_request)

    def publish(self, plan):
        document = self.steps_document
        cache_ids = {entry["object_id"] for entries in document.get("group_cache", {}).values()
                     for entry in entries.values() if entry.get("object_id")}
        if cache_ids:
            registry = self.catalog.load_table(("meta", "derived_objects")).current_snapshot()
            if registry is None:
                raise ValueError("static cache registry has no committed snapshot")
            # Shared Meta lineage tags input_object_ids as Raw. Derived cache IDs
            # stay in basin_feature_lineage, with registry snapshot as audit input.
            self.audit_request = replace(
                self.audit_request, input_snapshots=(*plan.snapshots, PinnedSnapshot("meta.derived_objects", registry.snapshot_id)),
            )
        local = self._local(f"{document['relative_root']}/publish-plan.json")
        local.write_text(json.dumps(document, sort_keys=True), encoding="utf-8")
        local.chmod(0o644)
        self.store.upload(local, f"staging/{document['relative_root']}/publish-plan.json", {})
        request = SparkApplicationRequest(
            application_id=f"static-{sha256(document['orchestrator_run_id'].encode()).hexdigest()[:24]}",
            pipeline_run_id=plan.pipeline_run_id, pipeline=PIPELINE_ID,
            entrypoint="flashflood_data.pipelines.silver_static_features.spark_job",
            snapshots=plan.snapshots, build_signature=plan.build_signature,
            output_manifest_uri=f"s3://staging/{document['relative_root']}/spark-result.json",
            arguments=(f"plan_relative={local.relative_to(self.settings.staging_root)}", f"plan_checksum={_digest(local)}"),
        )
        result = SparkGatewaySubmitter(os.environ.get(
            "FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090",
        )).submit(request)
        if result.status != "succeeded":
            self._record_failed_spark_report(request)
            raise RuntimeError(result.error_code or "static Spark application failed")
        if result.output_manifest_uri != request.output_manifest_uri:
            raise ValueError("static output manifest URI mismatch")
        manifest = json.loads(self.store.read(_key(request.output_manifest_uri, "staging")))
        if (
            manifest["application_id"] != request.application_id
            or manifest["pipeline_run_id"] != plan.pipeline_run_id
            or manifest["build_signature"] != plan.build_signature
            or manifest["outputs"] != [asdict(item) for item in result.published_snapshots]
        ):
            raise ValueError("static Spark result identity/snapshots mismatch")
        self.spark_result, self.spark_manifest = result, manifest

    def _record_failed_spark_report(self, request):
        key = _key(request.output_manifest_uri, "staging")
        if not self.store.exists(key):
            return
        report = json.loads(self.store.read(key))
        if (
            report.get("application_id") != request.application_id
            or report.get("pipeline_run_id") != request.pipeline_run_id
            or report.get("build_signature") != request.build_signature
            or report.get("status") != "failed"
        ):
            raise ValueError("static failure report identity mismatch")
        rows = [
            {**row, "checked_at": datetime.fromisoformat(row["checked_at"])}
            for row in report.get("quality_rows", [])
        ]
        if rows:
            self.meta.record_qualities(rows)
        outputs = report.get("outputs", [])
        now = datetime.now(UTC)
        self.meta.record_snapshot_refs([
            {"pipeline_run_id": request.pipeline_run_id, "table_name": snapshot.table,
             "iceberg_snapshot_id": snapshot.snapshot_id, "role": "input",
             "quality_status": "failed", "created_at": now}
            for snapshot in request.snapshots
        ] + [
            {"pipeline_run_id": request.pipeline_run_id, "table_name": output["table"],
             "iceberg_snapshot_id": output["snapshot_id"], "role": "output",
             "quality_status": "failed", "created_at": now}
            for output in outputs
        ])

    def audit(self, plan):
        rows = [
            {**row, "checked_at": datetime.fromisoformat(row["checked_at"])}
            for row in self.spark_manifest["quality_rows"]
        ]
        rows.extend(serialize_quality_rows((QualityFinding(
            rule_id="static_group_cache_usage", rule_version="v1", severity="info", status="passed",
            scope_key=PIPELINE_ID, observed_value=self.steps_document.get("cache_counts", {}), failed_row_count=0,
        ),), pipeline_run_id=plan.pipeline_run_id, dataset_id=OUTPUTS[0], checked_at=datetime.now(UTC)))
        rows.extend(serialize_quality_rows((QualityFinding(
            rule_id="static_publication_scope", rule_version="v1", severity="info", status="passed",
            scope_key=PIPELINE_ID, observed_value={
                "requested": len(self.steps_document.get("requested_basins", self.steps_document["basins"])),
                "dirty": len(self.steps_document["basins"]),
                "reused_publications": self.steps_document.get("reused_publications", {}),
            }, failed_row_count=0,
        ),), pipeline_run_id=plan.pipeline_run_id, dataset_id=OUTPUTS[0], checked_at=datetime.now(UTC)))
        required = tuple(item for item in self.spark_result.published_snapshots if item.table in OUTPUTS)
        auxiliary = tuple(item for item in self.spark_result.published_snapshots if item.table not in OUTPUTS)
        self.auditor.finalize_success(
            self.audit_request, required, auxiliary_outputs=auxiliary, quality_rows=rows,
        )
        self.result = {
            "status": "succeeded_with_warning", "feature_groups": list(self.config.feature_groups),
            "counts": self.spark_manifest.get("counts", {}),
            "cache_counts": self.steps_document.get("cache_counts", {}),
            "reused_publications": self.steps_document.get("reused_publications", {}),
            "pending_depth_bands_cm": [[30, 100]],
            "pending_groups": sorted({"soil", "landcover", "hydrology", "atlas"} - set(self.config.feature_groups)),
            "pipeline_run_id": plan.pipeline_run_id, "build_signature": plan.build_signature,
            "feature_build_version": self.steps_document["feature_build_version"],
            "outputs": [asdict(item) for item in required],
        }

    def cleanup(self, plan):
        for manifest in self.manifests:
            self.staging.cleanup(manifest, finalized=True)
            directory = self._local(f"{self.steps_document['relative_root']}/{manifest.batch_id}")
            for name in ("features.parquet", "lineage.parquet", "_SUCCESS"):
                (directory / name).unlink(missing_ok=True)


def plan_static_build(orchestrator_run_id: str, basin_ids=None) -> str:
    return StaticFeatureRuntime().plan(orchestrator_run_id, basin_ids)


def execute_static_build(plan_uri: str) -> dict:
    return StaticFeatureRuntime().execute(plan_uri)
