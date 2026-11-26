"""One-shot River Spark/Sedona application with all gates before business commits."""

from __future__ import annotations

import hashlib
import json
import os
import re
import traceback
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from flashflood_data.pipelines.silver_river.basin_overlay import (
    overlay_reaches_with_basins,
    scope_reaches_to_basins,
)
from flashflood_data.pipelines.silver_river.config import load_river_config
from flashflood_data.pipelines.silver_river.models import RiverTopologyReport
from flashflood_data.pipelines.silver_river.normalize import normalize_reaches
from flashflood_data.pipelines.silver_river.osm import enrich_reach_attribution, select_osm_object
from flashflood_data.pipelines.silver_river.pipeline import (
    OSM_INPUT,
    STAGE_OUTPUTS,
    valid_river_inputs,
)
from flashflood_data.pipelines.silver_river.quality import (
    BASIN_COLUMNS,
    BASIN_KEYS,
    EDGE_COLUMNS,
    EDGE_KEYS,
    REACH_COLUMNS,
    REACH_KEYS,
    basin_nonempty_finding,
    compile_river_quality_plans,
    evaluate_edge_quality,
    evaluate_reach_quality,
    evaluate_relation_quality,
)
from flashflood_data.pipelines.silver_river.reader import select_river_inputs
from flashflood_data.pipelines.silver_river.topology import build_reach_edges
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import (
    PublishedSnapshot,
    SparkApplicationRequest,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import build_quarantine_frame, quality_rows
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_ROOT = Path("/opt/flashflood")
_UTC = timezone.utc  # noqa: UP017 - Spark runs Python 3.10.
_EDGE_REFRESH_FIELDS = (
    "elevation_drop_m",
    "channel_slope_m_m",
    "quality_status",
    "dem_path_length_m",
    "hydraulic_method",
    "hydraulic_quality_status",
    "hydraulic_reason_code",
    "hydrology_artifact_id",
)


class RiverQualityBlocked(RuntimeError):
    """The network is not eligible for business-table publication."""


def assert_hydrology_publication_approved(config: Any, dem_summary: dict) -> None:
    """Retain diagnostic evidence while preventing unapproved business commits."""
    if (
        config.hydraulic_method == "dem_d8_topology_snap_v1"
        and not config.hydrology.publish_enabled
    ):
        dem_summary["publication_status"] = "pilot_not_approved"
        raise RiverQualityBlocked(
            "hydrology pilot_not_approved: review diagnostics and pin approval before publication"
        )


@dataclass(frozen=True)
class RiverJobArguments:
    source_object_id: str
    dem_object_ids: tuple[str, ...]
    basin_version: str
    outputs: tuple[str, ...]
    orchestrator_run_id: str
    config_hash: str
    stage: str = "full"
    osm_object_id: str | None = None


def parse_job_arguments(request: SparkApplicationRequest) -> RiverJobArguments:
    parsed = {}
    for argument in request.arguments:
        key, separator, value = argument.partition("=")
        if (
            not separator
            or (not value.strip() and key not in {"dem_object_ids", "osm_object_id"})
            or key in parsed
        ):
            raise ValueError("invalid River Spark arguments")
        parsed[key] = value
    stage = parsed.pop("stage", "full")
    if request.pipeline != "silver_river_network" or not valid_river_inputs(
        request.snapshots, stage
    ):
        raise ValueError("River request must pin the inputs for its selected stage")
    osm_object_id = (
        (parsed.pop("osm_object_id") or None)
        if stage == "osm" and "osm_object_id" in parsed
        else None
    )
    if set(parsed) != {
        "source_object_id",
        "basin_version",
        "dem_object_ids",
        "outputs",
        "orchestrator_run_id",
        "config_hash",
    }:
        raise ValueError("River Spark arguments must match the exact domain contract")
    outputs = tuple(parsed.pop("outputs").split(","))
    if (
        not outputs
        or len(outputs) != len(set(outputs))
        or not set(outputs) <= set(STAGE_OUTPUTS[stage])
    ):
        raise ValueError("invalid River outputs")
    if re.fullmatch("[0-9a-f]{64}", parsed["config_hash"]) is None:
        raise ValueError("invalid River config_hash")
    dem_value = parsed.pop("dem_object_ids")
    dem_ids = tuple(dem_value.split(",")) if dem_value else ()
    if tuple(sorted(set(dem_ids))) != dem_ids or any(
        re.fullmatch(r"[a-zA-Z0-9_-]+", v) is None for v in dem_ids
    ):
        raise ValueError("invalid selected DEM object IDs")
    if stage in {"core", "osm"} and dem_ids:
        raise ValueError("DEM IDs belong to the hydraulic stage")
    return RiverJobArguments(
        outputs=outputs, dem_object_ids=dem_ids, stage=stage, osm_object_id=osm_object_id, **parsed
    )


def configuration_hash(config: Any, policy_bytes: bytes) -> str:
    canonical = json.dumps(
        config.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
    ).encode()
    return hashlib.sha256(canonical + policy_bytes).hexdigest()


def manifest_payload(
    request: SparkApplicationRequest,
    *,
    algorithm_version: str,
    config_hash: str,
    outputs: tuple[PublishedSnapshot, ...],
    quality_rows: tuple[dict[str, object], ...],
    status: str = "succeeded",
    dem_summary: dict | None = None,
    osm_object_id: str | None = None,
) -> str:
    rows = []
    for source in quality_rows:
        row = dict(source)
        if isinstance(row.get("checked_at"), datetime):
            if row["checked_at"].tzinfo is None or row["checked_at"].utcoffset() != _UTC.utcoffset(
                row["checked_at"]
            ):
                raise ValueError("River quality timestamps must use timezone-aware UTC")
            row["checked_at"] = row["checked_at"].astimezone(_UTC).isoformat()
        rows.append(row)
    return json.dumps(
        {
            "application_id": request.application_id,
            "status": status,
            "pipeline_run_id": request.pipeline_run_id,
            "build_signature": request.build_signature,
            "algorithm_version": algorithm_version,
            "config_hash": config_hash,
            "outputs": [asdict(o) for o in outputs],
            "quality_rows": rows,
            "dem_object_ids": list(parse_job_arguments(request).dem_object_ids),
            "dem_summary": dem_summary or {},
            "osm_object_id": osm_object_id,
            "stage": parse_job_arguments(request).stage,
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _write_manifest(
    request: SparkApplicationRequest,
    config: Any,
    config_hash: str,
    outputs: list[Any],
    findings: list[dict[str, object]],
    *,
    status: str = "succeeded",
    dem_summary: dict | None = None,
    osm_object_id: str | None = None,
) -> None:
    put_json_manifest(
        request.output_manifest_uri,
        manifest_payload(
            request,
            algorithm_version=config.algorithm_version,
            config_hash=config_hash,
            outputs=tuple(outputs),
            quality_rows=tuple(findings),
            status=status,
            dem_summary=dem_summary,
            osm_object_id=osm_object_id,
        ),
        now=datetime.now(_UTC),
        endpoint=os.environ["MINIO_ENDPOINT"],
        access_key=os.environ.get("MINIO_ROOT_USER") or os.environ["AWS_ACCESS_KEY_ID"],
        secret_key=os.environ.get("MINIO_ROOT_PASSWORD") or os.environ["AWS_SECRET_ACCESS_KEY"],
        region=os.environ.get("AWS_REGION", "us-east-1"),
    )


def river_data_version(
    source_object_id: str, config: Any, *, basin_version: str | None = None
) -> str:
    """Identify the normalized network and its scope independently of DEM and OSM."""
    identity = {
        "source_object_id": source_object_id,
        "source_id": config.source_id,
        "transform_version": config.transform_version,
        "target_crs": config.target_crs,
        "measurement_crs": config.measurement_crs,
        "field_map": config.field_map,
    }
    if basin_version is not None:
        identity["scope"] = {"mode": "basin_positive_overlap", "basin_version": basin_version}
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    return "river-" + hashlib.sha256(encoded).hexdigest()[:16]


def _publish(
    spark: Any, catalog: str, table: str, frame: Any, keys: tuple[str, ...]
) -> PublishedSnapshot:
    publisher = SparkTablePublisher(spark, f"{catalog}.{table}")
    if table == "silver.river_reach_edge":
        return publisher.publish(
            frame, key_fields=keys, mode="merge", mutable_fields=_EDGE_REFRESH_FIELDS
        )
    if table == "silver.dim_river_reach":
        return publisher.publish(
            frame, key_fields=keys, mode="merge", mutable_fields=("osm_way_id", "river_name")
        )
    return publisher.publish(frame, key_fields=keys, mode="append")


def _enrich_hydraulic_edges(reaches, edges, inputs, arguments, config):
    from flashflood_data.pipelines.silver_river.dem import (
        collect_dem_objects,
        enrich_edges_with_dem,
        select_dem_tiles,
    )

    object_frame = inputs[config.source_object_table].filter(
        inputs[config.source_object_table]["source_id"] == config.dem_source_id
    )
    # Only small tile metadata is collected; raster bytes stay in GDAL range reads.
    dem_objects = collect_dem_objects(object_frame)
    # Recheck against every parsed DEM revision, not just an older requested subset.
    available_ids = [r["object_id"] for r in dem_objects]
    coverage = [
        r.asDict()
        for r in inputs[config.dem_table]
        .filter(inputs[config.dem_table]["object_id"].isin(available_ids))
        .toLocalIterator()
    ]
    tiles = select_dem_tiles(
        coverage,
        dem_objects,
        source_id=config.dem_source_id,
        band=config.dem_band,
        object_ids=arguments.dem_object_ids,
    )
    if config.hydraulic_method == "dem_d8_topology_snap_v1":
        from flashflood_data.pipelines.silver_river.hydraulic_job import enrich_edges_with_hydrology

        return enrich_edges_with_hydrology(reaches, edges, tiles, config)
    return enrich_edges_with_dem(reaches, edges, tiles, config), {}


def _dem_summary(edges, refs):
    counts = {
        row["_dem_status"]: row["count"] for row in edges.groupBy("_dem_status").count().collect()
    }
    if refs:
        counts["hydrology"] = refs
    return counts


def _run_enrichment(
    spark, catalog, inputs, arguments, config, policy, request, findings, cached, dem_summary
):
    from pyspark.sql import functions as F

    version = river_data_version(
        arguments.source_object_id, config, basin_version=arguments.basin_version
    )
    reaches = inputs["silver.dim_river_reach"].filter(F.col("river_version") == version)
    if not reaches.limit(1).count():
        raise ValueError("pinned River core snapshot does not contain the planned network")
    if arguments.stage == "osm":
        frame = reaches
        if arguments.osm_object_id is not None:
            frame = enrich_reach_attribution(
                reaches, inputs[OSM_INPUT], object_id=arguments.osm_object_id, config=config
            )
        frame = frame.select(*REACH_COLUMNS).cache()
        cached.append(frame)
        named = frame.filter(
            F.col("river_name").isNotNull() | F.col("osm_way_id").isNotNull()
        ).count()
        findings.extend(
            quality_rows(
                (
                    QualityFinding(
                        rule_id="river_osm_attribution_available",
                        scope_key="silver.dim_river_reach",
                        status="passed" if named else "failed",
                        severity="warning",
                        observed_value={"attributed_rows": named},
                        expected_value={"minimum_attributed_rows": 1},
                    ),
                ),
                pipeline_run_id=request.pipeline_run_id,
                dataset_id="silver.dim_river_reach",
                checked_at=datetime.now(_UTC),
            )
        )
        return _publish(spark, catalog, "silver.dim_river_reach", frame, REACH_KEYS)

    edges = (
        inputs["silver.river_reach_edge"]
        .filter(
            (F.col("river_version") == version)
            & (F.col("topology_version") == config.topology_version)
        )
        .withColumn("_target_exists", F.col("downstream_reach_id").isNotNull())
    )
    if not edges.limit(1).count():
        raise ValueError("pinned River core snapshot does not contain the planned edges")
    edges, refs = _enrich_hydraulic_edges(reaches, edges, inputs, arguments, config)
    edges = edges.cache()
    cached.append(edges)
    dem_summary.update(_dem_summary(edges, refs))
    plan = compile_river_quality_plans(policy, RiverTopologyReport())
    checked = evaluate_edge_quality(edges, plan.edge, pipeline_run_id=request.pipeline_run_id)
    findings.extend(
        quality_rows(
            checked.findings,
            pipeline_run_id=request.pipeline_run_id,
            dataset_id="silver.river_reach_edge",
            checked_at=datetime.now(_UTC),
        )
    )
    if checked.blocked:
        raise RiverQualityBlocked("fatal river hydraulic quality finding")
    assert_hydrology_publication_approved(config, dem_summary)
    return _publish(
        spark, catalog, "silver.river_reach_edge", checked.accepted.select(*EDGE_COLUMNS), EDGE_KEYS
    )


def _run(request: SparkApplicationRequest) -> SparkApplicationResult:
    arguments = parse_job_arguments(request)
    config = load_river_config(_ROOT / "config/pipelines/silver/river_network.yaml")
    policy_path = _ROOT / config.quality_policy_path
    actual_hash = configuration_hash(config, policy_path.read_bytes())
    if actual_hash != arguments.config_hash:
        raise ValueError("River Spark config hash differs from planned configuration")
    policy = load_quality_policy(policy_path)
    runtime = load_spark_runtime_config(_ROOT / "config/spark/local.yaml")
    spark = build_spark_session(
        request.application_id,
        config=runtime,
        pipeline=request.pipeline,
        pipeline_run_id=request.pipeline_run_id,
        build_signature=request.build_signature,
    )
    outputs: list[PublishedSnapshot] = []
    findings: list[dict[str, object]] = []
    cached = []
    dem_summary = {}
    osm_object_id = arguments.osm_object_id
    try:
        manager = SparkSnapshotManager(runtime.catalog_name)
        inputs = {s.table: manager.read(spark, s) for s in request.snapshots}
        if arguments.stage in {"osm", "hydraulics"}:
            output = _run_enrichment(
                spark,
                runtime.catalog_name,
                inputs,
                arguments,
                config,
                policy,
                request,
                findings,
                cached,
                dem_summary,
            )
            outputs.append(output)
            _write_manifest(
                request,
                config,
                actual_hash,
                outputs,
                findings,
                dem_summary=dem_summary,
                osm_object_id=osm_object_id,
            )
            return SparkApplicationResult(
                application_id=request.application_id,
                status="succeeded",
                output_manifest_uri=request.output_manifest_uri,
                published_snapshots=tuple(outputs),
            )
        selected = select_river_inputs(
            inputs[config.input_table],
            inputs[config.basin_table],
            inputs[config.source_object_table],
            config,
            source_object_id=arguments.source_object_id,
            basin_version=arguments.basin_version,
        )
        normalized = normalize_reaches(
            selected.reaches,
            config,
            river_version=river_data_version(
                arguments.source_object_id, config, basin_version=arguments.basin_version
            ),
        ).cache()
        cached.append(normalized)
        plans = compile_river_quality_plans(policy, RiverTopologyReport())
        reach = evaluate_reach_quality(
            normalized, plans.reach, pipeline_run_id=request.pipeline_run_id
        )

        def record(outcome: Any, dataset: str) -> None:
            findings.extend(
                quality_rows(
                    outcome.findings,
                    pipeline_run_id=request.pipeline_run_id,
                    dataset_id=dataset,
                    checked_at=datetime.now(_UTC),
                )
            )

        record(reach, "silver.dim_river_reach")
        # Publish independent rejected rows even when this reach gate or a later
        # topology gate blocks the build.
        # This is audit data; all business outputs still wait for every gate.
        if reach.rejected.limit(1).count():
            bronze_snapshot = next(s for s in request.snapshots if s.table == config.input_table)
            quarantine = build_quarantine_frame(
                reach.rejected,
                pipeline_run_id=request.pipeline_run_id,
                target_dataset_id="silver.dim_river_reach",
                quality_policy_id=policy.policy_id,
                input_table=bronze_snapshot.table,
                input_snapshot_id=bronze_snapshot.snapshot_id,
                parser_version=config.transform_version,
                rejected_at=datetime.now(_UTC),
            )
            # Rejection identity is stable across runs; refresh audit timestamps.
            outputs.append(
                SparkTablePublisher(
                    spark, f"{runtime.catalog_name}.quarantine.rejected_rows"
                ).publish(quarantine, key_fields=("rejection_id",), mode="merge")
            )
        if reach.blocked:
            raise RiverQualityBlocked("fatal reach quality finding")
        if not reach.accepted.limit(1).count():
            raise RiverQualityBlocked("no usable river reaches remain")
        relations = overlay_reaches_with_basins(reach.accepted, selected.basins, config).cache()
        cached.append(relations)
        if not relations.filter("length_inside_km > 0").limit(1).count():
            rule_version = next(
                rule.rule_version for rule in policy.rules if rule.rule_id == "river_basin_nonempty"
            )
            findings.extend(
                quality_rows(
                    (basin_nonempty_finding(0, rule_version=rule_version),),
                    pipeline_run_id=request.pipeline_run_id,
                    dataset_id="silver.river_basin",
                    checked_at=datetime.now(_UTC),
                )
            )
            raise RiverQualityBlocked(
                "no local river-basin overlay; verify selected source and AOI"
            )
        scoped_reaches = scope_reaches_to_basins(reach.accepted, relations).cache()
        cached.append(scoped_reaches)
        relations = relations.join(
            scoped_reaches.select(*REACH_KEYS), list(REACH_KEYS), "left_semi"
        )
        relation = evaluate_relation_quality(
            relations,
            compile_river_quality_plans(policy, RiverTopologyReport()).basin,
            pipeline_run_id=request.pipeline_run_id,
        )
        record(relation, "silver.river_basin")
        if relation.blocked:
            raise RiverQualityBlocked("fatal river basin quality finding")
        edges, report = build_reach_edges(scoped_reaches, config, rejected=reach.rejected)
        if arguments.stage == "core":
            from pyspark.sql import functions as F

            from flashflood_data.pipelines.silver_river.dem import enrich_edges_with_dem

            edges = (
                enrich_edges_with_dem(scoped_reaches, edges, (), config)
                .withColumn("quality_status", F.col("_topology_quality_status"))
                .withColumn("hydraulic_method", F.lit(None).cast("string"))
                .withColumn("hydraulic_reason_code", F.lit("not_run"))
            ).cache()
        else:
            edges, refs = _enrich_hydraulic_edges(scoped_reaches, edges, inputs, arguments, config)
            edges = edges.cache()
            dem_summary.update(_dem_summary(edges, refs))
        cached.append(edges)
        plans = compile_river_quality_plans(policy, report, check_dem=arguments.stage != "core")
        edge = evaluate_edge_quality(edges, plans.edge, pipeline_run_id=request.pipeline_run_id)
        record(edge, "silver.river_reach_edge")
        if edge.blocked:
            raise RiverQualityBlocked("fatal river topology quality finding")
        if arguments.stage != "core":
            assert_hydrology_publication_approved(config, dem_summary)
        reach_output = scoped_reaches
        osm_object_id = None
        if (
            arguments.stage == "full"
            and OSM_INPUT in inputs
            and "silver.dim_river_reach" in arguments.outputs
        ):
            osm_object_id = select_osm_object(inputs[OSM_INPUT], inputs[config.source_object_table])
            if osm_object_id is not None:
                reach_output = enrich_reach_attribution(
                    reach_output, inputs[OSM_INPUT], object_id=osm_object_id, config=config
                ).cache()
                cached.append(reach_output)
        frames = {
            "silver.dim_river_reach": (reach_output.select(*REACH_COLUMNS), REACH_KEYS),
            "silver.river_reach_edge": (edge.accepted.select(*EDGE_COLUMNS), EDGE_KEYS),
            "silver.river_basin": (relation.accepted.select(*BASIN_COLUMNS), BASIN_KEYS),
        }
        for table in arguments.outputs:
            frame, keys = frames[table]
            outputs.append(_publish(spark, runtime.catalog_name, table, frame, keys))
        _write_manifest(
            request,
            config,
            actual_hash,
            outputs,
            findings,
            dem_summary=dem_summary,
            osm_object_id=osm_object_id,
        )
        return SparkApplicationResult(
            application_id=request.application_id,
            status="succeeded",
            output_manifest_uri=request.output_manifest_uri,
            published_snapshots=tuple(outputs),
        )
    except RiverQualityBlocked:
        _write_manifest(
            request,
            config,
            actual_hash,
            outputs,
            findings,
            status="failed",
            dem_summary=dem_summary,
            osm_object_id=osm_object_id,
        )
        return SparkApplicationResult(
            application_id=request.application_id,
            status="failed",
            output_manifest_uri=request.output_manifest_uri,
            published_snapshots=tuple(outputs),
            error_code="river_quality_blocked",
        )
    finally:
        for frame in cached:
            frame.unpersist()
        spark.stop()


def run(request: SparkApplicationRequest) -> SparkApplicationResult:
    try:
        return _run(request)
    except Exception as error:  # noqa: BLE001 - process boundary.
        traceback.print_exc()
        return SparkApplicationResult(
            application_id=request.application_id,
            status="failed",
            output_manifest_uri=None,
            error_code="river_" + type(error).__name__.lower(),
        )
