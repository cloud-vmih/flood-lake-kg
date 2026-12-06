"""Road Spark entrypoint. Publish an audited bundle from completed stage outputs."""

from __future__ import annotations

import os
import traceback
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

from flashflood_data.pipelines.silver_road.basin_overlay import link_roads_to_basins
from flashflood_data.pipelines.silver_road.config import load_road_config
from flashflood_data.pipelines.silver_road.models import (
    BASIN_COLUMNS,
    BASIN_KEYS,
    EDGE_COLUMNS,
    EDGE_KEYS,
    NODE_COLUMNS,
    NODE_KEYS,
)
from flashflood_data.pipelines.silver_road.normalize import normalize_roads
from flashflood_data.pipelines.silver_road.pipeline import (
    CONFIG_PATH,
    INPUTS,
    OUTPUTS,
    canonical,
    configuration_hash,
    parse_stage_request,
    stage_request,
)
from flashflood_data.pipelines.silver_road.quality import evaluate_road_bundle
from flashflood_data.pipelines.silver_road.reader import (
    read_basins,
    read_road_inputs,
    read_routing_wkb,
)
from flashflood_data.pipelines.silver_road.staging import (
    CHECKPOINT_ROOT,
    QUARANTINE,
    read_dataset,
    validate_receipt,
    write_dataset,
)
from flashflood_data.pipelines.silver_road.topology import build_road_graph
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import SparkApplicationResult, load_spark_runtime_config
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import build_quarantine_frame, quality_rows
from flashflood_data.shared.spark.session import build_spark_session

ROOT = Path("/opt/flashflood")
UTC = timezone.utc  # noqa: UP017 - Spark runs Python 3.10.
REJECT_DATASET = OUTPUTS[1]


def _quality_rows(findings, plan, now):
    return [
        {**row, "checked_at": now.isoformat()}
        for dataset, values in findings.items()
        for row in quality_rows(
            values, pipeline_run_id=plan.pipeline_run_id, dataset_id=dataset, checked_at=now
        )
    ]


def scope_graph_edges(edges, aoi_wkb):
    """Keep complete OSM graph edges whose intersection has positive length."""
    from pyspark.sql import functions as F

    return (
        edges.withColumn("_edge_geom", F.expr("ST_GeomFromWKB(geometry_wkb)"))
        .withColumn("_routing_aoi", F.call_function("ST_GeomFromWKB", F.lit(aoi_wkb)))
        .filter(F.expr(
            "ST_Intersects(_edge_geom, _routing_aoi) "
            "AND ST_Length(ST_Intersection(_edge_geom, _routing_aoi)) > 0"
        ))
        .drop("_edge_geom", "_routing_aoi")
    )


def _graph_nodes(nodes, edges):
    endpoints = edges.selectExpr("from_node_id AS road_node_id", "road_version").union(
        edges.selectExpr("to_node_id AS road_node_id", "road_version")
    )
    return nodes.join(endpoints.distinct(), list(NODE_KEYS), "left_semi")


def external_gateway_nodes(nodes, edges, aoi_wkb):
    """Report real graph endpoints on or beyond the declared scope boundary."""
    from pyspark.sql import functions as F

    return (
        _graph_nodes(nodes, edges)
        .withColumn("_routing_aoi", F.call_function("ST_GeomFromWKB", F.lit(aoi_wkb)))
        .filter(F.expr("NOT ST_Contains(_routing_aoi, ST_GeomFromWKB(geometry_wkb))"))
        .select(*NODE_KEYS, "geometry_wkb")
    )


def scoped_graph(nodes, edges, basins, config, *, routing=False):
    relations = link_roads_to_basins(edges, basins, config).cache()
    if not routing:
        edges = edges.join(relations.select(*EDGE_KEYS).distinct(), list(EDGE_KEYS), "left_semi")
    edges = edges.cache()
    nodes = _graph_nodes(nodes, edges).cache()
    return nodes, edges, relations


def publish_bundle(
    spark, catalog, plan, config, policy, basins, nodes, edges, rejected, *, normalized_at
):
    from pyspark.sql import functions as F

    now = datetime.now(UTC)
    outputs = []
    nodes, edges, relations = scoped_graph(
        nodes, edges, basins, config, routing=plan.routing_aoi_version is not None
    )
    try:
        outcome = evaluate_road_bundle(
            nodes,
            edges,
            relations,
            policy,
            pipeline_run_id=plan.pipeline_run_id,
            basins=basins,
            config=config,
        )
        findings = dict(outcome.findings)
        rejected_rules = (
            rejected.select(F.explode("_dq_rule_ids").alias("rule_id"))
            .groupBy("rule_id")
            .count()
            .collect()
        )
        if rejected_rules:
            rules = {rule.rule_id: rule for rule in policy.rules}
            findings[REJECT_DATASET] = tuple(
                QualityFinding(
                    rule_id=row.rule_id,
                    rule_version=rules[row.rule_id].rule_version,
                    severity=rules[row.rule_id].severity,
                    status="failed",
                    scope_key=plan.source_object_id,
                    observed_value=row["count"],
                    expected_value=0,
                    failed_row_count=row["count"],
                )
                for row in rejected_rules
            )
            pin = next(item for item in plan.snapshots if item.table == INPUTS[0])
            # Quarantine evidence is per build and retains the normalize stage timestamp.
            rejects_for_build = rejected.drop("geometry_wkb").withColumn(
                "_dq_rejection_id",
                F.sha2(F.concat_ws(":", F.lit(plan.build_signature), "_dq_rejection_id"), 256),
            )
            quarantine = build_quarantine_frame(
                rejects_for_build,
                pipeline_run_id=plan.pipeline_run_id,
                target_dataset_id=REJECT_DATASET,
                quality_policy_id=plan.policy_id,
                input_table=pin.table,
                input_snapshot_id=pin.snapshot_id,
                parser_version=config.transform_version,
                rejected_at=normalized_at,
            )
            outputs.append(
                SparkTablePublisher(spark, f"{catalog}.{QUARANTINE}").publish(
                    quarantine, key_fields=("rejection_id",), mode="merge"
                )
            )
        if not outcome.blocked:
            frames = (
                (nodes.select(*NODE_COLUMNS), NODE_KEYS),
                (edges.select(*EDGE_COLUMNS), EDGE_KEYS),
                (relations.select(*BASIN_COLUMNS), BASIN_KEYS),
            )
            # Existing rows of this immutable version are verified without rewriting.
            for table, (frame, keys) in zip(OUTPUTS, frames, strict=True):
                outputs.append(
                    SparkTablePublisher(spark, f"{catalog}.{table}").publish(
                        frame, key_fields=keys, mode="append"
                    )
                )
        return (
            "failed" if outcome.blocked else "succeeded",
            outputs,
            _quality_rows(findings, plan, now),
        )
    finally:
        for frame in (nodes, edges, relations):
            frame.unpersist()


def execute_stage(
    spark, catalog, request, config, policy, *,
    checkpoint_root=CHECKPOINT_ROOT, aoi_dir=ROOT / "dataset/harmonized/aoi",
):
    plan, stage, previous = parse_stage_request(request)
    started = monotonic()
    for index, receipt in enumerate(previous):
        dependency = stage_request(plan, receipt["stage"], previous[:index])
        validate_receipt(receipt, dependency, receipt["stage"], OUTPUTS)
        if receipt["status"] != "succeeded":
            raise ValueError("Road stage received an unsuccessful dependency")

    def read(stage_index, name):
        receipt = previous[stage_index]
        return read_dataset(
            spark,
            checkpoint_root,
            plan.build_signature,
            receipt["stage"],
            name,
            receipt["datasets"][name],
        )

    input_snapshots = (
        previous[0]["input_snapshots"] if previous else [asdict(pin) for pin in request.snapshots]
    )
    if any(receipt["input_snapshots"] != input_snapshots for receipt in previous):
        raise ValueError("Road dependency receipts disagree on input snapshot evidence")

    status, outputs, quality = "succeeded", [], []
    frames = {}
    if stage == "normalize":
        osm, basins = read_road_inputs(spark, request, config, plan, catalog=catalog)
        aoi_wkb = read_routing_wkb(aoi_dir, plan.routing_aoi_version)
        normalized = normalize_roads(osm, basins, config, routing_aoi_wkb=aoi_wkb)
        frames = {"accepted": normalized.accepted, "rejected": normalized.rejected}
    elif stage == "graph":
        nodes, edges = build_road_graph(read(0, "accepted"), config, road_version=plan.road_version)
        aoi_wkb = read_routing_wkb(aoi_dir, plan.routing_aoi_version)
        if aoi_wkb is not None:
            edges = scope_graph_edges(edges, aoi_wkb)
            frames["gateway_nodes"] = external_gateway_nodes(nodes, edges, aoi_wkb)
            nodes = _graph_nodes(nodes, edges)
        frames.update(nodes=nodes, edges=edges)
    else:
        basins = read_basins(spark, request.snapshots, config, plan.basin_version, catalog=catalog)
        status, outputs, quality = publish_bundle(
            spark,
            catalog,
            plan,
            config,
            policy,
            basins,
            read(1, "nodes"),
            read(1, "edges"),
            read(0, "rejected"),
            normalized_at=datetime.fromisoformat(previous[0]["completed_at"]),
        )
    datasets = {
        name: write_dataset(frame, checkpoint_root, plan.build_signature, stage, name)
        for name, frame in frames.items()
    }
    return {
        "application_id": request.application_id,
        "pipeline_run_id": plan.pipeline_run_id,
        "build_signature": plan.build_signature,
        "input_snapshots": input_snapshots,
        "stage": stage,
        "status": status,
        "datasets": datasets,
        "outputs": [asdict(output) for output in outputs],
        "quality_rows": quality,
        "elapsed_seconds": round(monotonic() - started, 3),
        "completed_at": datetime.now(UTC).isoformat(),
    }


def run(request):
    spark = None
    try:
        plan, _, _ = parse_stage_request(request)
        config = load_road_config(ROOT / CONFIG_PATH)
        policy_path = ROOT / config.quality_policy_path
        if configuration_hash(config, policy_path.read_bytes()) != plan.config_hash:
            raise ValueError("Road config changed since planning")
        policy = load_quality_policy(policy_path)
        runtime = load_spark_runtime_config(ROOT / "config/spark/local.yaml")
        spark = build_spark_session(
            request.application_id,
            config=runtime,
            pipeline=request.pipeline,
            pipeline_run_id=request.pipeline_run_id,
            build_signature=request.build_signature,
        )
        document = execute_stage(spark, runtime.catalog_name, request, config, policy)
        outputs = validate_receipt(document, request, document["stage"], OUTPUTS)
        put_json_manifest(
            request.output_manifest_uri,
            canonical(document),
            now=datetime.now(UTC),
            endpoint=os.environ["MINIO_ENDPOINT"],
            access_key=os.environ.get("MINIO_ROOT_USER") or os.environ["AWS_ACCESS_KEY_ID"],
            secret_key=os.environ.get("MINIO_ROOT_PASSWORD") or os.environ["AWS_SECRET_ACCESS_KEY"],
            region=os.environ.get("AWS_REGION", "us-east-1"),
        )
        return SparkApplicationResult(
            request.application_id,
            document["status"],
            request.output_manifest_uri,
            outputs,
            "road_quality_blocked" if document["status"] == "failed" else None,
        )
    except Exception as error:  # noqa: BLE001 - Spark process boundary.
        traceback.print_exc()
        return SparkApplicationResult(
            request.application_id,
            "failed",
            None,
            error_code="road_" + type(error).__name__.lower(),
        )
    finally:
        if spark is not None:
            spark.stop()
