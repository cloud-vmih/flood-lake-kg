"""Read pinned lakehouse inputs and report coverage without publishing a Road bundle."""

from __future__ import annotations

import json
import sys
from collections import Counter
from dataclasses import replace
from pathlib import Path
from time import monotonic

from pyspark.sql import functions as F

from flashflood_data.pipelines.silver_road.config import load_road_config
from flashflood_data.pipelines.silver_road.normalize import normalize_roads
from flashflood_data.pipelines.silver_road.pipeline import (
    CONFIG_PATH,
    OUTPUTS,
    RoadBuildPlan,
    configuration_hash,
    stage_request,
)
from flashflood_data.pipelines.silver_road.quality import evaluate_road_bundle
from flashflood_data.pipelines.silver_road.reader import read_road_inputs, read_routing_wkb
from flashflood_data.pipelines.silver_road.spark_job import scope_graph_edges, scoped_graph
from flashflood_data.pipelines.silver_road.topology import build_road_graph
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session

ROOT = Path("/opt/flashflood")


def count_components(edges):
    """Stream only endpoint IDs, with one in-memory union-find entry per node."""
    parents = {}
    sizes = {}

    def root(node):
        if node not in parents:
            parents[node] = node
            sizes[node] = 1
        while node != parents[node]:
            parents[node] = parents[parents[node]]
            node = parents[node]
        return node

    for edge in edges.select("from_node_id", "to_node_id").coalesce(4).toLocalIterator():
        first, second = root(edge.from_node_id), root(edge.to_node_id)
        if first != second:
            if sizes[first] < sizes[second]:
                first, second = second, first
            parents[second] = first
            sizes[first] += sizes.pop(second)
    return len(sizes), max(sizes.values(), default=0)


def endpoint_ids(edges):
    return edges.selectExpr("from_node_id AS node_id").union(
        edges.selectExpr("to_node_id AS node_id")
    )


def preview(spark, runtime, plan, config, policy):
    started = monotonic()
    preview_plan = replace(plan, action="build", missing_outputs=OUTPUTS, completed_outputs=())
    request = stage_request(preview_plan, "normalize")
    osm, basins = read_road_inputs(spark, request, config, plan, catalog=runtime.catalog_name)
    routing_aoi_wkb = read_routing_wkb(ROOT / "dataset/harmonized/aoi", plan.routing_aoi_version)
    counts = Counter()
    tags = F.from_json("tags_json", "map<string,string>")
    for row in (
        osm.filter("osm_type = 'way' and quality_status in ('passed', 'warning')")
        .select(F.lower(F.trim(tags["highway"])).alias("highway"))
        .filter("highway IS NOT NULL")
        .groupBy("highway")
        .count()
        .collect()
    ):
        counts[row.highway] = row["count"]
    normalized = normalize_roads(osm, basins, config, routing_aoi_wkb=routing_aoi_wkb)
    accepted = normalized.accepted.cache()
    accepted_by_class = {
        row.highway_class: row.ways
        for row in accepted.groupBy("highway_class")
        .agg(F.countDistinct("osm_way_id").alias("ways"))
        .collect()
    }
    reason_counts = {
        row.rule: row["count"]
        for row in normalized.rejected.select(F.explode("_dq_rule_ids").alias("rule"))
        .groupBy("rule")
        .count()
        .collect()
    }
    normalized_at = monotonic()
    nodes, all_edges = build_road_graph(accepted, config, road_version=plan.road_version)
    all_edges = all_edges.cache()
    all_edge_count = all_edges.count()
    graphed_at = monotonic()
    routing = routing_aoi_wkb is not None
    graph_edges = scope_graph_edges(all_edges, routing_aoi_wkb) if routing else all_edges
    nodes, edges, relations = scoped_graph(nodes, graph_edges, basins, config, routing=routing)
    edges_by_class = {
        row.highway_class: row["count"] for row in edges.groupBy("highway_class").count().collect()
    }
    stats = (
        edges.agg(
            F.count("*").alias("edges"),
            F.count_if("bridge").alias("bridge_edges"),
            F.count_if("tunnel").alias("tunnel_edges"),
            F.count_if("ford").alias("ford_edges"),
        )
        .first()
        .asDict()
    )
    excluded = all_edges.join(edges.select("road_edge_id"), "road_edge_id", "left_anti")
    boundary_nodes = (
        endpoint_ids(excluded)
        .distinct()
        .join(nodes.selectExpr("road_node_id AS node_id"), "node_id", "left_semi")
        .count()
    )
    components, largest = count_components(edges)
    quality = evaluate_road_bundle(
        nodes,
        edges,
        relations,
        policy,
        pipeline_run_id=plan.pipeline_run_id,
        basins=basins,
        config=config,
    )
    return {
        **stats,
        "build_signature": plan.build_signature,
        "road_version": plan.road_version,
        "source_object_id": plan.source_object_id,
        "basin_version": plan.basin_version,
        "routing_aoi_version": plan.routing_aoi_version,
        "basins": basins.count(),
        "basins_with_road": relations.select("basin_id").distinct().count(),
        "relations": relations.count(),
        "nodes": nodes.count(),
        "excluded_edges": all_edge_count - stats["edges"],
        "nodes_adjacent_to_excluded_edges": boundary_nodes,
        "undirected_components": components,
        "largest_component_nodes": largest,
        "input_ways_by_class": dict(counts),
        "accepted_ways_by_class": accepted_by_class,
        "published_candidate_edges_by_class": edges_by_class,
        "rejection_counts": reason_counts,
        "blocked": quality.blocked,
        "quality_findings": {
            row.rule_id: row.observed_value
            for values in quality.findings.values()
            for row in values
            if row.status != "passed"
        },
        "seconds": {
            "normalize": round(normalized_at - started, 2),
            "graph": round(graphed_at - normalized_at, 2),
            "overlay_and_quality": round(monotonic() - graphed_at, 2),
        },
    }


if __name__ == "__main__":
    plan = RoadBuildPlan.from_document(json.loads(sys.argv[1]))
    config = load_road_config(ROOT / CONFIG_PATH)
    policy_path = ROOT / config.quality_policy_path
    policy = load_quality_policy(policy_path)
    if plan.config_hash != configuration_hash(config, policy_path.read_bytes()):
        raise ValueError("Road config changed since planning")
    runtime = load_spark_runtime_config(ROOT / "config/spark/local.yaml")
    spark = build_spark_session(
        "road-network-preview",
        config=runtime,
        pipeline=config.pipeline_id,
        pipeline_run_id=plan.pipeline_run_id,
        build_signature=plan.build_signature,
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print(json.dumps(preview(spark, runtime, plan, config, policy), sort_keys=True), flush=True)
    finally:
        spark.stop()
