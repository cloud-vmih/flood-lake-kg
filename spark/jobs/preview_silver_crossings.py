"""Read pinned Iceberg snapshots and report Crossing coverage without committing output."""

import json
import sys
from pathlib import Path
from time import monotonic

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from flashflood_data.pipelines.silver_crossings.config import load_crossings_config
from flashflood_data.pipelines.silver_crossings.pipeline import (
    CONFIG_PATH,
    CrossingsBuildPlan,
    configuration_hash,
)
from flashflood_data.pipelines.silver_crossings.quality import evaluate_crossings
from flashflood_data.pipelines.silver_crossings.reader import read_crossing_inputs
from flashflood_data.pipelines.silver_crossings.transform import detect_crossings
from flashflood_data.pipelines.study_area.routing import load_routing_aoi
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session

ROOT = Path("/opt/flashflood")


def main():
    plan = CrossingsBuildPlan.from_document(json.loads(sys.argv[1]))
    config = load_crossings_config(ROOT / CONFIG_PATH)
    path = ROOT / config.quality_policy_path
    if configuration_hash(config, path.read_bytes()) != plan.config_hash:
        raise ValueError("Crossing config changed since planning")
    policy = load_quality_policy(path)
    runtime = load_spark_runtime_config(ROOT / "config/spark/local.yaml")
    spark = build_spark_session(
        "crossing-preview",
        config=runtime,
        pipeline="silver_river_crossings",
        pipeline_run_id=plan.pipeline_run_id,
        build_signature=plan.build_signature,
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.maxPlanStringLength", "8192")
    try:
        started = monotonic()
        inputs = read_crossing_inputs(spark, plan, runtime.catalog_name)
        routing_aoi_wkb = None
        if plan.bundle.routing_aoi_version is not None:
            scope = load_routing_aoi(
                ROOT / "dataset/harmonized/aoi", version=plan.bundle.routing_aoi_version
            )
            routing_aoi_wkb = scope.geometry.wkb
        detected = detect_crossings(
            *inputs[:3],
            config,
            osm_waterways=inputs[3] if len(inputs) == 4 else None,
            river_version=plan.bundle.river_version,
            routing_aoi_wkb=routing_aoi_wkb,
        )
        # The DAG uses Parquet to separate detect from validation. Bound the
        # preview's Spark plan across that same boundary in a single process.
        candidates = detected.candidates.localCheckpoint(eager=True)
        rejected = detected.rejected.localCheckpoint(eager=True)
        print(json.dumps({"detected": detected.metrics}, sort_keys=True), flush=True)
        dq = evaluate_crossings(
            candidates,
            rejected,
            inputs,
            config,
            policy,
            pipeline_run_id=plan.pipeline_run_id,
            input_versions=(
                plan.bundle.road_version,
                plan.bundle.river_version,
                plan.bundle.basin_version,
            ),
            routing_aoi_wkb=routing_aoi_wkb,
        )
        accepted = dq.accepted.withColumn(
            "crossing_source",
            F.when(F.col("river_reach_id").isNull(), "osm").otherwise("hydrorivers"),
        ).cache()
        basins = inputs[2].selectExpr("basin_id", "ST_GeomFromWKB(geometry_wkb) AS shape")
        points = accepted.selectExpr("crossing_id", "ST_GeomFromWKB(geometry_wkb) AS point")
        covered = points.join(basins, F.expr("ST_Covers(shape, point)"))
        by_basin = covered.groupBy("basin_id").count().orderBy("basin_id").collect()
        position = F.expr(
            f"struct(round(ST_X(ST_GeomFromWKB(geometry_wkb)), {config.coordinate_precision}), "
            f"round(ST_Y(ST_GeomFromWKB(geometry_wkb)), {config.coordinate_precision}))"
        )
        examples = (
            accepted.withColumn(
                "sample_rank",
                F.row_number().over(
                    Window.partitionBy("crossing_type", "crossing_source").orderBy("crossing_id")
                ),
            )
            .filter("sample_rank = 1")
            .selectExpr(
                "crossing_type",
                "road_edge_id",
                "river_reach_id",
                "crossing_source",
                "waterway_osm_id",
                "waterway_object_id",
                "ST_GeomFromWKB(geometry_wkb) AS point",
            )
            .join(
                inputs[0].selectExpr(
                    "road_edge_id",
                    "bridge",
                    "tunnel",
                    "ford",
                    "osm_layer",
                    "osm_way_id",
                    "ST_GeomFromWKB(geometry_wkb) AS road_shape",
                ),
                "road_edge_id",
            )
            .join(
                inputs[1].selectExpr(
                    "river_reach_id", "ST_GeomFromWKB(geometry_wkb) AS river_shape"
                ),
                "river_reach_id",
                "left",
            )
        )
        if len(inputs) == 4:
            examples = examples.join(
                inputs[3].selectExpr(
                    "waterway_osm_id",
                    "waterway_object_id",
                    "ST_GeomFromWKB(geometry_wkb) AS osm_waterway_shape",
                ),
                ["waterway_osm_id", "waterway_object_id"],
                "left",
            ).withColumn(
                "distance_to_osm_waterway_deg", F.expr("ST_Distance(point, osm_waterway_shape)")
            )
        else:
            examples = examples.withColumn(
                "distance_to_osm_waterway_deg", F.lit(None).cast("double")
            )
        examples = examples.selectExpr(
            "crossing_type",
            "road_edge_id",
            "river_reach_id",
            "crossing_source",
            "waterway_osm_id",
            "waterway_object_id",
            "bridge",
            "tunnel",
            "ford",
            "osm_layer",
            "osm_way_id",
            "ST_AsText(point) AS point_wkt",
            "ST_Distance(point, road_shape) AS distance_to_road_deg",
            "ST_Distance(point, river_shape) AS distance_to_river_deg",
            "distance_to_osm_waterway_deg",
        )
        document = {
            "build_signature": plan.build_signature,
            "road_version": plan.bundle.road_version,
            "river_version": plan.bundle.river_version,
            "routing_aoi_version": plan.bundle.routing_aoi_version,
            "blocked": dq.blocked,
            "counts": {
                row.crossing_type: row["count"]
                for row in accepted.groupBy("crossing_type").count().collect()
            },
            "counts_by_source": [
                row.asDict()
                for row in accepted.groupBy("crossing_source", "crossing_type").count().collect()
            ],
            "positions_by_type": {
                row.crossing_type: row.positions
                for row in accepted.groupBy("crossing_type")
                .agg(F.count_distinct(position).alias("positions"))
                .collect()
            },
            "rejected": dq.rejected.count(),
            "basins_with_crossings": len(by_basin),
            "total_basins": basins.select("basin_id").distinct().count(),
            "rows_by_basin": {row.basin_id: row["count"] for row in by_basin},
            "findings": {item.rule_id: item.failed_row_count for item in dq.findings},
            "samples": [row.asDict() for row in examples.collect()],
            "elapsed_seconds": round(monotonic() - started, 3),
        }
        print(json.dumps(document, sort_keys=True), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
