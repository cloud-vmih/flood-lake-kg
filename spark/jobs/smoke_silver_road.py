"""Run Road through independent stages on a disposable local Iceberg catalog."""

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flashflood_data.pipelines.silver_road.config import load_road_config
from flashflood_data.pipelines.silver_road.pipeline import (
    CONFIG_PATH,
    INPUTS,
    OUTPUTS,
    configuration_hash,
    plan_road_build,
    stage_request,
)
from flashflood_data.pipelines.silver_road.spark_job import execute_stage
from flashflood_data.pipelines.silver_road.staging import QUARANTINE, validate_receipt
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.publish import SparkTablePublisher

CATALOG = "road_test"

SCHEMAS = {
    OUTPUTS[0]: (
        "road_node_id STRING NOT NULL, road_version STRING NOT NULL, osm_node_id BIGINT, "
        "geometry_wkb BINARY NOT NULL, crs STRING NOT NULL, elevation_m DOUBLE, "
        "node_type STRING NOT NULL, source_object_id STRING NOT NULL"
    ),
    OUTPUTS[1]: (
        "road_edge_id STRING NOT NULL, road_version STRING NOT NULL, from_node_id STRING NOT NULL, "
        "to_node_id STRING NOT NULL, osm_way_id BIGINT, geometry_wkb BINARY NOT NULL, "
        "crs STRING NOT NULL, length_m DOUBLE NOT NULL, base_travel_time_s DOUBLE, "
        "oneway BOOLEAN NOT NULL, highway_class STRING, surface STRING, bridge BOOLEAN, "
        "tunnel BOOLEAN, ford BOOLEAN, osm_layer STRING, source_object_id STRING NOT NULL"
    ),
    OUTPUTS[2]: (
        "road_edge_id STRING NOT NULL, road_version STRING NOT NULL, basin_id STRING NOT NULL, "
        "basin_version STRING NOT NULL, geometry_processing_version STRING NOT NULL, "
        "length_inside_m DOUBLE NOT NULL, intersection_ratio DOUBLE NOT NULL, "
        "quality_status STRING NOT NULL"
    ),
    QUARANTINE: (
        "rejection_id STRING NOT NULL, pipeline_run_id STRING NOT NULL, layer STRING NOT NULL, "
        "target_dataset_id STRING NOT NULL, object_id STRING, input_table STRING, "
        "input_snapshot_id BIGINT, source_record_key STRING NOT NULL, "
        "quality_policy_id STRING NOT NULL, rule_ids ARRAY<STRING> NOT NULL, "
        "reason_codes_json STRING NOT NULL, record_json STRING, record_uri STRING, "
        "parser_version STRING, rejected_at TIMESTAMP NOT NULL"
    ),
}


def spatial(spark, rows, schema):
    return (
        spark.createDataFrame(rows, schema)
        .withColumn("geometry_wkb", F.expr("ST_AsBinary(ST_GeomFromWKT(wkt))"))
        .drop("wkt")
    )


def run_fixture(spark, root, checkpoint):
    config = load_road_config(root / CONFIG_PATH)
    policy_path = root / config.quality_policy_path
    policy = load_quality_policy(policy_path)
    config_hash = configuration_hash(config, policy_path.read_bytes())
    for namespace in ("bronze", "meta", "silver", "quarantine"):
        spark.sql(f"CREATE NAMESPACE {CATALOG}.{namespace}")
    for table, schema in SCHEMAS.items():
        spark.sql(f"CREATE TABLE {CATALOG}.{table} ({schema}) USING iceberg")

    ways = (
        spatial(
            spark,
            [
                (
                    "obj",
                    "way",
                    "1",
                    '{"highway":"primary"}',
                    "LINESTRING (104.9 21,104.94 21,105.1 21)",
                    [100, 101, 102],
                ),
                (
                    "obj",
                    "way",
                    "2",
                    '{"highway":"secondary","bridge":"yes","oneway":"-1"}',
                    "LINESTRING (104.94 21,104.96 21.04)",
                    [101, 103],
                ),
                ("obj", "way", "3", '{"highway":"primary"}', "POINT (104.9 21)", None),
                (
                    "obj",
                    "way",
                    "4",
                    '{"highway":"primary"}',
                    "LINESTRING (103 20,103.1 20)",
                    [105, 106],
                ),
                (
                    "obj",
                    "way",
                    "5",
                    '{"highway":"footway"}',
                    "LINESTRING (104.94 21,104.96 21)",
                    [101, 107],
                ),
                (
                    "obj",
                    "way",
                    "6",
                    '{"highway":"residential"}',
                    "LINESTRING (104.9 21,104.92 21)",
                    None,
                ),
            ],
            "object_id STRING, osm_type STRING, osm_id STRING, tags_json STRING, "
            "wkt STRING, osm_node_refs ARRAY<BIGINT>",
        )
        .withColumn("crs", F.lit("EPSG:4326"))
        .withColumn("quality_status", F.lit("passed"))
    )
    ways.writeTo(f"{CATALOG}.{INPUTS[0]}").using("iceberg").create()
    spark.createDataFrame(
        [("obj", config.source_id, "available")],
        "object_id STRING, source_id STRING, status STRING",
    ).writeTo(f"{CATALOG}.{INPUTS[1]}").using("iceberg").create()
    basins = (
        spatial(
            spark,
            [
                ("left", "bv1", "POLYGON ((104.8 20.9,105 20.9,105 21.1,104.8 21.1,104.8 20.9))"),
                ("right", "bv1", "POLYGON ((105 20.9,105.2 20.9,105.2 21.1,105 21.1,105 20.9))"),
            ],
            "basin_id STRING, basin_version STRING, wkt STRING",
        )
        .withColumn("crs", F.lit("EPSG:4326"))
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
    )
    basins.writeTo(f"{CATALOG}.{INPUTS[2]}").using("iceberg").create()

    def snapshot(table):
        return spark.sql(f"SELECT snapshot_id FROM {CATALOG}.{table}.snapshots").first().snapshot_id

    plan = plan_road_build(
        tuple(PinnedSnapshot(table, snapshot(table)) for table in INPUTS),
        source_object_id="obj",
        basin_version="bv1",
        config_hash=config_hash,
        algorithm_version=config.algorithm_version,
        policy_id=policy.policy_id,
        contract_version=config.contract_version,
    )
    receipts = []

    def execute(stage):
        request = stage_request(plan, stage, receipts)
        receipt = execute_stage(spark, CATALOG, request, config, policy, checkpoint_root=checkpoint)
        validate_receipt(receipt, request, stage, OUTPUTS)
        assert receipt["status"] == "succeeded", receipt["quality_rows"]
        print(f"{stage}: {receipt['elapsed_seconds']}s", flush=True)
        return receipt

    receipts.append(execute("normalize"))
    receipts.append(execute("graph"))
    original_publish = SparkTablePublisher.publish

    def fail_at_edge(publisher, frame, **kwargs):
        if publisher.table == f"{CATALOG}.{OUTPUTS[1]}":
            raise RuntimeError("injected Road edge failure")
        return original_publish(publisher, frame, **kwargs)

    with patch.object(SparkTablePublisher, "publish", fail_at_edge):
        try:
            execute("publish")
        except RuntimeError as error:
            assert str(error) == "injected Road edge failure"
        else:
            raise AssertionError("injected Road edge failure did not run")
    node_snapshot = snapshot(OUTPUTS[0])
    assert spark.table(f"{CATALOG}.{OUTPUTS[1]}").count() == 0
    receipts.append(execute("publish"))
    assert snapshot(OUTPUTS[0]) == node_snapshot

    edges = spark.table(f"{CATALOG}.{OUTPUTS[1]}")
    assert edges.count() == 3
    assert edges.filter("osm_way_id = 2 and oneway").count() == 1
    nodes = spark.table(f"{CATALOG}.{OUTPUTS[0]}")
    assert nodes.count() == 4
    junction = nodes.filter("osm_node_id = 101 and node_type = 'junction'").first()
    assert edges.filter("osm_way_id = 2").first().to_node_id == junction.road_node_id
    assert spark.table(f"{CATALOG}.{OUTPUTS[2]}").count() == 4
    rejects = spark.table(f"{CATALOG}.{QUARANTINE}").orderBy("source_record_key").collect()
    assert len(rejects) == 2
    assert all(row.object_id is None and row.input_table == INPUTS[0] for row in rejects)
    assert "obj|way|3" in rejects[0].source_record_key
    assert "obj|way|6" in rejects[1].source_record_key
    assert rejects[1].rule_ids == ["road_osm_node_refs_aligned"]

    print("Road stage, quarantine and partial publish retry smoke passed", flush=True)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="road-smoke-") as temporary:
        temp = Path(temporary)
        spark = (
            SparkSession.builder.master("local[1]")
            .appName("road-domain-smoke")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "org.apache.sedona.sql.SedonaSqlExtensions",
            )
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
            .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(temp / "warehouse"))
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            run_fixture(spark, Path("/opt/flashflood"), temp / "checkpoint")
        finally:
            spark.stop()
