"""Exercise staged Crossing writes through disposable Spark and Iceberg tables."""

from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flashflood_data.pipelines.silver_crossings.config import load_crossings_config
from flashflood_data.pipelines.silver_crossings.models import INPUTS, OUTPUT, CrossingInputBundle
from flashflood_data.pipelines.silver_crossings.pipeline import (
    CONFIG_PATH,
    configuration_hash,
    plan_crossings_build,
)
from flashflood_data.pipelines.silver_crossings.spark_job import execute_stage
from flashflood_data.pipelines.silver_crossings.staging import (
    QUARANTINE,
    check_dataset,
    stage_request,
    validate_receipt,
)
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import PinnedSnapshot

CATALOG = "crossings_smoke"
ROOT = Path("/opt/flashflood")
ROAD, RIVER, BASIN = INPUTS
OSM = "bronze.osm_feature_raw"


def _create(spark, table, rows, columns):
    frame = (
        spark.createDataFrame(rows, columns + ", wkt STRING")
        .selectExpr("*", "'EPSG:4326' AS crs", "ST_AsBinary(ST_GeomFromWKT(wkt)) AS geometry_wkb")
        .drop("wkt")
    )
    frame.writeTo(f"{CATALOG}.{table}").using("iceberg").create()


def _create_tables(spark):
    for namespace in ("silver", "bronze", "quarantine"):
        spark.sql(f"CREATE NAMESPACE {CATALOG}.{namespace}")
    _create(
        spark,
        ROAD,
        [
            (
                "bridge-01",
                "road-v1",
                True,
                False,
                False,
                "1",
                17,
                "obj",
                "LINESTRING (104 21,104.2 21)",
            ),
            (
                "overlap-01",
                "road-v1",
                False,
                False,
                False,
                None,
                18,
                "obj",
                "LINESTRING (104.1 20.99,104.1 21.05)",
            ),
            (
                "far",
                "far-v1",
                False,
                False,
                False,
                None,
                19,
                "obj",
                "LINESTRING (104.03 21.2,104.05 21.2)",
            ),
            (
                "overlap-02",
                "overlap-v1",
                False,
                False,
                False,
                None,
                20,
                "obj",
                "LINESTRING (104.1 20.99,104.1 21.05)",
            ),
        ],
        "road_edge_id STRING, road_version STRING, bridge BOOLEAN, tunnel BOOLEAN, ford BOOLEAN, "
        "osm_layer STRING, osm_way_id BIGINT, source_object_id STRING",
    )
    _create(
        spark,
        RIVER,
        [("reach", "river-v1", "LINESTRING (104.1 20.9,104.1 21.1)")],
        "river_reach_id STRING, river_version STRING",
    )
    _create(
        spark,
        BASIN,
        [
            (
                "1",
                "basin-v1",
                None,
                "POLYGON ((103.9 20.8,104.3 20.8,104.3 21.3,103.9 21.3,103.9 20.8))",
            )
        ],
        "basin_id STRING, basin_version STRING, valid_to TIMESTAMP",
    )
    _create(
        spark,
        OSM,
        [
            (
                "obj",
                "way",
                "88",
                '{"waterway":"river"}',
                "passed",
                "LINESTRING (104.10005 20.9,104.10005 21.1)",
            ),
            (
                "obj",
                "way",
                "89",
                '{"waterway":"stream"}',
                "passed",
                "LINESTRING (104.15 20.9,104.15 21.1)",
            ),
            (
                "other-object",
                "way",
                "99",
                '{"waterway":"river"}',
                "passed",
                "LINESTRING (104.18 20.9,104.18 21.1)",
            ),
        ],
        "object_id STRING, osm_type STRING, osm_id STRING, tags_json STRING, quality_status STRING",
    )
    spark.sql(f"""
        CREATE TABLE {CATALOG}.{OUTPUT} (
          crossing_id STRING NOT NULL, road_edge_id STRING NOT NULL, road_version STRING NOT NULL,
          river_reach_id STRING, river_version STRING NOT NULL,
          crossing_type STRING NOT NULL, geometry_wkb BINARY NOT NULL, crs STRING NOT NULL,
          deck_height_m DOUBLE, geometry_processing_version STRING NOT NULL,
          quality_status STRING NOT NULL, waterway_osm_id STRING, waterway_object_id STRING
        ) USING iceberg
    """)
    spark.sql(f"""
        CREATE TABLE {CATALOG}.{QUARANTINE} (
          rejection_id STRING NOT NULL, pipeline_run_id STRING NOT NULL, layer STRING NOT NULL,
          target_dataset_id STRING NOT NULL, object_id STRING, input_table STRING,
          input_snapshot_id BIGINT, source_record_key STRING NOT NULL,
          quality_policy_id STRING NOT NULL, rule_ids ARRAY<STRING> NOT NULL,
          reason_codes_json STRING NOT NULL, record_json STRING, record_uri STRING,
          parser_version STRING, rejected_at TIMESTAMP NOT NULL
        ) USING iceberg
    """)


def _snapshot(spark, table):
    latest = spark.sql(f"SELECT snapshot_id FROM {CATALOG}.{table}.refs WHERE name='main'").first()
    return None if latest is None else latest.snapshot_id


def _run_build(spark, fixture_root, road_version):
    config = load_crossings_config(ROOT / CONFIG_PATH)
    policy_path = ROOT / config.quality_policy_path
    policy = load_quality_policy(policy_path)
    bundle = CrossingInputBundle(
        snapshots=tuple(PinnedSnapshot(table, _snapshot(spark, table)) for table in (*INPUTS, OSM)),
        road_version=road_version,
        river_version="river-v1",
        basin_version="basin-v1",
        road_run_id="road-input-run",
        river_run_id="river-input-run",
    )
    plan = plan_crossings_build(
        bundle, config, policy.policy_id, configuration_hash(config, policy_path.read_bytes())
    )

    def stage(name, dependencies=()):
        request = stage_request(plan, name, dependencies)
        receipt = execute_stage(
            spark, CATALOG, request, config, policy, checkpoint_root=fixture_root
        )
        validate_receipt(receipt, plan, name)
        print(
            f"{road_version} {name}: {receipt['outcome']} in {receipt['elapsed_seconds']}s "
            f"{receipt['phase_seconds']}",
            flush=True,
        )
        return receipt

    detected = stage("detect")
    if road_version == "road-v1":
        first = detected["datasets"]["candidates"]
        invalid = {**first, "checksum": "0" * 64}
        try:
            check_dataset(fixture_root, plan.build_signature, "detect", "candidates", invalid)
        except ValueError as error:
            assert "checksum mismatch" in str(error)
        else:
            raise AssertionError("a bad checkpoint checksum was accepted")
    validated = stage("validate", (detected,))
    if road_version == "far-v1":
        rejected = validated["datasets"]["rejected"]
        invalid = {
            **validated,
            "datasets": {**validated["datasets"], "rejected": {**rejected, "checksum": "0" * 64}},
        }
        try:
            stage("publish", (invalid,))
        except ValueError as error:
            assert "checksum mismatch" in str(error)
        else:
            raise AssertionError("no_crossings accepted a corrupt checkpoint")
    publication = stage("publish", (validated,))
    if road_version == "road-v1":
        retry = stage("publish", (validated,))
        assert retry["outputs"] == publication["outputs"]
    return publication


def main():
    with TemporaryDirectory(prefix="crossings-smoke-") as scratch:
        path = Path(scratch)
        spark = (
            SparkSession.builder.appName("crossings-smoke")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "org.apache.sedona.sql.SedonaSqlExtensions",
            )
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
            .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(path / "warehouse"))
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            _create_tables(spark)
            checkpoints = path / "checkpoint"
            good = _run_build(spark, checkpoints, "road-v1")
            assert good["outcome"] == "published"
            snapshot = _snapshot(spark, OUTPUT)
            rows = (
                spark.table(f"{CATALOG}.{OUTPUT}")
                .select(
                    "road_edge_id",
                    "crossing_type",
                    "river_reach_id",
                    "waterway_osm_id",
                    "waterway_object_id",
                )
                .collect()
            )
            assert {tuple(row) for row in rows} == {
                ("bridge-01", "bridge", "reach", None, None),
                ("bridge-01", "bridge", None, "89", "obj"),
            }
            quarantined = spark.table(f"{CATALOG}.{QUARANTINE}")
            assert quarantined.count() == 1
            assert quarantined.where(F.col("input_table") == ROAD).count() == 1

            empty = _run_build(spark, checkpoints, "far-v1")
            assert empty["outcome"] == "no_crossings" and not empty["outputs"]
            blocked = _run_build(spark, checkpoints, "overlap-v1")
            assert blocked["outcome"] == "blocked"
            assert blocked["status"] == "failed"
            assert _snapshot(spark, OUTPUT) == snapshot
            assert quarantined.count() == 2
            print(
                "Crossing staging, quarantine, zero output, blocked output, and replay passed",
                flush=True,
            )
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
