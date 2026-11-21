"""Bounded Spark regression for per-asset admin revisions; no lake reads/writes."""

from pathlib import Path

from pyspark.sql import SparkSession

from flashflood_data.pipelines.flood_events.config import load_mention_config
from flashflood_data.pipelines.flood_events.mentions import select_current_admin_frame


def main():
    config = load_mention_config(
        Path("/opt/flashflood/config/pipelines/flood_events/mentions.yaml")
    )
    spark = (
        SparkSession.builder.appName("flood-admin-asset-regression")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        inventory = spark.createDataFrame(
            [
                ("old-a", "asset-a", "2025-07-01", "2026-01-01", "available"),
                ("new-a", "asset-a", "2025-07-01", "2026-02-01", "available"),
                ("b", "asset-b", "2025-07-01", "2026-01-01", "available"),
                ("wrong-version", "asset-b", "other-version", "2026-03-01", "available"),
                ("unavailable", "asset-b", "2025-07-01", "2026-04-01", "unavailable"),
            ],
            "object_id STRING, asset_id STRING, source_version STRING, retrieved_at STRING, status STRING",
        )
        from pyspark.sql import functions as F

        inventory = inventory.withColumn("source_id", F.lit("sonla_admin_2025"))
        admin = (
            spark.createDataFrame(
                [
                    ("old-a", "A"),
                    ("new-a", "A"),
                    ("b", "B"),
                    ("wrong-version", "B"),
                    ("unavailable", "B"),
                ],
                "object_id STRING, source_feature_id STRING",
            )
            .withColumn("source_id", F.lit("sonla_admin_2025"))
            .withColumn("quality_status", F.lit("passed"))
        )
        found = {
            (r.object_id, r.source_feature_id)
            for r in select_current_admin_frame(admin, inventory, config=config).collect()
        }
        assert found == {("new-a", "A"), ("b", "B")}, found
        print(
            "PASS: keeps both commune assets; selects latest revision; excludes wrong version/unavailable objects",
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
