"""Read-only Spark check of the reviewed main document and authoritative admin snapshot."""

from pathlib import Path

from flashflood_data.pipelines.flood_events.config import load_mention_config
from flashflood_data.pipelines.flood_events.mentions import extract_mentions_frame
from flashflood_data.shared.spark.models import load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session


def main():
    from pyspark.sql import functions as F

    root = Path("/opt/flashflood")
    config = load_mention_config(root / "config/pipelines/flood_events/mentions.yaml")
    runtime = load_spark_runtime_config(root / "config/spark/local.yaml")
    spark = build_spark_session(
        "reviewed-locations-read-only",
        config=runtime,
        pipeline="reviewed_locations_read_only",
        pipeline_run_id="review-locations-25",
        build_signature="read-only-configured-source",
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        prefix = runtime.catalog_name + "."
        review = config.reviewed_locations[0]
        docs = spark.table(prefix + "silver.source_document").filter(
            (F.col("object_id") == review.object_id)
            & (F.col("source_record_id") == review.source_record_id)
            & F.col("is_current")
        )
        assert docs.count() == 1
        admin = spark.table(prefix + config.admin_input_table)
        inventory = spark.table(prefix + "meta.source_objects")
        schema = spark.table(prefix + "silver.flood_event_mention").schema
        output = extract_mentions_frame(
            docs, admin, inventory, config=config, admin_snapshot_id=1, schema=schema
        )
        # Collect only bounded IDs/text/facts; geometry stays on executors.
        found = output.select(
            "place_text",
            "admin_id",
            "review_status",
            "casualties",
            "affected_population",
            "damage_value",
            "_evidence_valid",
        ).collect()
        assert len(found) == 2
        assert {r.place_text for r in found} == set(review.places)
        assert len({r.admin_id for r in found}) == 2
        assert all(
            r.review_status == "accepted"
            and r._evidence_valid
            and r.casualties is None
            and r.affected_population is None
            and r.damage_value is None
            for r in found
        )
        print(
            "PASS: reviewed record 25 produces two distinct resolved mentions with valid evidence and no copied totals",
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
