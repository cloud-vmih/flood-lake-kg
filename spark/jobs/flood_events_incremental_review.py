"""Read-only regression of independent event scopes using real main schemas/data."""

from pathlib import Path

from flashflood_data.pipelines.flood_events.config import load_event_config, load_mention_config
from flashflood_data.pipelines.flood_events.events import consolidate_event_frames
from flashflood_data.pipelines.flood_events.frames import independent_frame
from flashflood_data.pipelines.flood_events.incremental import (
    SCOPE,
    active_mentions,
    basin_link_candidates,
    changed_event_scopes,
)
from flashflood_data.shared.spark.models import load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session


def main():
    from pyspark.sql import functions as F

    root = Path("/opt/flashflood")
    cfg = load_spark_runtime_config(root / "config/spark/local.yaml")
    spark = build_spark_session(
        "flood-incremental-read-only",
        config=cfg,
        pipeline="flood_incremental_review",
        pipeline_run_id="read-only",
        build_signature="two-independent-scopes",
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        prefix = cfg.catalog_name + "."
        mention_config = load_mention_config(root / "config/pipelines/flood_events/mentions.yaml")
        event_config = load_event_config(root / "config/pipelines/flood_events/events.yaml")
        documents = spark.table(prefix + "silver.source_document")
        all_mentions = spark.table(prefix + "silver.flood_event_mention")
        admin_snapshot = int(
            spark.sql(
                f"SELECT snapshot_id FROM {prefix}bronze.admin_boundary_raw.snapshots "
                "ORDER BY committed_at DESC LIMIT 1"
            ).first()[0]
        )
        active = independent_frame(
            active_mentions(
                all_mentions, documents, config=mention_config, admin_snapshot_id=admin_snapshot
            )
        )
        admin_a = "sonla_admin_2025:diaphanhanhchinhcapxa_2025.1399"
        admin_b = "sonla_admin_2025:diaphanhanhchinhcapxa_2025.1395"
        before = active.filter(F.col("admin_id").isin(admin_a, admin_b)).cache()
        assert before.count() == 2
        old_events = (
            independent_frame(spark.table(prefix + "silver.observed_flood_event"))
            .filter(F.col("is_current") & F.col("admin_id").isin(admin_a, admin_b))
            .cache()
        )
        assert old_events.count() == 2
        changed = (
            before.filter(F.col("admin_id") == admin_a)
            .withColumn("mention_id", F.lit("a" * 64))
            .withColumn("casualties", F.lit(1).cast("long"))
        )
        after = before.filter(F.col("admin_id") == admin_b).unionByName(changed)
        scopes = changed_event_scopes(after, before).cache()
        assert [r.admin_id for r in scopes.select("admin_id").collect()] == [admin_a]
        selected = after.join(scopes, SCOPE, "left_semi")
        events, evidence = consolidate_event_frames(
            selected,
            old_events,
            config=event_config,
            event_schema=old_events.schema,
            evidence_schema=spark.table(prefix + "silver.event_evidence").schema,
        )
        events = independent_frame(events).cache()
        found = events.select(
            "admin_id", "event_revision", "flood_event_id", "casualties"
        ).collect()
        old = (
            old_events.filter(F.col("admin_id") == admin_a)
            .select("event_revision", "flood_event_id")
            .first()
        )
        assert len(found) == 1 and found[0].admin_id == admin_a
        assert found[0].flood_event_id == old.flood_event_id
        assert found[0].event_revision == old.event_revision + 1 and found[0].casualties == 1
        assert evidence.count() == 1
        assert changed_event_scopes(before, before).count() == 0
        removed = changed_event_scopes(before.filter(F.col("admin_id") == admin_b), before)
        assert [r.admin_id for r in removed.select("admin_id").collect()] == [admin_a]
        moved = changed.withColumn("admin_id", F.lit(admin_b))
        assert {r.admin_id for r in changed_event_scopes(moved, before).collect()} == {
            admin_a,
            admin_b,
        }
        rejected = changed.withColumn("review_status", F.lit("needs_review"))
        assert changed_event_scopes(before.unionByName(rejected), before).count() == 0
        assert basin_link_candidates(old_events, events, rebuild_all=False).count() == 1
        relinked = basin_link_candidates(old_events, events, rebuild_all=True)
        assert relinked.count() == 2  # Preserved B must also get the new basin version.
        assert (
            relinked.filter(F.col("admin_id") == admin_b).select("event_revision").first()[0] == 1
        )
        print(
            "PASS independent scopes: change A leaves B untouched; no-op/removal/move/review and basin-only relink",
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
