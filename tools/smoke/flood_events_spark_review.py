"""Isolated fixture smoke: Spark/Sedona documents -> mentions -> event -> basins.

Run in the repository Spark image with /opt/flashflood mounted read-only.
No provider, catalog, MinIO or production write is performed.
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flashflood_data.pipelines.flood_events.basin_link import link_event_basin_frame
from flashflood_data.pipelines.flood_events.config import load_event_config, load_mention_config
from flashflood_data.pipelines.flood_events.document_revision import select_current_document_frame
from flashflood_data.pipelines.flood_events.events import (
    consolidate_event_frames,
    preserve_revision_history,
)
from flashflood_data.pipelines.flood_events.mentions import extract_mentions_frame
from flashflood_data.pipelines.flood_events.normalize import normalize_document_frame
from flashflood_data.pipelines.flood_events.quality import domain_quality_plan
from flashflood_data.pipelines.flood_events.reader import join_source_provenance
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.quality import apply_quality_plan

# SCHEMAS is generated from the physical Arrow contract; this standalone smoke
# intentionally does not import PyIceberg/PyArrow into the minimal Spark image.
SCHEMAS = {
    "source_document": "document_id STRING, document_version STRING, document_type STRING, source_id STRING, source_record_id STRING, article_key STRING, object_id STRING, source_revision STRING, title STRING, content_text STRING, content_text_checksum STRING, source_fields_json STRING, source_url STRING, published_at TIMESTAMP, retrieved_at TIMESTAMP, is_current BOOLEAN, normalization_version STRING, quality_status STRING",
    "flood_event_mention": "mention_id STRING, document_id STRING, document_version STRING, source_record_id STRING, evidence_start BIGINT, evidence_end BIGINT, evidence_text_hash STRING, evidence_text STRING, event_type STRING, observed BOOLEAN, start_time TIMESTAMP, end_time TIMESTAMP, time_precision STRING, time_text STRING, place_text STRING, admin_id STRING, admin_snapshot_id BIGINT, geometry_wkb BINARY, geometry_kind STRING, crs STRING, footprint_verified BOOLEAN, severity STRING, casualties BIGINT, affected_population BIGINT, damage_value DOUBLE, damage_unit STRING, raw_facts_json STRING, extractor_name STRING, extractor_version STRING, gazetteer_version STRING, confidence DOUBLE, review_status STRING, quality_status STRING, quality_rule_ids ARRAY<STRING>",
    "observed_flood_event": "flood_event_id STRING, event_revision INT, canonical_payload_hash STRING, event_type STRING, start_time TIMESTAMP, end_time TIMESTAMP, time_precision STRING, admin_id STRING, geometry_wkb BINARY, geometry_kind STRING, crs STRING, footprint_verified BOOLEAN, severity STRING, casualties BIGINT, affected_population BIGINT, damage_value DOUBLE, damage_unit STRING, fact_resolution_json STRING, review_status STRING, is_current BOOLEAN, match_policy_version STRING, merge_policy_version STRING, quality_status STRING",
    "event_evidence": "flood_event_id STRING, event_revision INT, mention_id STRING, evidence_role STRING, match_confidence DOUBLE, match_policy_version STRING, quality_status STRING",
    "event_basin": "flood_event_id STRING, event_revision INT, basin_id STRING, basin_version STRING, relation_type STRING, method STRING, method_version STRING, confidence DOUBLE, affected_area_km2 DOUBLE, footprint_verified BOOLEAN, quality_status STRING",
}


def main():
    spark = (
        SparkSession.builder.appName("flood-events-isolated-review")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.apache.sedona.sql.SedonaSqlExtensions",
        )
        .config("spark.sql.catalog.fixture", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.fixture.type", "hadoop")
        .config("spark.sql.catalog.fixture.warehouse", "file:///tmp/flood-fixture-warehouse")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        root = Path("/opt/flashflood")
        config = load_mention_config(root / "config/pipelines/flood_events/mentions.yaml")
        event_config = load_event_config(root / "config/pipelines/flood_events/events.yaml")
        policy = load_quality_policy(root / config.quality_policy_path)
        inventory = spark.createDataFrame(
            [
                ("old", "news", "available", "2026-10-01T00:00:00Z", None, "article-a", "v1"),
                ("a", "news", "available", "2026-10-02T00:00:00Z", None, "article-a", "v1"),
                ("b", "news", "available", "2026-10-02T00:00:00Z", None, "article-b", "v1"),
                (
                    "admin",
                    "sonla_admin_2025",
                    "available",
                    "2026-10-01T00:00:00Z",
                    None,
                    "communes",
                    "2025-07-01",
                ),
            ],
            "object_id STRING, source_id STRING, status STRING, retrieved_at STRING, provider_issued_at STRING, asset_id STRING, source_version STRING",
        )
        news = spark.createDataFrame(
            [
                ("old", "article-a", "Ngày 12/8/2026, lũ quét xảy ra tại xã A.", "passed"),
                (
                    "a",
                    "article-a",
                    "Ngày 12/8/2026, lũ quét xảy ra tại xã A, làm 2 người chết.",
                    "passed",
                ),
                (
                    "b",
                    "article-b",
                    "Ngày 12/8/2026, lũ quét đã xảy ra tại xã A, làm 2 người chết.",
                    "passed",
                ),
            ],
            "object_id STRING, article_key STRING, content_text STRING, quality_status STRING",
        )
        docs = select_current_document_frame(
            normalize_document_frame(join_source_provenance(news, inventory), document_type="news")
        ).cache()
        assert {r.object_id for r in docs.select("object_id").collect()} == {"a", "b"}
        admin = spark.createDataFrame(
            [("admin", "a", "sonla_admin_2025", '{"name":"xã A"}', "EPSG:4326", "passed")],
            "object_id STRING, source_feature_id STRING, source_id STRING, source_fields_json STRING, crs STRING, quality_status STRING",
        )
        admin = admin.withColumn(
            "geometry_wkb", F.expr("ST_AsBinary(ST_PolygonFromEnvelope(0D,0D,2D,1D))")
        )
        mention_schema = spark.createDataFrame([], SCHEMAS["flood_event_mention"]).schema
        mentions = extract_mentions_frame(
            docs, admin, inventory, config=config, admin_snapshot_id=11, schema=mention_schema
        ).cache()
        rows = mentions.collect()
        assert len(rows) == 2 and all(r.admin_id == "sonla_admin_2025:a" for r in rows)
        assert all(r.review_status == "accepted" and r._evidence_valid for r in rows)
        dq = apply_quality_plan(
            mentions,
            domain_quality_plan(policy, "flood_event_mention"),
            pipeline_run_id="fixture",
            dataset_id="silver.flood_event_mention",
            key_fields=["mention_id"],
        )
        assert not dq.blocked and dq.rejected.count() == 0
        previous = spark.createDataFrame([], SCHEMAS["observed_flood_event"])
        evidence_schema = spark.createDataFrame([], SCHEMAS["event_evidence"]).schema
        events, evidence = consolidate_event_frames(
            mentions,
            previous,
            config=event_config,
            event_schema=previous.schema,
            evidence_schema=evidence_schema,
        )
        events = events.cache()
        assert events.count() == 1 and evidence.count() == 2
        assert events.first().event_revision == 1
        retry, edges = consolidate_event_frames(
            mentions,
            events,
            config=event_config,
            event_schema=previous.schema,
            evidence_schema=evidence_schema,
        )
        assert retry.first().event_revision == 1 and edges.count() == 2
        history = preserve_revision_history(
            events, retry, identity="flood_event_id", version="event_revision"
        )
        assert history.count() == 1
        basins = spark.createDataFrame(
            [("b0", "v1", "EPSG:4326"), ("b1", "v1", "EPSG:4326")],
            "basin_id STRING, basin_version STRING, crs STRING",
        ).withColumn(
            "geometry_wkb",
            F.expr(
                "CASE WHEN basin_id = 'b0' THEN ST_AsBinary(ST_PolygonFromEnvelope(0D,0D,1D,1D)) ELSE ST_AsBinary(ST_PolygonFromEnvelope(1D,0D,2D,1D)) END"
            ),
        )
        links = link_event_basin_frame(events, basins)
        linked = links.collect()
        assert len(linked) == 2 and all(r.affected_area_km2 is None for r in linked)
        footprint_events = events.withColumn("geometry_kind", F.lit("footprint")).withColumn(
            "footprint_verified", F.lit(True)
        )
        footprint_links = link_event_basin_frame(footprint_events, basins)
        footprint_rows = footprint_links.collect()
        assert len(footprint_rows) == 2 and all(
            r.affected_area_km2 > 0 and r._footprint_total_valid for r in footprint_rows
        )
        overlapped = basins.unionByName(
            basins.filter("basin_id = 'b0'").withColumn("basin_id", F.lit("overlap"))
        )
        bad_links = link_event_basin_frame(footprint_events, overlapped)
        blocked = apply_quality_plan(
            bad_links,
            domain_quality_plan(policy, "event_basin"),
            pipeline_run_id="fixture",
            dataset_id="silver.event_basin",
            key_fields=[
                "flood_event_id",
                "event_revision",
                "basin_id",
                "basin_version",
                "relation_type",
            ],
        )
        assert blocked.blocked
        # Exercise the real shared Iceberg publisher, including empty initial output and retry.
        from flashflood_data.pipelines.flood_events.spark_job import _publish
        from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

        manager = SparkSnapshotManager("fixture")
        spark.sql("CREATE NAMESPACE fixture.silver")
        for name in ("observed_flood_event", "event_evidence", "event_basin"):
            spark.sql(f"CREATE TABLE fixture.silver.{name} ({SCHEMAS[name]}) USING iceberg")
        first = _publish(
            spark,
            manager,
            "silver.observed_flood_event",
            events,
            ("flood_event_id", "event_revision"),
        )
        repeated = _publish(
            spark,
            manager,
            "silver.observed_flood_event",
            retry,
            ("flood_event_id", "event_revision"),
        )
        assert first.snapshot_id == repeated.snapshot_id
        _publish(
            spark,
            manager,
            "silver.event_evidence",
            evidence,
            ("flood_event_id", "event_revision", "mention_id", "evidence_role"),
        )
        empty = _publish(
            spark,
            manager,
            "silver.event_basin",
            links.limit(0),
            ("flood_event_id", "event_revision", "basin_id", "basin_version", "relation_type"),
        )
        assert empty.row_count == 0 and empty.snapshot_id > 0
        link_quality = apply_quality_plan(
            links,
            domain_quality_plan(policy, "event_basin"),
            pipeline_run_id="fixture",
            dataset_id="silver.event_basin",
            key_fields=[
                "flood_event_id",
                "event_revision",
                "basin_id",
                "basin_version",
                "relation_type",
            ],
        )
        assert not link_quality.blocked and link_quality.rejected.count() == 0
        print(
            "PASS: two source documents -> two evidence mentions -> one event -> two admin basin links; retry revision unchanged",
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
