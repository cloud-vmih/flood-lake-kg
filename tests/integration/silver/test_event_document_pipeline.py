"""Local Spark smoke for executor normalization and revision selection; no lake writes."""

import pytest

pytest.importorskip("pyspark", reason="Document integration requires the Spark runtime")

from pyspark.sql import SparkSession

from flashflood_data.pipelines.flood_events.document_revision import select_current_document_frame
from flashflood_data.pipelines.flood_events.normalize import normalize_document_frame
from flashflood_data.pipelines.flood_events.reader import join_source_provenance


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("flood-document-smoke")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_current_revision_and_historical_evidence_on_spark(spark):
    inventory = spark.createDataFrame(
        [
            ("old", "news", "available", "2026-10-01T00:00:00Z", None),
            ("new", "news", "available", "2026-10-02T00:00:00Z", None),
            ("bad", "news", "available", "2026-10-03T00:00:00Z", None),
            ("h1", "history", "available", "2026-10-01T00:00:00Z", None),
        ],
        "object_id STRING, source_id STRING, status STRING, retrieved_at STRING, provider_issued_at STRING",
    )
    news = spark.createDataFrame(
        [
            ("old", "a1", "Lũ xảy ra tại Sơn La.", "passed", "keep"),
            ("new", "a1", "Lũ xảy ra tại Sơn La. Hai hộ bị ảnh hưởng.", "warning", "review"),
            ("bad", "a1", "Record lỗi.", "rejected", "keep"),
        ],
        "object_id STRING, article_key STRING, content_text STRING, quality_status STRING, triage_status STRING",
    )
    historical = spark.createDataFrame(
        [
            ("h1", "32", None, '{"STT":32,"Ngày xảy ra":"tháng 8/2020"}', "tháng 8/2020", "passed"),
        ],
        "object_id STRING, source_record_id STRING, event_text STRING, original_fields_json STRING, source_valid_time STRING, quality_status STRING",
    )
    candidates = normalize_document_frame(
        join_source_provenance(news, inventory), document_type="news"
    )
    candidates = candidates.unionByName(
        normalize_document_frame(
            join_source_provenance(historical, inventory), document_type="historical"
        )
    )
    result = select_current_document_frame(candidates)
    rows = {row.object_id: row.asDict() for row in result.collect()}
    assert set(rows) == {"new", "h1"}
    assert rows["new"]["quality_status"] == "warning"
    assert rows["h1"]["article_key"] is None
    assert "tháng 8/2020" in rows["h1"]["content_text"]
    reordered = select_current_document_frame(
        candidates.repartition(3).sortWithinPartitions("object_id")
    )
    assert {r.document_id: r.document_version for r in reordered.collect()} == {
        r["document_id"]: r["document_version"] for r in rows.values()
    }


def test_admin_revision_selection_keeps_every_asset_in_the_approved_version(spark):
    from pathlib import Path

    from flashflood_data.pipelines.flood_events.config import load_mention_config
    from flashflood_data.pipelines.flood_events.mentions import select_current_admin_frame

    config = load_mention_config(
        Path(__file__).resolve().parents[3] / "config/pipelines/flood_events/mentions.yaml"
    )
    inventory = spark.createDataFrame(
        [
            ("old-a", "sonla_admin_2025", "asset-a", "2025-07-01", "2026-01-01", "available"),
            ("new-a", "sonla_admin_2025", "asset-a", "2025-07-01", "2026-02-01", "available"),
            ("b", "sonla_admin_2025", "asset-b", "2025-07-01", "2026-01-01", "available"),
            (
                "wrong-version",
                "sonla_admin_2025",
                "asset-b",
                "other-version",
                "2026-03-01",
                "available",
            ),
            (
                "unavailable",
                "sonla_admin_2025",
                "asset-b",
                "2025-07-01",
                "2026-04-01",
                "unavailable",
            ),
        ],
        "object_id STRING, source_id STRING, asset_id STRING, source_version STRING, retrieved_at STRING, status STRING",
    )
    admin = spark.createDataFrame(
        [
            (object_id, "sonla_admin_2025", feature, "passed")
            for object_id, feature in [
                ("old-a", "A"),
                ("new-a", "A"),
                ("b", "B"),
                ("wrong-version", "B"),
                ("unavailable", "B"),
            ]
        ],
        "object_id STRING, source_id STRING, source_feature_id STRING, quality_status STRING",
    )
    selected = select_current_admin_frame(admin, inventory, config=config)
    assert {(r.object_id, r.source_feature_id) for r in selected.collect()} == {
        ("new-a", "A"),
        ("b", "B"),
    }


def test_curated_evidence_on_spark(spark):
    from pathlib import Path

    from flashflood_data.pipelines.flood_events.config import load_mention_config
    from flashflood_data.pipelines.flood_events.curation import reviewed_frame
    from flashflood_data.shared.flood_review import Decision

    config = load_mention_config(Path("config/pipelines/flood_events/mentions.yaml"))
    entry = Decision(
        mention_id="a" * 64,
        document_id="b" * 64,
        document_version="c" * 64,
        evidence_text_hash="d" * 64,
        action="approve",
        reviewer="test",
        start_time="2025-07-27T02:00:00+07:00",
        event_type="flash_flood",
        admin_id="sonla_admin_2025:1",
    ).model_dump(mode="json")
    docs = spark.createDataFrame(
        [("b" * 64, "c" * 64)], "document_id string, document_version string"
    )
    admin = spark.createDataFrame(
        [
            (
                "obj",
                "sonla_admin_2025",
                "1",
                "passed",
                '{"a03_ten":"Xã A"}',
                b"geometry",
                "EPSG:4326",
            )
        ],
        "object_id string, source_id string, source_feature_id string, quality_status string, "
        "source_fields_json string, geometry_wkb binary, crs string",
    )
    inventory = spark.createDataFrame(
        [("obj", "sonla_admin_2025", "asset", "2025-07-01", "2026-01-01", "available")],
        "object_id string, source_id string, asset_id string, source_version string, retrieved_at string, status string",
    )
    prior = spark.createDataFrame(
        [("a" * 64, "b" * 64, "c" * 64, "d" * 64, "needs_review", "{}", None, None, None, None)],
        "mention_id string, document_id string, document_version string, evidence_text_hash string, "
        "review_status string, raw_facts_json string, geometry_wkb binary,start_time timestamp, end_time timestamp, time_precision string",
    )
    result = reviewed_frame(prior, docs, admin, inventory, {entry["mention_id"]: entry}, config)
    [row] = result.selectExpr("*", "hour(start_time) as utc_hour").collect()
    assert row.review_status == "accepted" and row.geometry_wkb == b"geometry"
    assert row.utc_hour == 19 and row._evidence_valid
    assert row.end_time is None and row.time_precision == "exact"
