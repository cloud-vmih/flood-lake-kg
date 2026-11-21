"""Behavioral fixtures for Flood Silver contracts and document preparation."""

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pytest
from pydantic import ValidationError

from flashflood_data.pipelines.flood_events.config import (
    EventConfig,
    MentionConfig,
    config_fingerprint,
    load_event_config,
    load_mention_config,
)
from flashflood_data.pipelines.flood_events.document_revision import (
    DocumentRevisionPolicy,
    select_current_document_revisions,
)
from flashflood_data.pipelines.flood_events.models import EVENT_TABLE_KEYS
from flashflood_data.pipelines.flood_events.normalize import (
    encode_document_candidate,
    normalize_source_document,
)
from flashflood_data.pipelines.flood_events.reader import (
    attach_source_provenance,
    read_document_inputs,
)
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.storage.iceberg_schemas import table_schema

ROOT = Path(__file__).resolve().parents[4]


def news(object_id="o1", **changes):
    return dict(
        object_id=object_id,
        source_id="news",
        article_key="article-1",
        content_text="Lũ xảy ra tại Sơn La.\n\nHai hộ bị ảnh hưởng.",
        retrieved_at=datetime(2026, 10, 1, tzinfo=UTC),
        quality_status="passed",
        document_type="news",
        **changes,
    )


def test_repository_configs_and_semantic_fingerprint(tmp_path):
    mentions = load_mention_config(ROOT / "config/pipelines/flood_events/mentions.yaml")
    events = load_event_config(ROOT / "config/pipelines/flood_events/events.yaml")
    assert events.input_table == mentions.mention_table
    assert events.revision_policy == "canonical_payload_only_v1"
    policy = ROOT / mentions.quality_policy_path
    first = config_fingerprint(mentions, policy_path=policy)
    copied = tmp_path / "policy.yaml"
    copied.write_text("# same semantics\n" + policy.read_text())
    assert config_fingerprint(mentions, policy_path=copied) == first
    copied.write_text(policy.read_text().replace("policy_version: v1", "policy_version: v2"))
    assert config_fingerprint(mentions, policy_path=copied) != first
    changed = mentions.model_copy(
        update={"extractor_version": mentions.extractor_version + "-next"}
    )
    assert config_fingerprint(changed, policy_path=policy) != first


def test_gazetteer_identity_invalidates_resolution_changes_but_not_batch_size():
    from flashflood_data.pipelines.flood_events.config import gazetteer_identity

    config = load_mention_config(ROOT / "config/pipelines/flood_events/mentions.yaml")
    first = gazetteer_identity(config)
    for changed in (
        {"admin_source_version": "next-version"},
        {"admin_valid_from": "2026-01-01T00:00:00Z"},
        {"admin_name_fields": ("other_field",)},
        {"event_timezone": "UTC"},
    ):
        assert gazetteer_identity(config.model_copy(update=changed)) != first
    assert (
        gazetteer_identity(config.model_copy(update={"batch_size": config.batch_size + 1})) == first
    )
    review = config.reviewed_locations[0].model_copy(update={"review_id": "next-location-review"})
    assert gazetteer_identity(config.model_copy(update={"reviewed_locations": (review,)})) != first


@pytest.mark.parametrize(
    "changes",
    [
        {"run_id": "r"},
        {"quality_policy_path": "../x.yaml"},
        {"batch_size": 0},
        {"input_tables": []},
        {"extractor_version": "  "},
    ],
)
def test_mention_config_rejects_invalid_inputs(changes):
    config = load_mention_config(ROOT / "config/pipelines/flood_events/mentions.yaml")
    with pytest.raises(ValidationError):
        MentionConfig.model_validate({**config.model_dump(), **changes})


def test_event_thresholds_allow_review_interval():
    config = load_event_config(ROOT / "config/pipelines/flood_events/events.yaml")
    with pytest.raises(ValidationError):
        EventConfig.model_validate({**config.model_dump(), "auto_new_threshold": 0.95})


def test_selects_quality_before_rank_and_is_independent_of_input_order():
    old = news()
    new = {**news("new"), "retrieved_at": datetime(2026, 10, 2, tzinfo=UTC)}
    bad = {
        **news("bad"),
        "quality_status": "rejected",
        "retrieved_at": datetime(2026, 10, 3, tzinfo=UTC),
    }
    first = select_current_document_revisions([old, bad, new], [])
    assert first[0]["object_id"] == "new"
    assert select_current_document_revisions([new, old, bad], []) == first
    assert select_current_document_revisions([news("a"), news("z")], [])[0]["object_id"] == "z"


def test_triage_reject_excluded_warning_review_preserved():
    assert not select_current_document_revisions([{**news(), "triage_status": "reject"}], [])
    assert select_current_document_revisions(
        [{**news(), "triage_status": "review", "quality_status": "warning"}], []
    )


def test_policy_time_order_does_not_rank_revision_strings():
    old = {**news("old"), "source_revision": "v9", "published_at": "2026-10-05T00:00:00Z"}
    new = {**news("new"), "source_revision": "v10", "retrieved_at": "2026-10-06T00:00:00Z"}
    assert select_current_document_revisions([old, new], [])[0]["object_id"] == "old"
    policy = DocumentRevisionPolicy(time_fields=("retrieved_at",))
    assert select_current_document_revisions([old, new], [], policy)[0]["object_id"] == "new"


def test_historical_group_contains_source_identity():
    rows = [{**news(), "source_id": source, "source_record_id": "1"} for source in ("h1", "h2")]
    assert len(select_current_document_revisions([news()], rows)) == 3


def test_conflicting_same_rank_fails():
    with pytest.raises(ValueError, match="conflicting"):
        select_current_document_revisions([news(), {**news(), "content_text": "Khác"}], [])


def test_identity_and_version_stable_on_retry():
    first = normalize_source_document(news())
    second = normalize_source_document(
        {**news(), "ingest_run_id": "retry", "retrieved_at": "2026-10-02T00:00:00Z"}
    )
    assert (first["document_id"], first["document_version"]) == (
        second["document_id"],
        second["document_version"],
    )
    assert first["content_text"] == news()["content_text"]
    assert (
        first["content_text_checksum"] == hashlib.sha256(first["content_text"].encode()).hexdigest()
    )
    assert (
        pa.Table.from_pylist([first], schema=table_schema(("silver", "source_document"))).num_rows
        == 1
    )


@pytest.mark.parametrize(
    "change", [{"source_revision": "new"}, {"content_text": "Cập nhật"}, {"title": "Tiêu đề mới"}]
)
def test_revision_or_payload_change_updates_version_only(change):
    before = normalize_source_document(news())
    after = normalize_source_document({**news(), **change})
    assert before["document_id"] == after["document_id"]
    assert before["document_version"] != after["document_version"]


def test_historical_content_preserves_fields_and_date_without_fabricating_article():
    raw = {
        "object_id": "h1",
        "source_id": "history",
        "source_record_id": "32",
        "original_fields_json": '{"Ngày xảy ra":"tháng 8/2020","STT":32}',
        "source_valid_time": "tháng 8/2020",
        "event_text": None,
        "document_type": "historical",
        "retrieved_at": "2026-10-01T00:00:00Z",
        "quality_status": "warning",
    }
    doc = normalize_source_document(raw)
    assert doc["source_url"] is None and doc["article_key"] is None and doc["published_at"] is None
    assert doc["quality_status"] == "warning"
    assert json.loads(doc["source_fields_json"])["original_fields"]["STT"] == 32
    assert "tháng 8/2020" in doc["content_text"]
    reordered = {**raw, "original_fields_json": '{"STT":32,"Ngày xảy ra":"tháng 8/2020"}'}
    assert normalize_source_document(reordered)["document_version"] == doc["document_version"]


@pytest.mark.parametrize(
    "change,match",
    [
        ({"content_text_checksum": "bad"}, "checksum"),
        ({"article_key": None}, "article_key"),
        ({"content_text": "  "}, "content"),
        ({"retrieved_at": "2026-10-01"}, "timezone"),
    ],
)
def test_invalid_document_not_silently_normalized(change, match):
    with pytest.raises(ValueError, match=match):
        normalize_source_document({**news(), **change})


def test_inventory_enriches_legacy_and_json_udf_preserves_timezone():
    raw = {
        "object_id": "h1",
        "source_record_id": "1",
        "original_fields_json": '{"STT":1}',
        "quality_status": "passed",
    }
    meta = {
        "object_id": "h1",
        "source_id": "history",
        "status": "available",
        "retrieved_at": "2026-10-01T07:00:00+07:00",
        "_object_count": 1,
    }
    assert attach_source_provenance(raw, meta)["source_id"] == "history"
    encoded = encode_document_candidate(
        json.dumps({"_bronze": raw, "_source_object": meta}), document_type="historical"
    )
    result = json.loads(encoded)
    assert result["retrieved_at"] == "2026-10-01T00:00:00+00:00"
    assert result["source_revision"] == "h1"


@pytest.mark.parametrize(
    "meta",
    [
        None,
        {"object_id": "other"},
        {"object_id": "o1", "source_id": "news", "status": "failed"},
        {"object_id": "o1", "source_id": "news", "status": "available", "_object_count": 2},
        {"object_id": "o1", "source_id": "other", "status": "available"},
    ],
)
def test_bad_inventory_provenance_blocks_document(meta):
    with pytest.raises(ValueError):
        attach_source_provenance(news(), meta)


def test_pinned_reader_requires_meta_and_uses_version_as_of():
    class Reader:
        def __init__(self):
            self.calls = []

        def option(self, key, value):
            self.calls.append((key, value))
            return self

        def table(self, name):
            self.calls.append(name)
            return name

    class Spark:
        read = Reader()

    spark = Spark()
    with pytest.raises(ValueError):
        read_document_inputs(
            spark, [PinnedSnapshot("bronze.news_article_raw", 1)], catalog_name="lakehouse"
        )
    assert spark.read.calls == []
    read_document_inputs(
        spark,
        [
            PinnedSnapshot("bronze.historical_event_raw", 11),
            PinnedSnapshot("meta.source_objects", 22),
        ],
        catalog_name="lakehouse",
    )
    assert spark.read.calls == [
        ("versionAsOf", "11"),
        "lakehouse.bronze.historical_event_raw",
        ("versionAsOf", "22"),
        "lakehouse.meta.source_objects",
    ]


def test_all_five_schema_keys_and_evidence_contract():
    assert len(EVENT_TABLE_KEYS) == 5
    for table, keys in EVENT_TABLE_KEYS.items():
        schema = table_schema(("silver", table))
        assert all(not schema.field(key).nullable for key in keys)
    assert "mention_id" in table_schema(("silver", "event_evidence")).names
    assert "chunk_id" not in table_schema(("silver", "event_evidence")).names
    assert table_schema(("silver", "event_basin")).field("affected_area_km2").nullable


def test_legacy_news_field_names_and_numeric_zero_revision():
    raw = news()
    raw["article_text"] = raw.pop("content_text")
    raw["source_revision"] = 0
    doc = normalize_source_document(raw)
    assert "Lũ xảy ra" in doc["content_text"]
    assert doc["source_revision"] == "0"


def test_pipeline_composes_lazy_frames_without_collect(monkeypatch):
    from flashflood_data.pipelines.flood_events import document_revision, normalize, reader

    calls = []

    class Frame:
        def unionByName(self, other):
            calls.append("union")
            return self

        def drop(self, *names):
            calls.append("drop")
            return self

        def collect(self):
            raise AssertionError("Documents must stay in Spark")

    frame = Frame()
    monkeypatch.setattr(
        reader,
        "read_document_inputs",
        lambda *args, **kwargs: {
            "bronze.news_article_raw": frame,
            "bronze.historical_event_raw": frame,
            "meta.source_objects": frame,
        },
    )
    monkeypatch.setattr(reader, "join_source_provenance", lambda *args: frame)

    def normalized(frame, *, document_type):
        calls.append(document_type)
        return frame

    def select(frame, policy):
        calls.append("select")
        return frame

    monkeypatch.setattr(normalize, "normalize_document_frame", normalized)
    monkeypatch.setattr(document_revision, "select_current_document_frame", select)
    assert reader.build_source_document_frame(None, [], catalog_name="lakehouse") is frame
    assert calls == ["news", "historical", "union", "select", "drop"]
