"""Flood evidence, conservative consolidation and spatial invariants."""

import pytest
from shapely import to_wkb
from shapely.geometry import Point, box

from flashflood_data.pipelines.flood_events.basin_link import link_event_basins
from flashflood_data.pipelines.flood_events.consolidate import consolidate_scope, match_event
from flashflood_data.pipelines.flood_events.extractors.rules import (
    RuleMentionExtractor,
    normalize_time,
)
from flashflood_data.pipelines.flood_events.gazetteer import resolve_mention, resolve_place
from flashflood_data.pipelines.flood_events.normalize import normalize_source_document
from flashflood_data.pipelines.flood_events.quality import validate_mention


def document(text, key="a"):
    return normalize_source_document(
        {
            "document_type": "news",
            "object_id": key,
            "source_id": "news",
            "article_key": key,
            "content_text": text,
            "quality_status": "passed",
            "retrieved_at": "2026-10-01T00:00:00Z",
        }
    )


def mention(text="Ngày 12/8/2026, lũ quét xảy ra tại xã A, làm 2 người chết.", key="a"):
    doc = document(text, key)
    raw = RuleMentionExtractor().extract(doc)[0]
    return resolve_mention(
        raw,
        [
            {
                "admin_id": "admin-a",
                "aliases": ["xã A"],
                "geometry_wkb": to_wkb(box(0, 0, 2, 1)),
                "crs": "EPSG:4326",
            }
        ],
        11,
    )


def test_extracts_two_events_with_exact_evidence_offsets():
    doc = document("Ngày 12/8/2026, lũ quét xảy ra tại xã A.\nNgày 14/8/2026, lũ xảy ra tại xã B.")
    found = RuleMentionExtractor().extract(doc)
    assert len(found) == 2
    assert found[0]["start_time"] != found[1]["start_time"]
    for item in found:
        assert validate_mention(item, doc) == ()
        assert (
            doc["content_text"][item["evidence_start"] : item["evidence_end"]]
            == item["evidence_text"]
        )
    bad = {**found[0], "evidence_start": -1}
    assert "mention_evidence_valid" in validate_mention(bad, doc)


@pytest.mark.parametrize(
    "text",
    [
        "Dự báo nguy cơ lũ tại Sơn La.",
        "Lũ chưa xảy ra tại Sơn La.",
        "Cảnh báo lũ có thể gây thiệt hại tại Sơn La.",
        "Cảnh báo cấp 1 lũ tại Sơn La.",
        "Dự báo mưa lớn gây lũ tại Sơn La, cảnh báo cấp 1.",
        "Lũ chưa xảy ra tại Sơn La, cảnh báo cấp 1.",
        "Lũ có thể gây thiệt hại tại Sơn La với cảnh báo cấp 1.",
    ],
)
def test_forecast_is_not_an_observed_event(text):
    assert RuleMentionExtractor().extract(document(text)) == []


@pytest.mark.parametrize("warning", [", cảnh báo cấp 1.", " với cảnh báo cấp 1."])
def test_observed_flood_with_trailing_warning_level_is_still_observed(warning):
    doc = document("Ngày 17/7/2026, mưa lớn đã gây lũ tại xã A" + warning)
    found = RuleMentionExtractor().extract(doc)
    assert len(found) == 1 and found[0]["observed"]
    assert validate_mention(found[0], doc) == ()


def test_missing_date_not_replaced_by_publication_and_unqualified_number_not_casualties():
    doc = document("Lũ xảy ra tại xã A, 20 hộ bị ảnh hưởng.")
    doc["published_at"] = "2026-10-01T00:00:00Z"
    row = RuleMentionExtractor().extract(doc)[0]
    assert row["start_time"] is None and row["casualties"] is None


def test_bad_document_checksum_blocks_extraction():
    doc = document("Lũ đã xảy ra tại Sơn La.")
    doc["content_text"] += " changed"
    with pytest.raises(ValueError, match="checksum"):
        RuleMentionExtractor().extract(doc)


def test_place_alias_diacritics_and_ambiguity():
    records = [
        {"admin_id": "a", "aliases": ["Mường La"]},
        {"admin_id": "b", "aliases": ["Mường La"]},
    ]
    assert resolve_place("Muong La", records)[1] == "ambiguous"
    assert resolve_place("Muong La", records[:1])[0]["admin_id"] == "a"
    assert resolve_place("xã ABC", [{"admin_id": "a", "aliases": ["xã A"]}])[1] == "unresolved"


def test_multiple_independent_places_are_not_resolved_to_the_longest_name():
    records = [
        {"admin_id": "a", "aliases": ["xã A"]},
        {"admin_id": "b", "aliases": ["xã Bình Minh"]},
    ]
    assert resolve_place("xã A và xã Bình Minh", records) == (None, "ambiguous")


def test_nested_alias_does_not_override_a_more_specific_name_at_the_same_position():
    records = [
        {"admin_id": "a", "aliases": ["Sông Mã"]},
        {"admin_id": "b", "aliases": ["Thượng Sông Mã"]},
    ]
    assert resolve_place("Thượng Sông Mã", records)[0]["admin_id"] == "b"


def test_same_admin_id_with_conflicting_geometry_remains_ambiguous():
    records = [
        {
            "admin_id": "a",
            "aliases": ["xã A"],
            "geometry_wkb": to_wkb(box(0, 0, 1, 1)),
            "crs": "EPSG:4326",
        },
        {
            "admin_id": "a",
            "aliases": ["xã A"],
            "geometry_wkb": to_wkb(box(1, 0, 2, 1)),
            "crs": "EPSG:4326",
        },
    ]
    assert resolve_place("xã A", records) == (None, "ambiguous")


def test_current_commune_cannot_be_inferred_from_an_old_district_area():
    records = [{"admin_id": "a", "aliases": ["Thuận Châu"], "admin_level": "commune"}]
    assert resolve_place("các suối tại khu vực Thuận Châu", records) == (None, "unresolved")
    assert resolve_place("xã Thuận Châu thuộc khu vực huyện cũ", records)[0]["admin_id"] == "a"


def test_time_precision_and_ranges():
    assert normalize_time("tháng 8/2020")[2] == "month"
    a, b, precision, _ = normalize_time("12-14/8/2026")
    assert precision == "range" and (b - a).days == 3
    assert normalize_time("31/2/2026")[2] == "unknown"


def test_same_event_two_sources_one_event_two_evidence_and_rerun_stable():
    a, b = mention(key="a"), mention(key="b")
    events, evidence, review = consolidate_scope([a, b])
    assert len(events) == 1 and len(evidence) == 2 and not review
    retry, edges, _ = consolidate_scope([b, a], events)
    assert retry[0]["event_revision"] == 1
    assert retry[0]["flood_event_id"] == events[0]["flood_event_id"]
    assert len(edges) == 2


def test_added_evidence_does_not_increment_revision_but_changed_fact_does():
    first, _, _ = consolidate_scope([mention(key="a")])
    second, edges, _ = consolidate_scope([mention(key="a"), mention(key="b")], first)
    assert second[0]["event_revision"] == 1 and len(edges) == 2
    changed = mention("Ngày 12/8/2026, lũ quét xảy ra tại xã A, làm 3 người chết.", "c")
    third, _, _ = consolidate_scope([changed], second)
    assert third[0]["event_revision"] == 2
    assert third[0]["flood_event_id"] == first[0]["flood_event_id"]


def test_conflicting_casualties_not_summed_or_silently_overwritten():
    a = mention()
    b = mention("Ngày 12/8/2026, lũ quét xảy ra tại xã A, làm 3 người chết.", "b")
    events, _, _ = consolidate_scope([a, b])
    assert events[0]["casualties"] is None
    assert events[0]["review_status"] == "needs_review"
    assert "conflict" in events[0]["fact_resolution_json"]


def test_different_days_separate_and_ambiguous_match_needs_review():
    a = mention()
    b = mention("Ngày 22/8/2026, lũ quét xảy ra tại xã A.", "b")
    events, _, _ = consolidate_scope([a, b])
    assert len(events) == 2
    assert match_event({**a, "review_status": "needs_review"}, events).action == "needs_review"
    {**events[0], "flood_event_id": "other"}
    matching = next(e for e in events if e["start_time"] == a["start_time"])
    assert (
        match_event(a, [matching, {**matching, "flood_event_id": "other"}]).action == "needs_review"
    )


def basins():
    return [
        {
            "basin_id": str(i),
            "basin_version": "v1",
            "geometry_wkb": to_wkb(box(i, 0, i + 1, 1)),
            "crs": "EPSG:4326",
        }
        for i in (0, 1)
    ]


def test_point_on_boundary_uses_covers_and_never_invents_area():
    event = {
        "flood_event_id": "e",
        "event_revision": 1,
        "geometry_kind": "point",
        "geometry_wkb": to_wkb(Point(1, 0.5)),
        "crs": "EPSG:4326",
        "footprint_verified": False,
    }
    rows = link_event_basins(event, basins())
    assert len(rows) == 2 and all(r["affected_area_km2"] is None for r in rows)


def test_verified_footprint_area_and_admin_area_null():
    event = {
        "flood_event_id": "e",
        "event_revision": 1,
        "geometry_kind": "footprint",
        "geometry_wkb": to_wkb(box(0, 0, 2, 1)),
        "crs": "EPSG:4326",
        "footprint_verified": True,
    }
    rows = link_event_basins(event, basins())
    assert len(rows) == 2 and all(r["affected_area_km2"] > 0 for r in rows)
    admin = link_event_basins(
        {**event, "geometry_kind": "admin", "footprint_verified": False}, basins()
    )
    assert all(r["affected_area_km2"] is None for r in admin)
    with pytest.raises(ValueError, match="verified"):
        link_event_basins({**event, "footprint_verified": False}, basins())
    overlapping = [basins()[0], {**basins()[0], "basin_id": "overlap"}, basins()[1]]
    with pytest.raises(ValueError, match="overcount"):
        link_event_basins(event, overlapping)


def test_historical_date_is_inside_document_evidence_and_uses_vietnam_timezone():
    doc = normalize_source_document(
        {
            "document_type": "historical",
            "object_id": "h",
            "source_id": "history",
            "source_record_id": "1",
            "event_text": "Lũ quét xảy ra tại xã A.",
            "original_fields_json": '{"STT":1}',
            "source_valid_time": "12/8/2026",
            "retrieved_at": "2026-10-01T00:00:00Z",
            "quality_status": "passed",
        }
    )
    found = RuleMentionExtractor().extract(doc)
    assert len(found) == 1
    row = found[0]
    assert "12/8/2026" in row["evidence_text"]
    assert row["start_time"].isoformat() == "2026-08-11T17:00:00+00:00"
    assert validate_mention(row, doc) == ()


@pytest.mark.parametrize("description", [None, "Không ghi nhận thiệt hại."])
def test_historical_metadata_and_footer_cannot_create_a_flood_mention(description):
    doc = normalize_source_document(
        {
            "document_type": "historical",
            "object_id": "h",
            "source_id": "history",
            "source_record_id": "footer",
            "event_text": description,
            "original_fields_json": '{"STT":"Phạm vi: các sự kiện lũ đã xảy ra", "Ghi chú":"2 người chết"}',
            "source_valid_time": "12/8/2026",
            "retrieved_at": "2026-10-01T00:00:00Z",
            "quality_status": "passed",
        }
    )
    assert RuleMentionExtractor().extract(doc) == []


def test_historical_metadata_does_not_override_observation_or_invent_casualties():
    doc = normalize_source_document(
        {
            "document_type": "historical",
            "object_id": "h",
            "source_id": "history",
            "source_record_id": "1",
            "event_text": "Lũ quét xảy ra tại xã A.",
            "original_fields_json": '{"Ghi chú":"Dự báo nguy cơ lũ; 99 người chết"}',
            "source_valid_time": "12/8/2026",
            "retrieved_at": "2026-10-01T00:00:00Z",
            "quality_status": "passed",
        }
    )
    found = RuleMentionExtractor().extract(doc)
    assert len(found) == 1 and found[0]["casualties"] is None
    assert validate_mention(found[0], doc) == ()


def test_historical_explicit_event_type_is_evidence_even_when_prose_only_describes_damage():
    doc = normalize_source_document(
        {
            "document_type": "historical",
            "object_id": "h",
            "source_id": "history",
            "source_record_id": "1",
            "event_text": "Mưa lớn kéo dài gây ngập úng tại xã A.",
            "original_fields_json": '{"Loại sự kiện":"Mưa lũ/ngập úng"}',
            "source_valid_time": "12/8/2026",
            "retrieved_at": "2026-10-01T00:00:00Z",
            "quality_status": "passed",
        }
    )
    found = RuleMentionExtractor().extract(doc)
    assert len(found) == 1 and found[0]["event_type"] == "flood"
    assert "Mưa lũ/ngập úng" in found[0]["evidence_text"]
    assert validate_mention(found[0], doc) == ()


def test_gazetteer_does_not_apply_new_admin_boundary_to_old_event():
    row = mention()
    record = {"admin_id": "a", "aliases": ["xã A"], "valid_from": "2027-01-01T00:00:00Z"}
    resolved = resolve_mention(row, [record], 11)
    assert resolved["review_status"] == "needs_review"


def test_event_range_crossing_admin_expiry_does_not_use_only_start_date():
    doc = document("Ngày 12-13/8/2026, lũ xảy ra tại xã A.")
    item = RuleMentionExtractor().extract(doc)[0]
    record = {"admin_id": "a", "aliases": ["xã A"], "valid_to": "2026-08-13T00:00:00+07:00"}
    resolved = resolve_mention(item, [record], 11)
    assert resolved["admin_id"] is None and resolved["review_status"] == "needs_review"
    one_day = RuleMentionExtractor().extract(document("Ngày 12/8/2026, lũ xảy ra tại xã A."))[0]
    assert resolve_mention(one_day, [record], 11)["admin_id"] == "a"


def test_historical_source_place_keeps_full_list_and_is_inside_evidence():
    doc = normalize_source_document(
        {
            "document_type": "historical",
            "object_id": "h",
            "source_id": "history",
            "source_record_id": "1",
            "event_text": "Mưa lớn gây lũ và thiệt hại.",
            "original_fields_json": '{"Xã/Địa điểm cụ thể":"xã A và xã Bình Minh"}',
            "source_valid_time": "12/8/2026",
            "retrieved_at": "2026-10-01T00:00:00Z",
            "quality_status": "passed",
        }
    )
    item = RuleMentionExtractor().extract(doc)[0]
    assert item["place_text"] == "xã A và xã Bình Minh"
    assert item["place_text"] in item["evidence_text"]
    resolved = resolve_mention(
        item,
        [{"admin_id": "a", "aliases": ["xã A"]}, {"admin_id": "b", "aliases": ["xã Bình Minh"]}],
        11,
    )
    assert resolved["admin_id"] is None and resolved["review_status"] == "needs_review"


def test_current_raw_admin_name_field_and_level_are_preserved():
    from pathlib import Path

    from flashflood_data.pipelines.flood_events.config import load_mention_config
    from flashflood_data.pipelines.flood_events.mentions import admin_record

    config = load_mention_config(
        Path(__file__).resolve().parents[4] / "config/pipelines/flood_events/mentions.yaml"
    )
    record = admin_record(
        {
            "source_id": "sonla_admin_2025",
            "source_feature_id": "04231",
            "source_fields_json": '{"a03_ten":"Xã Sốp Cộp", "NAME_1":"Sơn La", "NAME_2":"Sốp Cộp"}',
            "geometry_wkb": None,
            "crs": "EPSG:4326",
        },
        config,
    )
    assert record["aliases"] == ["Xã Sốp Cộp"]
    assert record["admin_level"] == "commune"
    assert resolve_place("xã Sốp Cộp", [record])[0]["admin_id"] == "sonla_admin_2025:04231"


def test_structured_point_preserved_when_admin_reference_is_resolved():
    import json

    doc = normalize_source_document(
        {
            "document_type": "historical",
            "object_id": "h",
            "source_id": "history",
            "source_record_id": "1",
            "event_text": "Ngày 12/8/2026, lũ xảy ra tại xã A.",
            "original_fields_json": json.dumps({"longitude": 1.0, "latitude": 0.5}),
            "retrieved_at": "2026-10-01T00:00:00Z",
            "quality_status": "passed",
        }
    )
    raw = RuleMentionExtractor().extract(doc)[0]
    resolved = resolve_mention(
        raw,
        [
            {
                "admin_id": "a",
                "aliases": ["xã A"],
                "geometry_wkb": to_wkb(box(0, 0, 2, 1)),
                "crs": "EPSG:4326",
            }
        ],
        11,
    )
    assert resolved["geometry_kind"] == "point"
    assert resolved["geometry_wkb"] == raw["geometry_wkb"]


def test_cross_month_range_iso_date_and_explicit_damage_units():
    a, b, precision, _ = normalize_time("30/8-2/9/2026")
    assert precision == "range" and (b - a).days == 4
    assert normalize_time("2026-08-12T00:00:00")[2] == "day"
    row = mention("Ngày 12/8/2026, lũ quét xảy ra tại xã A, thiệt hại 1,5 tỷ đồng.")
    assert row["damage_value"] == 1_500_000_000 and row["damage_unit"] == "VND"
    ambiguous = mention("Ngày 12/8/2026, lũ quét xảy ra tại xã A, thiệt hại 20.")
    assert ambiguous["damage_value"] is None and ambiguous["review_status"] == "needs_review"


def test_qualitative_damage_does_not_require_currency():
    row = mention("Ngày 12/8/2026, lũ xảy ra tại xã A, gây thiệt hại về tài sản.")
    assert row["review_status"] == "accepted"
    assert row["damage_value"] is None and row["damage_unit"] is None


def test_later_total_in_same_sentence_keeps_estimate():
    row = mention(
        "Ngày 12/8/2026, lũ xảy ra tại xã A gây thiệt hại nặng nề, "
        "tổng giá trị thiệt hại khoảng 101 tỷ đồng."
    )
    assert row["damage_value"] == 101_000_000_000
    assert row["damage_unit"] == "VND"
    assert "khoảng 101 tỷ đồng" in row["raw_facts_json"]


@pytest.mark.parametrize(
    "amount",
    [
        "ban đầu khoảng 6,5 tỷ đồng",
        "hơn 10 triệu đồng",
        "5-10 tỷ đồng",
        "ước tính 30",
        "1 tỷ đồng đến 2 tỷ đồng",
        "1 tỷ đồng, thiệt hại 2 tỷ đồng",
    ],
)
def test_uncertain_damage_remains_for_review(amount):
    row = mention(f"Ngày 12/8/2026, lũ xảy ra tại xã A, thiệt hại {amount}.")
    assert row["damage_value"] is None
    assert row["review_status"] == "needs_review"
