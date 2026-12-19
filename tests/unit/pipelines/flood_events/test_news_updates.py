import hashlib
import json
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.flood_events.consolidate import consolidate_scope
from flashflood_data.pipelines.flood_events.extractors.rules import RuleMentionExtractor, news_time
from flashflood_data.pipelines.flood_events.gazetteer import resolve_mention
from flashflood_data.pipelines.flood_events.mentions import admin_record
from flashflood_data.pipelines.flood_events.quality import validate_mention


def extract(text, day=19):
    doc = {
        "document_id": str(day),
        "document_version": 1,
        "document_type": "news",
        "published_at": f"2026-07-{day:02d}T02:00:00Z" if day else None,
        "content_text": text,
        "content_text_checksum": hashlib.sha256(text.encode()).hexdigest(),
    }
    records = [{"admin_id": "nc", "aliases": ["xã Ngọc Chiến"]}]
    mentions = RuleMentionExtractor().extract(doc)
    assert all(not validate_mention(m, doc) for m in mentions)
    return [resolve_mention(m, records, 1) for m in mentions]


@pytest.mark.parametrize(
    ("text", "day"),
    [
        ("Đêm qua", "2026-12-30"),
        ("Rạng sáng nay", "2026-12-31"),
        ("Hôm qua và sáng nay", None),
        ("Cập nhật đến sáng nay", None),
        ("Đêm qua và ngày 2/1", None),
    ],
)
def test_relative_time_uses_publisher_local_day(text, day):
    start, _, _, _ = news_time(text, "2026-12-31T18:00:00Z", "Asia/Ho_Chi_Minh")
    assert (start.date().isoformat() if start else None) == day
    assert news_time(text, None, "Asia/Ho_Chi_Minh")[0] is None


def test_context_requires_same_paragraph_and_no_new_location():
    intro = "Ngày 16/7, lũ xảy ra tại xã Ngọc Chiến."
    detail = "Mưa lũ làm 3 ngôi nhà bị hư hại tại bản Kẻ, 2 người mất tích, 1 người bị thương."
    first, second = extract(intro + " " + detail)
    assert first["start_time"] == second["start_time"]
    assert second["review_status"] == "accepted"
    facts = json.loads(second["raw_facts_json"])
    assert facts["local_places"] == ["bản Kẻ"]
    assert (facts["missing"], facts["injured"], facts["damaged_houses"]) == (2, 1, 3)
    assert extract(intro + "\n" + detail)[1]["review_status"] == "needs_review"
    assert extract(intro + " Mưa lũ làm hỏng cầu tại xã khác.")[1]["start_time"] is None
    assert extract("Sáng nay, nếu mưa lũ xảy ra tại xã Ngọc Chiến sẽ gây ngập.") == []


def test_former_names_require_validity_and_whole_commune_merger():
    def admin(former):
        return admin_record(
            {
                "source_id": "sonla",
                "source_feature_id": "a",
                "geometry_wkb": None,
                "crs": None,
                "source_fields_json": json.dumps(
                    {"a03_ten": "Phường Chiềng An", "a05_truocsn": former}
                ),
            },
            SimpleNamespace(
                admin_name_fields=["a03_ten"], admin_valid_from="2025-07-01T00:00:00+07:00"
            ),
        )

    current = admin("Xã Chiềng Xôm, Phường Chiềng An")
    item = extract("Ngày 16/7/2026, lũ xảy ra tại xã Chiềng Xôm.")[0]
    assert resolve_mention(item, [current], 1)["admin_id"] == "sonla:a"
    assert resolve_mention(item, [admin("một phần xã Chiềng Xôm")], 1)["admin_id"] is None
    older = extract("Ngày 16/7/2024, lũ xảy ra tại xã Chiềng Xôm.")[0]
    assert resolve_mention(older, [current], 1)["admin_id"] is None


def test_later_total_uses_flood_date_not_report_date_and_retains_evidence():
    a = extract("Ngày 16/7, lũ xảy ra tại xã Ngọc Chiến gây thiệt hại 20 tỷ đồng.", 16)[0]
    b = extract("Trận lũ ngày 16/7 tại xã Ngọc Chiến gây thiệt hại tăng lên 50 tỷ đồng.", 17)[0]
    c = extract("Ngày 19/7, tổng thiệt hại 100 tỷ đồng do trận lũ ngày 16/7 tại xã Ngọc Chiến.")[0]
    first, _, _ = consolidate_scope([a])
    events, edges, review = consolidate_scope([c, b, a, b], first)
    assert len(events) == 1 and len(edges) == 3 and not review
    event = events[0]
    assert event["flood_event_id"] == first[0]["flood_event_id"]
    assert event["event_revision"] == 2 and event["damage_value"] == 100e9
    assert event["review_status"] == "accepted"
    assert json.loads(event["fact_resolution_json"])["damage_value"]["status"] == "updated_total"
    assert consolidate_scope([a, b, c], events)[0] == events


@pytest.mark.parametrize(("day", "amount"), [(16, 50), (19, 10), (None, 50)])
def test_unclear_update_stays_in_review(day, amount):
    a = extract("Ngày 16/7/2026, lũ xảy ra tại xã Ngọc Chiến gây thiệt hại 20 tỷ đồng.", 16)[0]
    b = extract(
        f"Ngày 16/7/2026, lũ xảy ra tại xã Ngọc Chiến, tổng thiệt hại {amount} tỷ đồng.", day
    )[0]
    event = consolidate_scope([a, b])[0][0]
    assert event["damage_value"] is None and event["review_status"] == "needs_review"


def test_short_reports_do_not_split_previous_interval():
    initial = extract("Từ ngày 16/7 đến ngày 18/7, lũ xảy ra tại xã Ngọc Chiến.")
    previous = consolidate_scope(initial)[0]
    reports = [extract(f"Ngày {day}/7, lũ xảy ra tại xã Ngọc Chiến.")[0] for day in (16, 18)]
    events, edges, _ = consolidate_scope(reports, previous)
    assert len(events) == 1 and len(edges) == 2
    assert events[0]["flood_event_id"] == previous[0]["flood_event_id"]


def test_report_date_without_flood_date_is_not_a_new_event():
    report = extract(
        "Ngày 19/7/2026, báo cáo tổng thiệt hại 50 tỷ đồng sau trận lũ tại xã Ngọc Chiến."
    )[0]
    assert report["review_status"] == "needs_review"
    assert report["start_time"] is None
