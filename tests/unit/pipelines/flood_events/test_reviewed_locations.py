"""Reviewed locations preserve evidence and never duplicate aggregated facts."""

import json

import pytest

from flashflood_data.pipelines.flood_events.config import ReviewedLocations
from flashflood_data.pipelines.flood_events.extractors.rules import RuleMentionExtractor
from flashflood_data.pipelines.flood_events.normalize import normalize_source_document
from flashflood_data.pipelines.flood_events.quality import validate_mention

URL = "https://example.org/flood"


def document(description="Lũ quét xảy ra tại hai xã."):
    return normalize_source_document(
        {
            "document_type": "historical",
            "source_id": "history",
            "object_id": "a" * 64,
            "source_record_id": "25",
            "event_text": description,
            "original_fields_json": json.dumps(
                {
                    "Xã/Địa điểm cụ thể": "xã A; xã Bình Minh và các vùng lân cận",
                    "Link minh chứng": URL,
                }
            ),
            "source_valid_time": "26-27/7/2025",
            "quality_status": "passed",
            "retrieved_at": "2026-11-15T00:00:00Z",
        }
    )


def decision(doc, **updates):
    return ReviewedLocations.model_validate(
        {
            "review_id": "review-25-v1",
            "source_id": "history",
            "object_id": "a" * 64,
            "source_record_id": "25",
            "content_text_checksum": doc["content_text_checksum"],
            "source_url": URL,
            "places": ["xã A", "xã Bình Minh"],
            **updates,
        }
    )


def test_review_expands_two_named_references_with_the_same_exact_source_span():
    doc = document()
    extractor = RuleMentionExtractor(reviewed_locations=(decision(doc),))
    found = extractor.extract(doc)
    assert [r["place_text"] for r in found] == ["xã A", "xã Bình Minh"]
    assert len({r["mention_id"] for r in found}) == 2
    assert found[0]["evidence_text_hash"] == found[1]["evidence_text_hash"]
    assert all(validate_mention(r, doc) == () for r in found)
    assert all(r["casualties"] is None and r["damage_value"] is None for r in found)
    assert all(
        json.loads(r["raw_facts_json"])["location_review"]["shared_totals_allocated"] is False
        for r in found
    )
    assert extractor.extract(doc) == found


@pytest.mark.parametrize(
    "updates",
    [
        {"content_text_checksum": "b" * 64},
        {"source_url": "https://example.org/other"},
        {"places": ["xã A", "xã Không Có"]},
    ],
)
def test_invalid_review_binding_blocks_extraction(updates):
    doc = document()
    with pytest.raises(ValueError, match="checksum|URL|evidence"):
        RuleMentionExtractor(reviewed_locations=(decision(doc, **updates),)).extract(doc)


def test_another_raw_revision_is_not_given_the_old_review_decision():
    doc = document()
    found = RuleMentionExtractor(reviewed_locations=(decision(doc, object_id="b" * 64),)).extract(
        doc
    )
    assert len(found) == 1 and "Bình Minh" in found[0]["place_text"]


def test_aggregated_death_count_is_not_copied_into_two_places():
    doc = document("Lũ xảy ra tại hai xã, làm 3 người chết.")
    found = RuleMentionExtractor(reviewed_locations=(decision(doc),)).extract(doc)
    assert len(found) == 1 and found[0]["casualties"] == 3
    assert found[0]["place_text"] == "xã A; xã Bình Minh và các vùng lân cận"
