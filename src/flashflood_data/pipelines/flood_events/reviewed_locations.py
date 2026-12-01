"""Expand source-checked named references without allocating shared totals."""

import json
import re

from flashflood_data.pipelines.flood_events.extractors.rules import mention_identity

_FACTS = ("casualties", "affected_population", "damage_value", "damage_unit", "severity")


def expand_reviewed_locations(document, mentions, reviews):
    if document["document_type"] != "historical":
        return mentions
    matching = [
        r
        for r in reviews
        if (r.source_id, r.object_id, r.source_record_id)
        == (document["source_id"], document["object_id"], document["source_record_id"])
    ]
    if not matching:
        return mentions
    if len(matching) != 1 or len(mentions) != 1:
        raise ValueError("reviewed location decision requires one unique source mention")
    review = matching[0]
    if review.content_text_checksum != document["content_text_checksum"]:
        raise ValueError("reviewed location document checksum changed")
    fields = json.loads(document["source_fields_json"])["original_fields"]
    if fields.get("Link minh chứng") != review.source_url:
        raise ValueError("reviewed location source URL changed")
    original = mentions[0]
    place_text = original.get("place_text") or ""
    for place in review.places:
        if not re.search(r"(?<!\w)" + re.escape(place) + r"(?!\w)", place_text, re.IGNORECASE):
            raise ValueError("reviewed location is not in the source place evidence")
    # A total over multiple places cannot be copied into each child event.
    # Keep the unresolved source mention until fact allocation is reviewed.
    if any(original.get(field) is not None for field in _FACTS):
        return mentions
    result = []
    for place in review.places:
        item = dict(original)
        facts = json.loads(item["raw_facts_json"])
        facts["location_review"] = {
            "review_id": review.review_id,
            "source_url": review.source_url,
            "scope": "named_admin_reference",
            "original_place_text": place_text,
            "reviewed_place": place,
            "shared_totals_allocated": False,
        }
        item.update(
            place_text=place, raw_facts_json=json.dumps(facts, ensure_ascii=False, sort_keys=True)
        )
        item["mention_id"] = mention_identity(item)
        result.append(item)
    return result
