import json

import pytest
from pydantic import ValidationError

from flashflood_data.pipelines.flood_events.curation import apply_decision
from flashflood_data.shared.flood_review import Decision, load_reviews, save_decision


def choice(**kwargs):
    return Decision.model_validate(
        {
            "mention_id": "a" * 64,
            "document_id": "b" * 64,
            "document_version": "c" * 64,
            "evidence_text_hash": "d" * 64,
            "reviewer": "Alice",
            "note": "đã kiểm tra bản tin",
            "action": "approve",
            "admin_id": "sonla_admin_2025:ref",
            "event_type": "flash_flood",
            "start_time": "2025-07-27T02:00:00+07:00",
            "end_time": "2025-07-27T04:00:00+07:00",
            **kwargs,
        }
    )


def test_decision_is_bound_to_evidence_and_retries_do_not_duplicate(tmp_path):
    item = choice()
    entry = save_decision(tmp_path, item)
    assert entry == save_decision(tmp_path, item)
    assert len(load_reviews(tmp_path)) == 1
    with pytest.raises(ValueError):
        save_decision(tmp_path, choice(note="other decision"))
    row = {
        k: entry[k] for k in ("mention_id", "document_id", "document_version", "evidence_text_hash")
    }
    row.update(review_status="needs_review", raw_facts_json="{}", observed=True)
    admin = {
        "admin_id": item.admin_id,
        "geometry_wkb": "AA==",
        "aliases": ["Xã A"],
        "crs": "EPSG:4326",
    }
    updated = apply_decision(row, entry, admin)
    assert updated["review_status"] == "accepted" and updated["geometry_kind"] == "admin"
    assert not updated["footprint_verified"] and updated["mention_id"] == row["mention_id"]
    assert json.loads(updated["raw_facts_json"])["review"]["reviewer"] == "Alice"
    with pytest.raises(ValueError):
        apply_decision(dict(row, document_version="x"), entry, admin)
    with pytest.raises(ValidationError):
        choice(end_time="2025-07-26T04:00:00Z")
    with pytest.raises(ValidationError):
        choice(longitude=104)


def test_reject_is_not_event_evidence(tmp_path):
    row = choice().model_dump(
        include={"mention_id", "document_id", "document_version", "evidence_text_hash"}
    )
    entry = save_decision(
        tmp_path, Decision(**row, action="reject", reviewer="User", note="Chỉ dự báo")
    )
    row.update(review_status="needs_review", raw_facts_json="{}")
    assert apply_decision(row, entry, None)["review_status"] == "rejected"


def test_explicit_match_must_be_in_the_same_commune_and_time_window():
    from flashflood_data.pipelines.flood_events.consolidate import match_event

    key = "f" * 64
    decision = choice(merge_into=key).model_dump(mode="json")
    mention = dict(
        decision,
        review_status="accepted",
        time_precision="range",
        raw_facts_json=json.dumps({"review": decision}),
    )
    event = dict(mention, flood_event_id=key)
    assert match_event(mention, [event, dict(event, flood_event_id="g")]).flood_event_id == key
    assert match_event(mention, [dict(event, admin_id="elsewhere")]).action == "needs_review"


def test_late_reviews_wait_for_the_next_publication(tmp_path):
    from flashflood_data.shared.flood_review import review_batch

    first = save_decision(tmp_path, choice())
    batch = review_batch(load_reviews(tmp_path))
    save_decision(tmp_path, choice(mention_id="f" * 64))
    assert load_reviews(tmp_path, batch=batch) == {first["mention_id"]: first}
    assert review_batch(load_reviews(tmp_path)) != batch
    (tmp_path / (first["mention_id"] + ".json")).write_text(json.dumps(dict(first, note="altered")))
    with pytest.raises(ValueError):
        load_reviews(tmp_path, batch=batch)


def test_day_only_means_local_calendar_day_and_rejection_requires_a_reason(tmp_path):
    decision = choice(
        note="", precision="day", start_time="2025-12-31T00:00:00+07:00", end_time=None
    )
    assert decision.end_time.isoformat() == "2026-01-01T00:00:00+07:00"
    assert save_decision(tmp_path, decision) == load_reviews(tmp_path)[decision.mention_id]
    with pytest.raises(ValidationError):
        choice(precision="day", end_time=None)
    with pytest.raises(ValidationError):
        choice(note=" ", action="reject")


def test_known_start_is_a_point_and_does_not_invent_a_duration(tmp_path):
    from flashflood_data.pipelines.flood_events.consolidate import consolidate_scope, match_event

    decision = choice(end_time=None, note="")
    entry = save_decision(tmp_path, decision)
    row = dict(entry, raw_facts_json="{}", review_status="needs_review")
    admin = {
        "admin_id": decision.admin_id,
        "geometry_wkb": "AA==",
        "crs": "EPSG:4326",
        "aliases": ["Xã A"],
    }
    mention = apply_decision(row, entry, admin)
    assert mention["end_time"] is None and mention["time_precision"] == "exact"
    del mention["end_time"]  # Spark omits null JSON fields
    events, evidence, review = consolidate_scope([mention])
    assert len(events) == len(evidence) == 1 and not review
    event = events[0]
    assert event["end_time"] is None
    assert match_event(mention, [event]).action == "auto_match"
    assert (
        match_event(dict(mention, start_time="2025-07-28T02:00:00+07:00"), [event]).action
        == "auto_new"
    )
    window = dict(mention, time_precision="range", end_time="2025-07-27T04:00:00+07:00")
    assert match_event(window, [event]).action == "auto_match"
    assert match_event(mention, [dict(event, end_time=window["end_time"])]).action == "auto_match"
    assert (
        match_event(
            dict(mention, start_time=window["end_time"]), [dict(event, end_time=window["end_time"])]
        ).action
        == "auto_new"
    )
