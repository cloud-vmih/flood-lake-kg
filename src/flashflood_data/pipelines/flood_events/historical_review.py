"""Source and place candidates for human adoption review, never publication."""

import json
import re
from datetime import datetime

from flashflood_data.pipelines.flood_events.extractors.rules import normalize_time
from flashflood_data.pipelines.flood_events.gazetteer import normalized_name

_REFORM = datetime.fromisoformat("2025-07-01T00:00:00+07:00")


def attach_source_reviews(records, review, *, workbook_checksum):
    """Bind source review notes to exact workbook bytes, without approving geometry."""
    if (
        review.get("mode") != "source_review_only"
        or review.get("workbook_sha256") != workbook_checksum
    ):
        raise ValueError("source review does not match the workbook checksum")
    sources = review["sources"]
    decisions = {}
    for item in review["records"]:
        key = str(item["source_record_id"])
        if key in decisions:
            raise ValueError("duplicate source review record")
        if not item["source_refs"] or any(ref not in sources for ref in item["source_refs"]):
            raise ValueError("source review has an unknown source reference")
        if item.get("approved_admin_id") is not None:
            raise ValueError("source review cannot approve admin geometry")
        decisions[key] = item
    expected = {str(r["source_record_id"]) for r in records if r["record_kind"] == "event_record"}
    if set(decisions) != expected:
        raise ValueError("source review must cover each event record exactly once")
    return [
        {
            **r,
            "source_review": {
                **decisions[str(r["source_record_id"])],
                "sources": [
                    sources[ref] for ref in decisions[str(r["source_record_id"])]["source_refs"]
                ],
            },
        }
        if r["record_kind"] == "event_record"
        else r
        for r in records
    ]


def review_historical_places(rows, *, historical_admin=(), current_admin=()):
    """Keep all matching candidates and expose missing temporal provenance.

    Admin inputs are metadata dictionaries, without geometry. A name match is
    never an approval of boundaries at the date of an historical event.
    """
    result = []
    for row in rows:
        fields = json.loads(row["original_fields_json"])
        description = (row.get("event_text") or "").strip()
        event_type = str(fields.get("Loại sự kiện") or "").strip()
        place = str(fields.get("Xã/Địa điểm cụ thể") or "").strip()
        district = str(fields.get("Huyện/Khu vực huyện") or "").strip()
        start, end, precision, _ = normalize_time(row.get("source_valid_time") or "")
        record_kind = "event_record" if description or event_type else "non_event_row"
        period = (
            "unknown"
            if start is None or end is None
            else "historical"
            if end <= _REFORM
            else "current"
            if start >= _REFORM
            else "crosses_admin_reform"
        )
        candidates = []
        admins = (
            historical_admin
            if period == "historical"
            else current_admin
            if period == "current"
            else ()
        )
        haystack = " " + normalized_name(place) + " "
        broad_current_place = period == "current" and bool(
            re.search(r"\b(khu vuc|huyen)\b", normalized_name(place))
        )
        level_ambiguous = False
        for admin in admins if record_kind == "event_record" else ():
            name = re.sub(r"^(xa|phuong|thi tran)\s+", "", normalized_name(admin["name"]))
            admin_district = normalized_name(admin.get("district") or "")
            if not name or " " + name + " " not in haystack:
                continue
            if broad_current_place and not re.search(
                r"\b(?:xa|phuong|thi tran)\s+" + re.escape(name) + r"\b", haystack
            ):
                level_ambiguous = True
                continue
            if (
                admin_district
                and district
                and " " + admin_district + " " not in " " + normalized_name(district) + " "
            ):
                continue
            candidates.append(
                {
                    "admin_id": admin["admin_id"],
                    "name": admin["name"],
                    "district": admin.get("district"),
                    "source_id": admin["source_id"],
                    "valid_from": admin.get("valid_from"),
                    "valid_to": admin.get("valid_to"),
                }
            )
        candidates = sorted(
            {c["admin_id"]: c for c in candidates}.values(), key=lambda c: c["admin_id"]
        )
        reasons = []
        if record_kind == "non_event_row":
            reasons.append("non_event_source_row")
        else:
            if level_ambiguous:
                reasons.append("source_place_broader_than_commune")
            if period in {"unknown", "crosses_admin_reform"}:
                reasons.append("event_time_requires_review")
            if not candidates:
                reasons.append("no_commune_name_candidate")
            elif len(candidates) > 1:
                reasons.append("multiple_commune_candidates")
            if any(not c["valid_from"] for c in candidates):
                reasons.append("admin_valid_from_unverified")
            if re.search(
                r"nguy cơ|dự báo|cảnh báo|có thể", description + " " + event_type, re.IGNORECASE
            ):
                reasons.append("observation_vs_forecast_requires_review")
        result.append(
            {
                "source_record_id": row["source_record_id"],
                "record_kind": record_kind,
                "source_date_text": row.get("source_valid_time"),
                "time_precision": precision,
                "admin_period": period,
                "place_text": place,
                "district_text": district,
                "description": description,
                "source_event_type": event_type,
                "source_url": fields.get("Link minh chứng"),
                "candidates": candidates,
                "review_reasons": reasons,
                "status": "source_row_only" if record_kind == "non_event_row" else "needs_review",
                "approved_admin_id": None,
            }
        )
    return result
