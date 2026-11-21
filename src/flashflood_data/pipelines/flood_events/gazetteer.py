"""Deterministic, ambiguity-preserving administrative resolution."""

import re
import unicodedata

from flashflood_data.pipelines.flood_events.extractors.rules import mention_identity
from flashflood_data.pipelines.flood_events.serialization import geometry_bytes


def normalized_name(text):
    text = unicodedata.normalize("NFD", text.casefold().replace("đ", "d"))
    text = "".join(c for c in text if unicodedata.category(c) != "Mn")
    return " ".join(re.findall(r"\w+", text))


def resolve_place(text, records):
    """Prefer nested names, but retain ambiguity between independent locations."""
    haystack = " " + normalized_name(text or "") + " "
    matches = []
    for record in records:
        for alias in record["aliases"]:
            name = normalized_name(alias)
            if not name:
                continue
            if record.get("admin_level") == "commune" and re.search(
                r"\b(khu vuc|huyen)\b", haystack
            ):
                bare = re.sub(r"^(xa|phuong|thi tran)\s+", "", name)
                if not re.search(
                    r"\b(?:xa|phuong|thi tran)\s+" + re.escape(bare) + r"\b", haystack
                ):
                    continue
            for match in re.finditer(r"(?<!\w)" + re.escape(name) + r"(?!\w)", haystack):
                matches.append((match.start(), match.end(), record))
    if not matches:
        return None, "unresolved"
    specific = [
        (start, end, row)
        for start, end, row in matches
        if not any(
            other_start <= start and end <= other_end and other_end - other_start > end - start
            for other_start, other_end, _ in matches
        )
    ]
    candidates = {r["admin_id"]: r for _, _, r in specific}
    for identity in candidates:
        variants = {
            (geometry_bytes(r["geometry_wkb"]) if r.get("geometry_wkb") else None, r.get("crs"))
            for _, _, r in specific
            if r["admin_id"] == identity
        }
        if len(variants) > 1:
            return None, "ambiguous"
    return (
        (next(iter(candidates.values())), "resolved")
        if len(candidates) == 1
        else (None, "ambiguous")
    )


def resolve_mention(mention, records, snapshot_id):
    result = dict(mention)
    result["admin_id"] = None
    if result.get("geometry_kind") == "admin":
        result.update(geometry_wkb=None, geometry_kind=None, crs=None)
    from flashflood_data.pipelines.flood_events.document_revision import utc_timestamp

    start = utc_timestamp(mention.get("start_time"))
    end = utc_timestamp(mention.get("end_time"))
    eligible = [
        r
        for r in records
        if (
            not r.get("valid_from")
            or (start is not None and start >= utc_timestamp(r["valid_from"]))
        )
        and (
            not r.get("valid_to")
            or (
                start is not None
                and start < utc_timestamp(r["valid_to"])
                and end is not None
                and end <= utc_timestamp(r["valid_to"])
            )
        )
    ]
    record, status = resolve_place(mention.get("place_text"), eligible)
    result["admin_snapshot_id"] = snapshot_id
    if record:
        result["admin_id"] = record["admin_id"]
        if not result.get("geometry_wkb"):
            result.update(
                geometry_wkb=geometry_bytes(record.get("geometry_wkb")),
                geometry_kind="admin" if record.get("geometry_wkb") else None,
                crs=record.get("crs") if record.get("geometry_wkb") else None,
            )
    rules = list(mention.get("quality_rule_ids", []))
    if status != "resolved":
        rules.append("mention_place_ambiguous")
    if mention.get("geometry_kind") == "footprint" and not mention.get("footprint_verified"):
        rules.append("mention_geometry_unverified")
    if mention.get("time_precision") in {"unknown", "month"}:
        rules.append("mention_time_unknown")
    result.update(
        quality_rule_ids=rules,
        quality_status="warning" if rules else "passed",
        review_status="needs_review" if rules else "accepted",
    )
    result["mention_id"] = mention_identity(result)
    return result
