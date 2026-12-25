"""Conservative Vietnamese observed-flood baseline, with exact character evidence."""

from __future__ import annotations

import hashlib
import json
import re
import struct
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

_UTC = timezone.utc  # noqa: UP017 - Spark Python 3.10
_FLOOD = re.compile(r"\b(lũ quét|lũ ống|lũ|ngập lụt)\b", re.IGNORECASE)
_OBSERVED = re.compile(r"\b(xảy ra|đã|gây|cuốn|làm|xuất hiện|tràn về)\b", re.IGNORECASE)
_FORECAST = re.compile(
    r"\b(nguy cơ|dự báo|cảnh báo|có thể|chưa xảy ra|không xảy ra)\b", re.IGNORECASE
)
_WARNING_LEVEL = re.compile(r"(?:với\s+)?cảnh báo\s+cấp\s+[1-5]\b", re.IGNORECASE)
_DATE = re.compile(r"(?<!\d)(\d{1,2})[/.-](\d{1,2})[/.-](\d{4})(?!\d)")
_WRITTEN_DATE = re.compile(
    r"\bngày\s+(\d{1,2})\s+tháng\s+(\d{1,2})\s+năm\s+(\d{4})\b", re.IGNORECASE
)
_PARTIAL_DATE = re.compile(
    r"\b(?:ngày|sáng|chiều|đêm|tối)\s+(\d{1,2})[/-](\d{1,2})(?![\d/-])", re.IGNORECASE
)
_RANGE = re.compile(r"(?<!\d)(\d{1,2})\s*[-–]\s*(\d{1,2})/(\d{1,2})/(\d{4})(?!\d)")
_CROSS_RANGE = re.compile(r"(?<!\d)(\d{1,2})/(\d{1,2})\s*[-–]\s*(\d{1,2})/(\d{1,2})/(\d{4})(?!\d)")
_ISO_DATE = re.compile(r"(?<!\d)(\d{4})-(\d{2})-(\d{2})(?!\d)")
_MONTH = re.compile(r"tháng\s+(\d{1,2})[ /]+(?:năm\s+)?(\d{4})", re.IGNORECASE)
_PLACE = re.compile(r"(?:tại|ở)\s+(.+?)(?=[,;.!?\n]|$)", re.IGNORECASE)


def normalize_time(text, timezone_name="Asia/Ho_Chi_Minh"):
    """Inclusive day/month bounds; never substitute publication date for event date."""
    local_zone = ZoneInfo(timezone_name)
    try:
        match = _CROSS_RANGE.search(text)
        if match:
            d1, m1, d2, m2, year = map(int, match.groups())
            start = datetime(year, m1, d1, tzinfo=local_zone).astimezone(_UTC)
            end = datetime(year, m2, d2, tzinfo=local_zone).astimezone(_UTC) + timedelta(days=1)
            if end <= start:
                return None, None, "unknown", match.group()
            return start, end, "range", match.group()
        match = _RANGE.search(text)
        if match:
            d1, d2, month, year = map(int, match.groups())
            start = datetime(year, month, d1, tzinfo=local_zone).astimezone(_UTC)
            end = datetime(year, month, d2, tzinfo=local_zone).astimezone(_UTC) + timedelta(days=1)
            if end <= start:
                return None, None, "unknown", match.group()
            return start, end, "range", match.group()
        candidates = [
            (tuple(map(int, m.groups())), m.group())
            for p in (_DATE, _WRITTEN_DATE)
            for m in p.finditer(text)
        ]
        candidates += [
            ((int(m[3]), int(m[2]), int(m[1])), m.group()) for m in _ISO_DATE.finditer(text)
        ]
        if candidates and len({value for value, _ in candidates}) == 1:
            (day, month, year), raw = candidates[0]
            start = datetime(year, month, day, tzinfo=local_zone).astimezone(_UTC)
            return start, start + timedelta(days=1), "day", raw
        if len(candidates) > 1:
            return None, None, "unknown", text
        match = _MONTH.search(text)
        if match:
            month, year = map(int, match.groups())
            start = datetime(year, month, 1, tzinfo=local_zone).astimezone(_UTC)
            end = datetime(year + (month == 12), month % 12 + 1, 1, tzinfo=local_zone).astimezone(
                _UTC
            )
            return start, end, "month", match.group()
    except ValueError:
        pass
    partial = list(_PARTIAL_DATE.finditer(text))
    raw = (
        partial[0].group()
        if partial and len({m.groups() for m in partial}) == 1
        else text
        if partial
        else None
    )
    return None, None, "unknown", raw


_NEWS_RANGE = re.compile(
    r"\b(?:từ\s+|hai ngày\s+)(?:(?:ngày|sáng|chiều|đêm|tối)\s+)?"
    r"(\d{1,2})(?:/(\d{1,2}))?\s+(?:đến|tới|và)\s+"
    r"(?:(?:ngày|rạng sáng|sáng|chiều|đêm|tối)\s+)?(\d{1,2})/(\d{1,2})(?![\d/])",
    re.IGNORECASE,
)
_RESPONSE_DATE = re.compile(
    r"\b(?:sau mưa lũ|khắc phục hậu quả|cập nhật đến|ban hành công điện|năm ngoái|năm trước)\b",
    re.IGNORECASE,
)


def news_time(text, published_at, timezone_name):
    from flashflood_data.pipelines.flood_events.document_revision import utc_timestamp

    original = normalize_time(text, timezone_name)
    if original[2] != "unknown" or not published_at or _RESPONSE_DATE.search(text):
        return original
    if re.search(r"\b(?:19|20)\d{2}\b", text):
        return original
    period = _NEWS_RANGE.search(text)
    match = period or _PARTIAL_DATE.search(text)
    if not match:
        return original
    if not period and re.search(
        r"\b(?:từ|đến|tới|trước|sau)\s*$", text[: match.start()], re.IGNORECASE
    ):
        return original
    remaining = text[: match.start()] + " " + text[match.end() :]
    if re.search(r"\b\d{1,2}/\d{1,2}\b", remaining):
        return original
    if period:
        first, month, last, last_month = period.groups()
        month = month or last_month
    else:
        first, month = match.groups()
        last, last_month = first, month
    zone = ZoneInfo(timezone_name)
    publication = utc_timestamp(published_at).astimezone(zone).date()
    # Only complete a recent, explicit day/month. Never use retrieval time.
    year = publication.year
    if publication.month == 1 and int(last_month) == 12:
        year -= 1
    try:
        end = datetime(year, int(last_month), int(last), tzinfo=zone)
        start_year = year - (int(month) == 12 and int(last_month) == 1)
        start = datetime(start_year, int(month), int(first), tzinfo=zone)
    except ValueError:
        return original
    if start > end or end.date() > publication or (publication - start.date()).days > 31:
        return original
    return (
        start.astimezone(_UTC),
        (end + timedelta(days=1)).astimezone(_UTC),
        "range" if period else "day",
        match.group(),
    )


def _number(text, pattern):
    values = {int(m.group(1)) for m in re.finditer(r"(?<![\d.,-])" + pattern, text, re.IGNORECASE)}
    return next(iter(values)) if len(values) == 1 else None


_DAMAGE_AMOUNT = re.compile(
    r"\bthiệt hại\s+(?:(?:ước tính|ước|khoảng|ước khoảng|ước tính khoảng|là)\s+)?"
    r"(\d+(?:,\d+)?)\s*(nghìn|triệu|tỷ)\s*(?:đồng|VND)\b",
    re.IGNORECASE,
)
_DAMAGE_UNCERTAIN = re.compile(
    r"\bthiệt hại\s+(?:ban đầu|sơ bộ|hơn|trên|dưới|gần|từ|ít nhất|"
    r"(?:(?:ước tính|ước|khoảng|là)\s+)*\d)",
    re.IGNORECASE,
)


def normalize_damage(text):
    description = re.search(r"\bthiệt hại\b", text, re.IGNORECASE)
    if not description:
        return None, None, False, None
    raw = text[description.start() :].strip()
    amounts = list(_DAMAGE_AMOUNT.finditer(text))
    # Do not turn preliminary figures, bounds, or conflicting totals into one fact.
    unmatched = _DAMAGE_AMOUNT.sub("", text)
    unparsed_number = re.search(r"\bthiệt hại\b[^,;.!?\n]*\d", unmatched, re.IGNORECASE)
    if len(amounts) > 1 or _DAMAGE_UNCERTAIN.search(unmatched) or unparsed_number:
        return None, None, True, raw
    if not amounts:
        return None, None, False, raw
    amount = amounts[0]
    if re.match(r"\s*(?:đến|tới|[-–])\s*\d", text[amount.end() :], re.IGNORECASE):
        return None, None, True, raw
    value = (
        float(amount.group(1).replace(",", "."))
        * {"nghìn": 1e3, "triệu": 1e6, "tỷ": 1e9}[amount.group(2).lower()]
    )
    return value, "VND", False, amount.group()


def mention_identity(mention):
    excluded = {"mention_id", "quality_status", "quality_rule_ids", "review_status"}
    # JSON serialization also canonicalizes datetime values produced by the rule adapter.
    from flashflood_data.pipelines.flood_events.serialization import dumps

    return hashlib.sha256(
        dumps(
            {k: v for k, v in mention.items() if k not in excluded and not k.startswith("_")}
        ).encode()
    ).hexdigest()


def _forecast_only(text):
    """A trailing warning level does not negate an explicit observed flood."""
    flood = _FLOOD.search(text)
    if flood:
        text = _WARNING_LEVEL.sub(
            lambda match: (
                ""
                if flood.start() < match.start() and _OBSERVED.search(text[: match.start()])
                else match.group()
            ),
            text,
        )
    return bool(_FORECAST.search(text))


def news_spans(text):
    return re.finditer(r".+?(?:(?<=[.!?])(?=\s|$)|[;\n]+|$)", text, re.DOTALL)


def is_observed_news_excerpt(text):
    from flashflood_data.news.screening import hypothetical

    return bool(
        _FLOOD.search(text)
        and _OBSERVED.search(text)
        and not _forecast_only(text)
        and not hypothetical(text)
    )


class RuleMentionExtractor:
    name = "rules"

    def __init__(
        self,
        version="rules-v8",
        gazetteer_version="v2",
        timezone_name="Asia/Ho_Chi_Minh",
        reviewed_locations=(),
    ):
        self.timezone_name = timezone_name
        self.version = version
        self.gazetteer_version = gazetteer_version
        self.reviewed_locations = reviewed_locations

    def extract(self, document):
        text = document["content_text"]
        if hashlib.sha256(text.encode()).hexdigest() != document["content_text_checksum"]:
            raise ValueError("document checksum mismatch")
        historical = document["document_type"] == "historical"
        structured = json.loads(document.get("source_fields_json") or "{}")
        original = structured.get("original_fields", {})
        source_event_type = original.get("Loại sự kiện") if historical else None
        source_event_type = source_event_type if isinstance(source_event_type, str) else ""
        # Historical normalization appends one JSON line for source fields/time.
        # Preserve it in the evidence span, but never infer observations/facts
        # from arbitrary metadata, column names, footer text or reviewer notes.
        historical_prose = text.rpartition("\n")[0].strip() if historical else None
        spans = re.finditer(r"[\s\S]+", text) if historical else news_spans(text)
        mentions = []
        for span in spans:
            evidence = span.group().strip()
            observation = historical_prose if historical else evidence
            flood = _FLOOD.search(observation) or _FLOOD.search(source_event_type)
            if not flood:
                continue
            if historical and (_forecast_only(observation) or _forecast_only(source_event_type)):
                continue
            if not historical and not is_observed_news_excerpt(evidence):
                continue
            start = span.start() + len(span.group()) - len(span.group().lstrip())
            end = start + len(evidence)
            if historical:
                time_text = str(structured.get("source_valid_time") or observation)
                timing = normalize_time(time_text, self.timezone_name)
            else:
                timing = news_time(evidence, document.get("published_at"), self.timezone_name)
            date_start, date_end, precision, raw_date = timing
            places = list(_PLACE.finditer(observation))
            place = places[0].group(1).strip() if len(places) == 1 else None
            if not historical and re.search(r"\b(?:xã|phường)\s+", observation, re.IGNORECASE):
                # Keep all commune references, including those after a village and a comma.
                place = observation
            if historical:
                source_place = original.get("Xã/Địa điểm cụ thể")
                if isinstance(source_place, str) and source_place.strip():
                    # Keep the whole source field, including multiple places;
                    # the gazetteer must not pick a convenient single commune.
                    place = source_place.strip()
            damage, damage_unit, damage_ambiguous, damage_raw = normalize_damage(observation)
            mention = {
                "document_id": document["document_id"],
                "document_version": document["document_version"],
                "source_record_id": document.get("source_record_id"),
                "evidence_start": start,
                "evidence_end": end,
                "evidence_text_hash": hashlib.sha256(evidence.encode()).hexdigest(),
                "evidence_text": evidence,
                "event_type": {"lũ quét": "flash_flood", "lũ ống": "flash_flood"}.get(
                    flood.group().lower(), "flood"
                ),
                "observed": True,
                "start_time": date_start,
                "end_time": date_end,
                "time_precision": precision,
                "time_text": raw_date,
                "place_text": place,
                "admin_id": None,
                "admin_snapshot_id": None,
                "geometry_wkb": None,
                "geometry_kind": None,
                "crs": None,
                "footprint_verified": False,
                "severity": None,
                "casualties": _number(observation, r"(\d+)\s+người\s+(?:chết|thiệt mạng|tử vong)"),
                "affected_population": _number(observation, r"(\d+)\s+người\s+(?:bị\s+)?ảnh hưởng"),
                "damage_value": damage,
                "damage_unit": damage_unit,
                "raw_facts_json": json.dumps(
                    {
                        "source_fields": structured,
                        "year_from_publication": bool(
                            not historical
                            and date_start
                            and raw_date
                            and not re.search(r"\b\d{4}\b", raw_date)
                        ),
                        "time_timezone": self.timezone_name,
                        "damage_raw": damage_raw,
                        "damage_ambiguous": damage_ambiguous,
                        "casualties_kind": "deaths",
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                ),
                "extractor_name": self.name,
                "extractor_version": self.version,
                "gazetteer_version": self.gazetteer_version,
                "confidence": 0.8,
                "review_status": "needs_review",
                "quality_status": "warning",
                "quality_rule_ids": ["mention_units_ambiguous"] if damage_ambiguous else [],
            }
            if (
                historical
                and original.get("geometry_wkb_base64")
                and original.get("geometry_kind") in {"footprint", "point"}
            ):
                from flashflood_data.pipelines.flood_events.serialization import geometry_bytes

                mention.update(
                    geometry_wkb=geometry_bytes(original["geometry_wkb_base64"]),
                    geometry_kind=original["geometry_kind"],
                    crs=original.get("geometry_crs", "EPSG:4326"),
                    footprint_verified=original.get("footprint_verified") is True,
                )
            elif (
                historical
                and isinstance(original.get("longitude"), (float, int))
                and isinstance(original.get("latitude"), (float, int))
            ):
                lon, lat = original["longitude"], original["latitude"]
                if -180 <= lon <= 180 and -90 <= lat <= 90:
                    mention.update(
                        geometry_wkb=struct.pack("<BIdd", 1, 1, lon, lat),
                        geometry_kind="point",
                        crs="EPSG:4326",
                    )
            mention["mention_id"] = mention_identity(mention)
            mentions.append(mention)
        from flashflood_data.pipelines.flood_events.reviewed_locations import (
            expand_reviewed_locations,
        )

        return expand_reviewed_locations(document, mentions, self.reviewed_locations)
