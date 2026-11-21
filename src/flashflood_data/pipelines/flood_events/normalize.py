"""Source document normalization executed per row inside Spark workers."""

from __future__ import annotations

import hashlib
import json
import unicodedata
from collections.abc import Mapping
from typing import Any

from flashflood_data.pipelines.flood_events.document_revision import (
    eligible,
    identity_text,
    revision_group,
    utc_timestamp,
)

NORMALIZATION_VERSION = "document-v1"


def canonical_json(value: object) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def digest(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def normalize_text(value: str) -> str:
    return unicodedata.normalize("NFC", value.replace("\r\n", "\n").replace("\r", "\n")).strip()


def normalize_source_document(
    selected: Mapping[str, object],
    *,
    normalization_version: str = NORMALIZATION_VERSION,
) -> dict[str, object]:
    kind, source_id, identity = revision_group(selected)
    if not eligible(selected):
        raise ValueError("document source is not quality/triage eligible")
    if not normalization_version.strip():
        raise ValueError("normalization_version is required")
    object_id = identity_text(selected, "object_id")
    revision = selected.get("source_revision")
    revision = object_id if revision is None else revision
    if not isinstance(revision, (str, int)) or isinstance(revision, bool):
        raise TypeError("source_revision must be text or integer")
    revision = str(revision).strip()
    if not revision:
        raise ValueError("source_revision must not be empty")
    fields = None
    if kind == "historical":
        raw_fields = selected.get("original_fields_json")
        original = json.loads(raw_fields) if isinstance(raw_fields, str) else raw_fields
        if not isinstance(original, dict):
            raise ValueError("historical original_fields_json must be a JSON object")
        fields = canonical_json(
            {"original_fields": original, "source_valid_time": selected.get("source_valid_time")}
        )
        text = selected.get("event_text")
        text = (text.strip() + "\n" if isinstance(text, str) and text.strip() else "") + fields
    else:
        text = selected.get("content_text", selected.get("article_text"))
        if not isinstance(text, str) or not text.strip():
            raise ValueError("news content_text must not be empty")
        expected = selected.get("content_text_checksum", selected.get("text_checksum"))
        if expected is not None and expected != hashlib.sha256(text.encode("utf-8")).hexdigest():
            raise ValueError("source document content checksum mismatch")
    text = normalize_text(text)
    title = selected.get("title")
    if title is not None and not isinstance(title, str):
        raise TypeError("title must be text")
    title = normalize_text(title) if title else None
    payload = {"title": title, "content_text": text, "source_fields_json": fields}
    source_url = (
        (selected.get("canonical_url") or selected.get("final_url")) if kind == "news" else None
    )
    return {
        "document_id": digest([kind, source_id, identity]),
        "document_version": digest([payload, revision, normalization_version]),
        "document_type": kind,
        "source_id": source_id,
        "source_record_id": identity if kind == "historical" else None,
        "article_key": identity if kind == "news" else None,
        "object_id": object_id,
        "source_revision": revision,
        **payload,
        "content_text_checksum": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "source_url": source_url,
        "published_at": utc_timestamp(selected.get("published_at")),
        "retrieved_at": utc_timestamp(selected.get("retrieved_at"), required=True),
        "is_current": True,
        "normalization_version": normalization_version,
        "quality_status": selected["quality_status"],
    }


def encode_document_candidate(payload: str, *, document_type: str) -> str:
    """Explicit-offset JSON avoids Spark Row's timezone-naive Python timestamps."""
    values = json.loads(payload)
    if "_bronze" in values:
        from flashflood_data.pipelines.flood_events.reader import attach_source_provenance

        values = attach_source_provenance(values["_bronze"], values["_source_object"])
    values["document_type"] = document_type
    document = normalize_source_document(values)
    for name in ("published_at", "retrieved_at"):
        if document[name] is not None:
            document[name] = document[name].isoformat()
    for name in ("provider_issued_at", "published_at", "retrieved_at"):
        value = utc_timestamp(values.get(name))
        document["_" + name] = value.isoformat() if value else None
    document["_triage_status"] = values.get("triage_status")
    return canonical_json(document)


def normalize_document_frame(frame: Any, *, document_type: str):
    from pyspark.sql import functions as F

    if document_type not in {"news", "historical"}:
        raise ValueError("unsupported document_type")
    schema = """document_id STRING, document_version STRING, document_type STRING,
        source_id STRING, source_record_id STRING, article_key STRING, object_id STRING,
        source_revision STRING, title STRING, content_text STRING, content_text_checksum STRING,
        source_fields_json STRING, source_url STRING, published_at TIMESTAMP,
        retrieved_at TIMESTAMP, is_current BOOLEAN, normalization_version STRING,
        quality_status STRING, _provider_issued_at TIMESTAMP, _published_at TIMESTAMP,
        _retrieved_at TIMESTAMP, _triage_status STRING"""
    nested = "_bronze" in frame.columns
    prefix = "_bronze." if nested else ""
    valid = frame.filter(F.col(prefix + "quality_status").isin("passed", "warning"))
    columns = frame.schema["_bronze"].dataType.names if nested else frame.columns
    if document_type == "news" and "triage_status" in columns:
        valid = valid.filter(F.coalesce(F.col(prefix + "triage_status"), F.lit("keep")) != "reject")
    encoder = F.udf(
        lambda payload: encode_document_candidate(payload, document_type=document_type), "string"
    )
    raw_json = F.to_json(
        F.struct("*"),
        options={"timeZone": "UTC", "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"},
    )
    return valid.select(
        F.from_json(encoder(raw_json), schema, options={"timeZone": "UTC"}).alias("document")
    ).select("document.*")
