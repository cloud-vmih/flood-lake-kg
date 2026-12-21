"""Validated Flood Silver configuration following the two-person assignment."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from flashflood_data.shared.quality.policy import load_quality_policy


class FloodConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)
    contract_version: str = Field(min_length=1)
    quality_policy_path: str

    @field_validator("quality_policy_path")
    @classmethod
    def relative_policy_path(cls, value: str) -> str:
        path = PurePosixPath(value)
        if path.is_absolute() or ".." in path.parts or path.suffix != ".yaml":
            raise ValueError("quality policy must be a repository-relative YAML path")
        return value


class ReviewedLocations(BaseModel):
    """Source-checked named references, bound to one immutable document."""

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)
    review_id: str = Field(min_length=1)
    source_id: str = Field(min_length=1)
    object_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    source_record_id: str = Field(min_length=1)
    content_text_checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    source_url: str = Field(pattern=r"^https://[^\s]+$")
    places: tuple[str, ...] = Field(min_length=2)

    @field_validator("places")
    @classmethod
    def distinct_places(cls, value):
        if any(not p.strip() for p in value) or len({p.casefold() for p in value}) != len(value):
            raise ValueError("reviewed places must be non-empty and distinct")
        return value


class MentionConfig(FloodConfig):
    pipeline_id: Literal["flood_event_mentions"]
    input_tables: tuple[Literal["bronze.news_article_raw", "bronze.historical_event_raw"], ...]
    admin_input_table: Literal["bronze.admin_boundary_raw"] = "bronze.admin_boundary_raw"
    admin_source_id: str = Field(default="sonla_admin_2025", min_length=1)
    admin_source_version: str = Field(default="2025-07-01", min_length=1)
    admin_name_fields: tuple[str, ...] = ("a03_ten", "ten_xa", "TEN_XA", "name", "NAME_3")
    admin_valid_from: str = "2025-07-01T00:00:00+07:00"
    document_table: Literal["silver.source_document"]
    mention_table: Literal["silver.flood_event_mention"]
    document_version_policy: Literal["normalized_content_and_source_revision_v1"]
    revision_policy_version: str = Field(min_length=1)
    event_timezone: Literal["Asia/Ho_Chi_Minh", "UTC"] = "Asia/Ho_Chi_Minh"
    extractor_name: Literal["rules"]
    extractor_version: str = Field(min_length=1)
    gazetteer_version: str = Field(min_length=1)
    batch_size: int = Field(gt=0)
    observed_events_only: Literal[True]
    reviewed_locations: tuple[ReviewedLocations, ...] = ()

    @model_validator(mode="after")
    def unique_reviewed_documents(self):
        keys = [(r.source_id, r.object_id, r.source_record_id) for r in self.reviewed_locations]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate reviewed location decision for a document")
        return self

    @field_validator("admin_valid_from")
    @classmethod
    def aware_admin_timestamp(cls, value):
        from flashflood_data.pipelines.flood_events.document_revision import utc_timestamp

        utc_timestamp(value, required=True)
        return value

    @field_validator("admin_name_fields")
    @classmethod
    def unique_name_fields(cls, value):
        if not value or any(not name.strip() for name in value) or len(set(value)) != len(value):
            raise ValueError("admin name fields must be non-empty and unique")
        return value

    @field_validator("input_tables")
    @classmethod
    def unique_inputs(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value or len(value) != len(set(value)):
            raise ValueError("at least one unique Bronze input table is required")
        return value


class EventConfig(FloodConfig):
    pipeline_id: Literal["silver_flood_events"]
    input_table: Literal["silver.flood_event_mention"]
    basin_table: Literal["silver.dim_basin"]
    event_table: Literal["silver.observed_flood_event"]
    evidence_table: Literal["silver.event_evidence"]
    basin_link_table: Literal["silver.event_basin"]
    revision_policy: Literal["canonical_payload_only_v1"]
    match_policy_version: str = Field(min_length=1)
    merge_policy_version: str = Field(min_length=1)
    basin_link_version: str = Field(min_length=1)
    auto_match_threshold: float = Field(ge=0, le=1)
    auto_new_threshold: float = Field(ge=0, le=1)
    footprint_area_crs: Literal["EPSG:6933"]
    point_boundary_policy: Literal["covers"]

    @model_validator(mode="after")
    def ordered_thresholds(self) -> EventConfig:
        if self.auto_new_threshold >= self.auto_match_threshold:
            raise ValueError("auto-new threshold must be below auto-match threshold")
        return self


def gazetteer_identity(config: MentionConfig) -> str:
    """Version the resolution inputs so config edits cannot reuse stale mentions."""
    payload = {
        "version": config.gazetteer_version,
        "source_id": config.admin_source_id,
        "source_version": config.admin_source_version,
        "name_fields": sorted(config.admin_name_fields),
        "valid_from": config.admin_valid_from,
        "event_timezone": config.event_timezone,
        "reviewed_locations": [
            r.model_dump(mode="json")
            for r in sorted(
                config.reviewed_locations,
                key=lambda r: (r.source_id, r.object_id, r.source_record_id),
            )
        ],
    }
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return config.gazetteer_version + "-" + digest


def _load(path: Path, model):
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise TypeError("Flood Silver config must be a mapping")
    return model.model_validate(raw)


def load_mention_config(path: Path) -> MentionConfig:
    return _load(path, MentionConfig)


def load_event_config(path: Path) -> EventConfig:
    return _load(path, EventConfig)


def config_fingerprint(config: FloodConfig, *, policy_path: Path) -> str:
    policy = load_quality_policy(policy_path)
    if policy.layer != "silver":
        raise ValueError("Flood Silver requires a Silver quality policy")
    payload = {"config": config.model_dump(mode="json"), "quality_policy_id": policy.policy_id}
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def flood_config_hash(mentions, events, root: Path, pipeline: str, *, reviews=None) -> str:
    """Event builds also depend on the active mention extraction configuration."""
    from flashflood_data.pipelines.flood_events.normalize import NORMALIZATION_VERSION
    from flashflood_data.shared.flood_review import load_reviews, review_directory

    if reviews is None:
        reviews = load_reviews(review_directory(root))
    values = [
        NORMALIZATION_VERSION,
        json.dumps(reviews, sort_keys=True),
        config_fingerprint(mentions, policy_path=root / mentions.quality_policy_path),
    ]
    if pipeline == "silver_flood_events":
        values.append(config_fingerprint(events, policy_path=root / events.quality_policy_path))
    elif pipeline != "flood_event_mentions":
        raise ValueError("unsupported Flood pipeline")
    return hashlib.sha256(json.dumps(values).encode()).hexdigest()
