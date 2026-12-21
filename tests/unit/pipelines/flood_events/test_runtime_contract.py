"""Application identity, audit manifest integrity and shared DQ policy tests."""

from dataclasses import asdict
from pathlib import Path

import pytest

from flashflood_data.pipelines.flood_events.quality import domain_quality_plan
from flashflood_data.pipelines.flood_events.runtime import application_request, validate_result
from flashflood_data.pipelines.flood_events.spark_job import parse_arguments
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import PublishedSnapshot, SparkApplicationResult

ROOT = Path(__file__).resolve().parents[4]


def plan():
    return {
        "pipeline": "flood_event_mentions",
        "action": "repair",
        "pipeline_run_id": "flood-" + "a" * 64,
        "build_signature": "a" * 64,
        "config_hash": "b" * 64,
        "snapshots": [
            {"table": "bronze.historical_event_raw", "snapshot_id": 11},
            {"table": "meta.source_objects", "snapshot_id": 12},
            {"table": "bronze.admin_boundary_raw", "snapshot_id": 13},
        ],
    }


def test_request_roundtrip_and_retry_uses_same_logical_run():
    first = application_request(plan(), "attempt-a")
    retry = application_request(plan(), "attempt-b")
    assert first.pipeline_run_id == retry.pipeline_run_id
    assert first.build_signature == retry.build_signature
    assert first.application_id != retry.application_id
    assert parse_arguments(first) == {"config_hash": "b" * 64}
    assert type(first).from_json(first.to_json()) == first


def test_valid_result_and_manifest_required_outputs():
    request = application_request(plan(), "a")
    outputs = (
        PublishedSnapshot("silver.source_document", 1, 2, 1),
        PublishedSnapshot("silver.flood_event_mention", 2, 2, 1),
    )
    result = SparkApplicationResult(
        request.application_id, "succeeded", request.output_manifest_uri, outputs
    )
    manifest = {
        "application_id": request.application_id,
        "pipeline_run_id": request.pipeline_run_id,
        "build_signature": request.build_signature,
        "outputs": [asdict(o) for o in outputs],
        "quality_rows": [{"rule_id": "x"}],
    }
    validate_result(request, result, manifest)
    for field, value in [("application_id", "wrong"), ("outputs", []), ("quality_rows", [])]:
        with pytest.raises(ValueError):
            validate_result(request, result, {**manifest, field: value})


def test_each_domain_uses_shared_policy_and_expected_severities():
    policy = load_quality_policy(ROOT / "config/quality/silver_flood_events.yaml")
    for name in ("flood_event_mention", "observed_flood_event", "event_basin"):
        compiled = domain_quality_plan(policy, name)
        assert compiled.rules
    assert domain_quality_plan(policy, "flood_event_mention").reject_rules
    assert domain_quality_plan(policy, "observed_flood_event").fatal_rules


def test_run_rejects_wrong_pipeline_before_connecting_spark():
    request = application_request(plan(), "a")
    from dataclasses import replace

    from flashflood_data.pipelines.flood_events.spark_job import run

    result = run(replace(request, pipeline="other"))
    assert result.status == "failed"


def test_normalizer_version_participates_in_build_identity(monkeypatch):
    from flashflood_data.pipelines.flood_events import normalize
    from flashflood_data.pipelines.flood_events.config import (
        flood_config_hash,
        load_event_config,
        load_mention_config,
    )

    mentions = load_mention_config(ROOT / "config/pipelines/flood_events/mentions.yaml")
    events = load_event_config(ROOT / "config/pipelines/flood_events/events.yaml")
    first = flood_config_hash(mentions, events, ROOT, "flood_event_mentions")
    monkeypatch.setattr(normalize, "NORMALIZATION_VERSION", "document-v2")
    assert flood_config_hash(mentions, events, ROOT, "flood_event_mentions") != first


def test_project_review_catalog_is_carried_to_spark_without_sql_identifiers_injection():
    from dataclasses import replace

    scoped = {**plan(), "catalog_name": "flood_event_review_example"}
    request = application_request(scoped, "review")
    assert parse_arguments(request)["catalog_name"] == "flood_event_review_example"
    with pytest.raises(ValueError):
        parse_arguments(
            replace(request, arguments=("config_hash=" + "b" * 64, "catalog_name=bad;DROP TABLE x"))
        )


def test_review_batch_reaches_spark_without_reading_later_decisions():
    batch = "20261219201318123456-" + "e" * 64
    request = application_request({**plan(), "review_batch": batch}, "manual")
    assert parse_arguments(request)["review_batch"] == batch
    with pytest.raises(ValueError):
        parse_arguments(application_request({**plan(), "review_batch": "bad"}, "manual"))
