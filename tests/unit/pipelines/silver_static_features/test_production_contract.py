"""Production stage schema, lineage and process-boundary validation."""

import json
from dataclasses import asdict

import pyarrow as pa
import pytest

from flashflood_data.pipelines.silver_static_features import spark_job
from flashflood_data.pipelines.silver_static_features.quality import terrain_quality_plan
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.storage.iceberg_schemas import table_schema


def test_feature_schema_preserves_full_target_and_nullable_unimplemented_groups():
    schema = table_schema(("silver", "basin_static_feature"))
    for field in ("basin_id", "basin_version", "feature_build_version", "pipeline_run_id", "quality_status"):
        assert not schema.field(field).nullable
    for field in ("tc_hours", "soil_clay_pct_0_30", "elevation_mean_m"):
        assert schema.field(field).type == pa.float64()
        assert schema.field(field).nullable
    lineage = table_schema(("silver", "basin_feature_lineage"))
    assert not lineage.field("object_id").nullable


def test_partial_terrain_is_always_explicit_warning():
    quality = terrain_quality_plan()
    assert {rule.rule_id for rule in quality.reject_rules} == {
        "terrain_values_valid", "terrain_coverage_valid",
    }
    assert quality.warning_rules[0].predicate_sql == "FALSE"
    assert quality.fatal_rules[0].rule_id == "static_basin_exists"


def _request(arguments):
    return SparkApplicationRequest(
        application_id="static-test", pipeline_run_id="static-build",
        pipeline="silver_basin_static_features",
        entrypoint="flashflood_data.pipelines.silver_static_features.spark_job",
        snapshots=(PinnedSnapshot("silver.dim_basin", 1),), build_signature="abc",
        output_manifest_uri="s3://staging/result.json", arguments=arguments,
    )


def test_spark_plan_rejects_path_traversal(tmp_path, monkeypatch):
    monkeypatch.setattr(spark_job, "_STAGING", tmp_path)
    request = _request(("plan_relative=../secret", "plan_checksum=abc"))
    with pytest.raises(ValueError, match="unsafe"):
        spark_job.read_plan(request)


def test_spark_plan_validates_checksum_and_identity(tmp_path, monkeypatch):
    from hashlib import sha256

    monkeypatch.setattr(spark_job, "_STAGING", tmp_path)
    payload = json.dumps({
        "pipeline_run_id": "static-build", "build_signature": "abc",
        "snapshots": [asdict(PinnedSnapshot("silver.dim_basin", 1))],
    }).encode()
    (tmp_path / "plan.json").write_bytes(payload)
    request = _request(("plan_relative=plan.json", f"plan_checksum={sha256(payload).hexdigest()}"))
    assert spark_job.read_plan(request)["pipeline_run_id"] == "static-build"
    (tmp_path / "plan.json").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="checksum"):
        spark_job.read_plan(request)
