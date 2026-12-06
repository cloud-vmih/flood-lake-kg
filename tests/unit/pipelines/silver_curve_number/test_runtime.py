"""Silver CN revision selection and deterministic build identity."""

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.silver_curve_number.runtime import (
    _input_version,
    _select_rasters,
)
from flashflood_data.pipelines.silver_curve_number.spark_job import quality_plan
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.storage.iceberg_schemas import table_schema


def source(object_id, source_id, asset_id, version, stamp=0, **selection):
    return {
        "object_id": object_id, "source_id": source_id, "asset_id": asset_id,
        "source_version": version, "first_seen_at": datetime(2026, 1, 1, tzinfo=UTC)
        + timedelta(seconds=stamp), "status": "available",
        "selection_json": json.dumps(selection), "checksum": object_id * 64,
        "size_bytes": 100, "object_uri": f"s3://raw/{object_id}.tif",
        "media_type": "image/tiff",
    }


def coverage(src, property_name):
    return {
        "object_id": src["object_id"], "checksum": src["checksum"],
        "object_uri": src["object_uri"], "quality_status": "passed", "crs": "EPSG:4326",
        "bbox_wgs84": [103.0, 20.0, 105.0, 23.0], "property": property_name,
    }


def test_select_latest_revision_requires_matching_bronze(tmp_path):
    hsg = source("a", "hysogs250m", "soil", "1", aoi_checksum="current")
    old_hsg = source("e", "hysogs250m", "soil", "1", 99, aoi_checksum="old")
    old = source("b", "esa_worldcover_2021_v200", "tile1", "2021-v200")
    new = source("c", "esa_worldcover_2021_v200", "tile1", "2021-v200", 1)
    grid = {**source("d", "esa_worldcover_2021_v200", "grid", "2021-v200"),
            "media_type": "application/geo+json"}
    rows = [old, old_hsg, new, hsg, grid]
    rasters = [coverage(hsg, "hydrologic_soil_group"), coverage(old, "landcover")]
    config = SimpleNamespace(hsg_version="1", worldcover_version="2021-v200")
    scope = (103.1, 20.1, 104.9, 22.9)
    with pytest.raises(ValueError, match="Bronze.*c"):
        _select_rasters(rows, rasters, config, scope, "current")
    hsg_result, worldcover = _select_rasters(
        rows, rasters + [coverage(new, "landcover")], config, scope, "current",
    )
    assert hsg_result["object_id"] == "a"
    assert [item["object_id"] for item in worldcover] == ["c"]


def test_build_version_order_independent_but_changes_with_meaningful_revision():
    basins = [
        {"basin_id": "2", "basin_version": "v1", "geometry_hash": "bbb"},
        {"basin_id": "1", "basin_version": "v1", "geometry_hash": "aaa"},
    ]
    a = _input_version("config", basins, ("dem", "soil"), "study_area")
    assert a == _input_version("config", basins[::-1], ("soil", "dem"), "study_area")
    assert a != _input_version("config", basins, ("dem", "soil-v2"), "study_area")
    assert a != _input_version("config", basins, ("dem", "soil"), "pilot")


def test_quality_contract_and_rules():
    from pathlib import Path

    path = Path(__file__).parents[4] / "config/quality/silver_curve_number.yaml"
    plan = quality_plan(load_quality_policy(path), 0.95)
    assert {rule.rule_id for rule in plan.warning_rules} == {"curve_number_coverage"}
    assert {rule.rule_id for rule in plan.reject_rules} == {"curve_number_values_valid"}
    schema = table_schema(("silver", "basin_curve_number"))
    assert schema.field("cn_ii").nullable
    assert not schema.field("cn_build_version").nullable


def test_stage_manifest_reuses_verified_parquet(tmp_path, monkeypatch):
    from hashlib import sha256

    import pyarrow.parquet as pq

    from flashflood_data.pipelines.silver_curve_number.runtime import CurveNumberRuntime
    from flashflood_data.shared.spark.models import PinnedSnapshot

    class Store:
        def __init__(self):
            self.objects = {}

        def exists(self, key):
            return key in self.objects

        def read(self, key):
            return self.objects[key]

        def sha256(self, key):
            return sha256(self.read(key)).hexdigest()

        def upload(self, path, key, metadata):
            self.objects[key] = path.read_bytes()

    runtime = CurveNumberRuntime.__new__(CurveNumberRuntime)
    runtime.store = Store()
    runtime.settings = SimpleNamespace(staging_root=tmp_path)
    plan = {"pipeline_run_id": "cn-fixture", "build_signature": "signature", "basins": ["1"]}
    row = {
        "basin_id": "1", "basin_version": "v1", "cn_build_version": "fixture",
        "build_scope": "pilot", "basin_area_km2": 100.0, "mapped_area_km2": 0.0,
        "coverage_fraction": 0.0, "composition_json": "{}", "lookup_version": "v1",
        "method_version": "v1", "hsg_object_id": "soil", "worldcover_object_ids": [],
        "pipeline_run_id": "cn-fixture", "quality_status": "warning",
    }
    monkeypatch.setattr(runtime, "_read_basins", lambda *_: (row,))
    monkeypatch.setattr(runtime, "_rows", lambda plan, basins, work: basins)
    pins = (PinnedSnapshot("silver.dim_basin", 42),)
    staged = runtime._stage(plan, pins)
    key = staged.uri.removeprefix("s3://")
    local = tmp_path / "verified.parquet"
    local.write_bytes(runtime.store.read(key))
    assert pq.read_table(local).to_pylist() == [
        {**row, "cn_i": None, "cn_ii": None, "cn_iii": None}
    ]

    def reprocess(*_):
        pytest.fail("retry should reuse the staged parquet")

    monkeypatch.setattr(runtime, "_rows", reprocess)
    assert runtime._stage(plan, pins) == staged
    runtime.store.objects[key] = b"corrupt staged payload"
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        runtime._stage(plan, pins)


def test_spark_validates_staged_build_without_reading_aoi(tmp_path, monkeypatch):
    from pathlib import Path
    from shutil import copyfile

    from flashflood_data.pipelines.silver_curve_number import spark_job
    from flashflood_data.pipelines.silver_curve_number.config import (
        AOI,
        CONFIG,
        LOOKUP,
        PIPELINE,
        POLICY,
        RASTER_INPUT,
        config_hash,
        digest,
        load_config,
    )
    from flashflood_data.shared.spark.models import (
        BuildSignature,
        PinnedSnapshot,
        SparkApplicationRequest,
        SparkApplicationResult,
    )

    root = Path(__file__).parents[4]
    for file in (CONFIG, LOOKUP, POLICY, "config/spark/local.yaml"):
        destination = tmp_path / file
        destination.parent.mkdir(parents=True, exist_ok=True)
        copyfile(root / file, destination)
    assert not (tmp_path / AOI).exists()
    aoi_checksum = "a" * 64
    config_digest = config_hash(tmp_path, aoi_checksum)
    version = "test-version"
    run_id = f"cn-{version}"
    prefix = f"s3://staging/silver/{PIPELINE}/{run_id}"
    staged_uri = f"{prefix}/input/basins.parquet"
    snapshots = (PinnedSnapshot(RASTER_INPUT, 1),)
    config = load_config(tmp_path)
    policy = load_quality_policy(tmp_path / POLICY)
    signature = BuildSignature.create(
        snapshots=snapshots, config_hash=digest([config_digest, version]),
        policy_id=policy.policy_id, algorithm_version=config.algorithm_version,
        contract_version=config.contract_version,
    ).value
    request = SparkApplicationRequest(
        application_id="test-cn", pipeline_run_id=run_id, pipeline=PIPELINE,
        entrypoint="flashflood_data.pipelines.silver_curve_number.spark_job",
        snapshots=snapshots, build_signature=signature,
        output_manifest_uri=f"{prefix}/{signature}/result.json",
        arguments=(staged_uri, "1", config_digest, version, "pilot", aoi_checksum),
    )
    result = SparkApplicationResult(
        "test-cn", "no_data", None, detail="test evaluation completed",
    )
    monkeypatch.setattr(spark_job, "_ROOT", tmp_path)
    monkeypatch.setattr(
        spark_job, "build_spark_session", lambda *args, **kwargs: SimpleNamespace(stop=lambda: None),
    )

    def evaluate(spark, catalog, request, config, policy, uri, count, version, scope):
        assert uri == staged_uri.replace("s3://", "s3a://", 1)
        return result

    monkeypatch.setattr(spark_job, "_evaluate", evaluate)
    assert spark_job.run(request) == result

    (tmp_path / LOOKUP).write_text("updated: lookup\n", encoding="utf-8")
    with pytest.raises(ValueError, match="changed after planning"):
        spark_job.run(request)
