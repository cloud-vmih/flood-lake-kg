import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from flashflood_data.shared.spark.models import (
    PinnedSnapshot,
    PublishedSnapshot,
    SparkApplicationRequest,
)

ROOT = Path(__file__).parents[4]


def request(arguments=None, snapshots=None):
    return SparkApplicationRequest(
        application_id="river-app",
        pipeline_run_id="river-run",
        pipeline="silver_river_network",
        entrypoint="flashflood_data.pipelines.silver_river.spark_job",
        snapshots=snapshots
        or (
            PinnedSnapshot("bronze.river_reach_raw", 1),
            PinnedSnapshot("silver.dim_basin", 2),
            PinnedSnapshot("meta.source_objects", 3),
            PinnedSnapshot("bronze.raster_coverage", 4),
        ),
        build_signature="a" * 64,
        output_manifest_uri="s3://stage/river.json",
        arguments=arguments
        if arguments is not None
        else (
            "source_object_id=object-1",
            "basin_version=bv1",
            "dem_object_ids=dem-1",
            "outputs=silver.river_basin",
            "orchestrator_run_id=manual-1",
            "config_hash=" + "b" * 64,
        ),
    )


def test_request_parsing_requires_exact_snapshot_set_and_arguments():
    from flashflood_data.pipelines.silver_river.spark_job import parse_job_arguments

    parsed = parse_job_arguments(request())
    assert parsed.outputs == ("silver.river_basin",)
    assert parsed.source_object_id == "object-1"
    for invalid in (
        request(arguments=()),
        request(arguments=request().arguments + ("source_object_id=other",)),
        request(snapshots=(PinnedSnapshot("bronze.river_reach_raw", 1),)),
        request(
            arguments=tuple(
                "outputs=silver.wrong" if a.startswith("outputs=") else a
                for a in request().arguments
            )
        ),
        request(
            arguments=tuple(
                "config_hash=invalid" if a.startswith("config_hash=") else a
                for a in request().arguments
            )
        ),
    ):
        with pytest.raises(ValueError):
            parse_job_arguments(invalid)


def test_config_hash_matches_root_canonical_json_and_raw_policy_bytes():
    from flashflood_data.pipelines.silver_river.config import load_river_config
    from flashflood_data.pipelines.silver_river.spark_job import configuration_hash

    config = load_river_config(ROOT / "config/pipelines/silver/river_network.yaml")
    policy_bytes = (ROOT / config.quality_policy_path).read_bytes()
    canonical = json.dumps(
        config.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
    ).encode()
    assert (
        configuration_hash(config, policy_bytes)
        == hashlib.sha256(canonical + policy_bytes).hexdigest()
    )
    assert configuration_hash(config, policy_bytes + b"\n") != configuration_hash(
        config, policy_bytes
    )


def test_manifest_binds_algorithm_config_identity_and_utc_quality():
    from flashflood_data.pipelines.silver_river.spark_job import manifest_payload

    manifest = json.loads(
        manifest_payload(
            request(),
            algorithm_version="alg-v1",
            config_hash="b" * 64,
            outputs=(PublishedSnapshot("silver.river_basin", 10, 2, 1),),
            quality_rows=({"checked_at": datetime(2026, 1, 1, tzinfo=UTC)},),
        )
    )
    assert manifest["pipeline_run_id"] == "river-run"
    assert manifest["status"] == "succeeded"
    assert manifest["algorithm_version"] == "alg-v1"
    assert manifest["config_hash"] == "b" * 64
    assert manifest["outputs"][0]["snapshot_id"] == 10
    assert manifest["quality_rows"][0]["checked_at"] == "2026-01-01T00:00:00+00:00"


def test_blocked_manifest_explicitly_records_failed_status():
    from flashflood_data.pipelines.silver_river.spark_job import manifest_payload

    manifest = json.loads(
        manifest_payload(
            request(),
            algorithm_version="alg-v1",
            config_hash="b" * 64,
            outputs=(PublishedSnapshot("quarantine.rejected_rows", 11, 1, 1),),
            quality_rows=(),
            status="failed",
        )
    )
    assert manifest["status"] == "failed"
    assert manifest["outputs"][0]["table"] == "quarantine.rejected_rows"


def test_manifest_rejects_naive_quality_time():
    from flashflood_data.pipelines.silver_river.spark_job import manifest_payload

    with pytest.raises(ValueError, match="UTC"):
        manifest_payload(
            request(),
            algorithm_version="alg-v1",
            config_hash="b" * 64,
            outputs=(),
            quality_rows=({"checked_at": datetime(2026, 1, 1)},),  # noqa: DTZ001 - invalid fixture
        )


def test_river_version_changes_with_network_not_dem():
    from flashflood_data.pipelines.silver_river.config import load_river_config
    from flashflood_data.pipelines.silver_river.spark_job import river_data_version

    config = load_river_config(ROOT / "config/pipelines/silver/river_network.yaml")
    original = river_data_version("network-1", config)
    assert river_data_version("network-2", config) != original
    assert (
        river_data_version(
            "network-1",
            config.model_copy(
                update={
                    "dem_sampling_version": "new-dem-method",
                }
            ),
        )
        == original
    )
    assert (
        river_data_version(
            "network-1",
            config.model_copy(
                update={
                    "transform_version": "new-network-normalization",
                }
            ),
        )
        != original
    )


def test_river_request_accepts_empty_dem_selection():
    from flashflood_data.pipelines.silver_river.spark_job import parse_job_arguments

    arguments = tuple(
        "dem_object_ids=" if item.startswith("dem_object_ids=") else item
        for item in request().arguments
    )
    assert parse_job_arguments(request(arguments=arguments)).dem_object_ids == ()


def test_request_accepts_optional_osm_snapshot():
    from flashflood_data.pipelines.silver_river.spark_job import parse_job_arguments

    snapshots = (*request().snapshots, PinnedSnapshot("bronze.osm_feature_raw", 5))
    assert parse_job_arguments(request(snapshots=snapshots)).source_object_id == "object-1"
    with pytest.raises(ValueError, match="pin"):
        parse_job_arguments(request(snapshots=(*snapshots, snapshots[-1])))


def test_river_version_distinguishes_basin_scopes():
    from flashflood_data.pipelines.silver_river.config import load_river_config
    from flashflood_data.pipelines.silver_river.spark_job import river_data_version

    config = load_river_config(ROOT / "config/pipelines/silver/river_network.yaml")
    son_la = river_data_version("network-1", config, basin_version="son-la-v1")
    assert son_la != river_data_version("network-1", config, basin_version="son-la-v2")
    assert son_la != river_data_version("network-1", config)
