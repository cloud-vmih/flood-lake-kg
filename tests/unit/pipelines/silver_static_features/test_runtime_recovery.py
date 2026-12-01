"""Recovery from committed staging and mixed accepted/rejected builds."""

import json
from dataclasses import replace
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from flashflood_data.pipelines.silver_static_features.runtime import (
    PIPELINE_ID,
    StaticFeatureRuntime,
)
from flashflood_data.shared.spark.models import PinnedSnapshot, StagedDataset
from flashflood_data.shared.spark.staging import SparkStaging, StagingConflict, StagingManifest


class Store:
    def __init__(self):
        self.data = {}

    def exists(self, key):
        return key in self.data

    def read(self, key):
        return self.data[key]

    def sha256(self, key):
        from hashlib import sha256
        return sha256(self.data[key]).hexdigest()

    def upload(self, path, key, metadata):
        self.data[key] = path.read_bytes()

    def download(self, key, path):
        path.write_bytes(self.data[key])


def runtime_with_batch(tmp_path):
    from hashlib import sha256

    runtime = StaticFeatureRuntime.__new__(StaticFeatureRuntime)
    runtime.settings = SimpleNamespace(staging_root=tmp_path)
    runtime.store = Store()
    runtime.staging = SparkStaging(runtime.store)
    runtime.manifests = []
    runtime.steps_document = {"relative_root": f"silver/{PIPELINE_ID}/attempt"}
    plan = SimpleNamespace(build_signature="build", snapshots=(PinnedSnapshot("silver.dim_basin", 1),))
    batch = SimpleNamespace(batch_id="batch-0000")
    datasets = []
    for name, schema in runtime._stage_schemas().items():
        file = tmp_path / name
        pq.write_table(pa.Table.from_pylist([], schema=schema), file)
        uri = f"s3://staging/silver/{PIPELINE_ID}/attempt/{batch.batch_id}/{name}"
        key = uri.removeprefix("s3://")
        runtime.store.upload(file, key, {})
        datasets.append(StagedDataset(
            uri=uri, row_count=0, checksum=runtime.store.sha256(key),
            schema_hash=sha256(str(schema).encode()).hexdigest(),
        ))
    manifest = StagingManifest(
        pipeline=PIPELINE_ID, pipeline_run_id="attempt", batch_id=batch.batch_id,
        build_signature=plan.build_signature, input_snapshots=plan.snapshots, datasets=tuple(datasets),
    )
    runtime.staging.commit(manifest)
    return runtime, plan, batch, manifest


def test_retry_restores_completed_batch_without_computing(tmp_path):
    runtime, plan, batch, manifest = runtime_with_batch(tmp_path)
    runtime.stage_batch(plan, batch)  # No cache/work/basins supplied: computation must not run.
    assert runtime.manifests == [manifest]
    assert runtime.steps_document["batches"][0]["batch_id"] == batch.batch_id
    assert (tmp_path / manifest.relative_prefix / "_SUCCESS").exists()


def test_retry_rejects_corrupt_committed_payload_before_overwriting(tmp_path):
    runtime, plan, batch, manifest = runtime_with_batch(tmp_path)
    key = manifest.datasets[0].uri.removeprefix("s3://")
    runtime.store.data[key] = b"corrupt"
    with pytest.raises(StagingConflict, match="corrupt"):
        runtime.stage_batch(plan, batch)
    assert runtime.store.data[key] == b"corrupt"


def test_retry_rejects_another_build(tmp_path):
    runtime, plan, batch, manifest = runtime_with_batch(tmp_path)
    prefix = manifest.relative_prefix
    runtime.store.data[f"staging/{prefix}/manifest.json"] = replace(
        manifest, build_signature="other",
    ).to_json().encode()
    with pytest.raises(StagingConflict, match="another build"):
        runtime.stage_batch(plan, batch)


def test_failed_spark_findings_are_saved_before_failure_finalization(tmp_path):
    runtime, _, _, _ = runtime_with_batch(tmp_path)
    request = SimpleNamespace(
        application_id="app", pipeline_run_id="run", build_signature="build",
        output_manifest_uri="s3://staging/report.json", snapshots=(PinnedSnapshot("silver.dim_basin", 1),),
    )
    runtime.store.data["staging/report.json"] = json.dumps({
        "application_id": "app", "pipeline_run_id": "run", "build_signature": "build",
        "status": "failed", "outputs": [],
        "quality_rows": [{"checked_at": "2026-11-06T00:00:00+00:00", "rule_id": "coverage"}],
    }).encode()
    qualities, refs = [], []
    runtime.meta = SimpleNamespace(record_qualities=qualities.extend, record_snapshot_refs=refs.extend)
    runtime._record_failed_spark_report(request)
    assert qualities[0]["rule_id"] == "coverage"
    assert refs[0]["quality_status"] == "failed"


@pytest.mark.parametrize("missing", [None, "rejection", "lineage", "snapshot_ref"])
def test_skip_requires_accepted_rejected_lineage_and_snapshot_evidence(missing):
    from flashflood_data.pipelines.silver_static_features.runtime import OUTPUTS

    runtime = StaticFeatureRuntime.__new__(StaticFeatureRuntime)
    feature = {"basin_id": "1", "basin_version": "v1", "feature_build_version": "build"}
    rejected = {"basin_id": "2", "basin_version": "v1", "feature_build_version": "build"}
    rows = {
        ("silver", "basin_static_feature"): [feature],
        ("silver", "basin_feature_lineage"): [] if missing == "lineage" else [
            {**feature, "object_id": "dem", "role": "dem"},
        ],
        ("quarantine", "rejected_rows"): [] if missing == "rejection" else [
            {"target_dataset_id": "silver.basin_static_feature", "record_json": json.dumps(rejected)},
        ],
    }
    runtime.catalog = SimpleNamespace(load_table=lambda key: SimpleNamespace(
        scan=lambda **kwargs: SimpleNamespace(to_arrow=lambda: SimpleNamespace(to_pylist=lambda: rows[key])),
    ))
    runtime.tables = SimpleNamespace(
        get_meta_row=lambda *args: {"status": "succeeded_with_warning", "metrics_json": '{"build_signature":"sig"}'},
        get_keyed_rows=lambda key, _: ([{"role": "output", "table_name": name} for name in OUTPUTS]
                                     if key[1] == "table_snapshot_ref" and missing != "snapshot_ref"
                                     else [] if key[1] == "table_snapshot_ref" else [{}]),
    )
    document = {
        "pipeline_run_id": "run", "build_signature": "sig", "feature_build_version": "build",
        "basins": [{"basin_id": str(i), "basin_version": "v1", "dem_object_ids": ["dem"]} for i in (1, 2)],
    }
    assert runtime._complete(document) is (missing is None)


@pytest.mark.parametrize('finalized', [False, True])
def test_execute_retry_resets_attempt_state_and_preserves_audited_success(tmp_path, monkeypatch, finalized):
    from pathlib import Path

    from flashflood_data.pipelines.silver_static_features.execution_plan import build_execution_plan
    from flashflood_data.pipelines.silver_static_features.models import BasinKey
    from flashflood_data.pipelines.silver_static_features.pipeline_config import (
        load_static_feature_pipeline_config,
    )

    runtime, _, _, _ = runtime_with_batch(tmp_path)
    config = load_static_feature_pipeline_config(
        Path(__file__).resolve().parents[4] / 'config/pipelines/silver/basin_static_features.yaml',
    )
    runtime.config = config
    snapshots = [PinnedSnapshot(table, 1) for table in config.input_tables.model_dump().values()]
    plan = build_execution_plan(pipeline_run_id='run', config=config, snapshots=snapshots,
                                basins=[BasinKey(basin_id='1', basin_version='v1')])
    document = {'pipeline_run_id': 'run', 'build_signature': plan.build_signature,
                'snapshots': [{'table': item.table, 'snapshot_id': item.snapshot_id} for item in snapshots],
                'basins': [{'basin_id': '1', 'basin_version': 'v1'}]}
    runtime.store.data['staging/plan.json'] = json.dumps(document).encode()
    runtime.result = {'stale': True}
    runtime.cache = {'dem': tmp_path / 'deleted-by-previous-attempt'}
    runtime.manifests = ['old-manifest']
    monkeypatch.setattr(runtime, '_prepare_group_cache', lambda _: None)
    monkeypatch.setattr(runtime, '_complete', lambda _: False)
    monkeypatch.setattr(runtime, '_register', lambda: None)
    failures = []
    runtime.auditor = SimpleNamespace(finalize_failure=lambda *args: failures.append(args))
    runtime.audit_request = 'audit'
    monkeypatch.setattr(runtime, '_start_audit', lambda _: None)

    def fail(pipeline, plan):
        assert runtime.result is None
        assert runtime.cache == {} and runtime.manifests == []
        if finalized:
            runtime.result = {'status': 'succeeded_with_warning'}
        raise RuntimeError('cleanup failure' if finalized else 'stage failure')

    monkeypatch.setattr('flashflood_data.pipelines.silver_static_features.runtime.StaticFeaturePipeline.run', fail)
    with pytest.raises(RuntimeError, match='failure'):
        runtime.execute('s3://staging/plan.json')
    assert len(failures) == (0 if finalized else 1)


@pytest.mark.parametrize('fail', [False, True])
def test_batch_registry_commit_precedes_marking_records_as_known(fail):
    runtime = StaticFeatureRuntime.__new__(StaticFeatureRuntime)
    runtime._known_cache_records = {'existing': {'object_id': 'existing'}}
    runtime._batch_cache_records = {str(i): {'object_id': str(i)} for i in range(8)}
    writes = []

    def upsert(identifier, keys, rows):
        writes.append(rows)
        if fail:
            raise RuntimeError('injected registry failure')

    runtime.tables = SimpleNamespace(upsert_meta_rows=upsert)
    if fail:
        with pytest.raises(RuntimeError, match='registry failure'):
            runtime._flush_group_cache_registry()
        assert set(runtime._known_cache_records) == {'existing'}
        assert len(runtime._batch_cache_records) == 8
    else:
        runtime._flush_group_cache_registry()
        assert len(runtime._known_cache_records) == 9
        assert runtime._batch_cache_records is None
    assert len(writes) == 1 and len(writes[0]) == 8
