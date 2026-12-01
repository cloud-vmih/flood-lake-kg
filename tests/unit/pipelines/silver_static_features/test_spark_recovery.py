"""A failure between two table commits must preserve the first output evidence."""

import json
import sys
from dataclasses import asdict
from datetime import UTC, datetime
from hashlib import sha256
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

from flashflood_data.pipelines.silver_static_features import spark_job
from flashflood_data.shared.spark.models import (
    PinnedSnapshot,
    PublishedSnapshot,
    SparkApplicationRequest,
)


@pytest.mark.parametrize('all_rejected', [False, True])
def test_failure_retains_committed_outputs_and_dq(tmp_path, monkeypatch, all_rejected):
    # The Spark orchestration runs; external session/DQ/writers are fault-injected.
    functions = ModuleType('pyspark.sql.functions')
    functions.lit = lambda value: value
    functions.col = lambda value: MagicMock()
    sql = ModuleType('pyspark.sql')
    sql.functions = functions
    monkeypatch.setitem(sys.modules, 'pyspark', ModuleType('pyspark'))
    monkeypatch.setitem(sys.modules, 'pyspark.sql', sql)
    monkeypatch.setitem(sys.modules, 'pyspark.sql.functions', functions)
    root = tmp_path / 'run' / 'batch-0000'
    root.mkdir(parents=True)
    (root / '_SUCCESS').touch()
    checksums = {}
    for name in ('features.parquet', 'lineage.parquet'):
        (root / name).write_bytes(b'fixture-parquet')
        checksums[name] = sha256(b'fixture-parquet').hexdigest()
    plan = {'relative_root': 'run', 'batches': [{'batch_id': 'batch-0000', 'checksums': checksums}],
            'feature_groups': ['terrain'], 'algorithm_version': 'test'}
    monkeypatch.setattr(spark_job, '_STAGING', tmp_path)
    monkeypatch.setattr(spark_job, 'read_plan', lambda request: plan)
    monkeypatch.setattr(spark_job, 'load_spark_runtime_config', lambda path: SimpleNamespace(catalog_name='catalog'))
    frame = MagicMock()
    frame.join.return_value = frame
    frame.withColumn.return_value = frame
    frame.select.return_value = frame
    frame.count.return_value = 1
    spark = MagicMock()
    spark.read.parquet.return_value = frame
    spark.table.return_value.columns = ['basin_id']
    monkeypatch.setattr(spark_job, 'build_spark_session', lambda *args, **kwargs: spark)
    monkeypatch.setattr(spark_job.SparkSnapshotManager, 'read', lambda *args: frame)
    rejected = MagicMock()
    rejected.count.return_value = int(all_rejected)
    rejected.columns = ['basin_id', '_dq_rejection_id', '_dq_rule_ids', '_dq_source_record_key']
    accepted = SimpleNamespace(count=lambda: 0) if all_rejected else frame

    def select_expressions(*expressions):
        # Spark 4 cannot cast a nested tuple/list to a JVM String expression.
        assert len(expressions) == 15 and all(isinstance(value, str) for value in expressions)
        return MagicMock()

    rejected.selectExpr.side_effect = select_expressions
    monkeypatch.setattr(spark_job, 'apply_quality_plan', lambda *args, **kwargs: SimpleNamespace(
        findings=(), accepted=accepted, rejected=rejected, blocked=False,
    ))
    checked_at = datetime(2026, 11, 7, tzinfo=UTC)
    monkeypatch.setattr(spark_job, 'quality_rows', lambda *args, **kwargs: [
        {'rule_id': 'coverage', 'checked_at': checked_at},
    ])
    committed = PublishedSnapshot('catalog.quarantine.rejected_rows' if all_rejected else
                                  'catalog.silver.basin_static_feature', 123, 1, 1)
    calls = []

    def publish(writer, frame, **kwargs):
        calls.append(writer.table)
        if writer.table.endswith('basin_feature_lineage'):
            raise RuntimeError('injected lineage commit failure')
        return committed

    monkeypatch.setattr(spark_job.SparkTablePublisher, 'publish', publish)
    manifests = []
    monkeypatch.setattr(spark_job, '_put_manifest', lambda spark, uri, payload: manifests.append(json.loads(payload)))
    request = SparkApplicationRequest(
        application_id='recovery-test', pipeline_run_id='run', pipeline='silver_basin_static_features',
        entrypoint='flashflood_data.pipelines.silver_static_features.spark_job',
        snapshots=(PinnedSnapshot('silver.dim_basin', 1),), build_signature='sig',
        output_manifest_uri='s3://staging/result.json',
    )
    with pytest.raises(ValueError if all_rejected else RuntimeError,
                       match='all static rows were rejected' if all_rejected else 'injected lineage'):
        spark_job._run(request)
    assert calls == (['catalog.quarantine.rejected_rows'] if all_rejected else
                     ['catalog.silver.basin_static_feature', 'catalog.silver.basin_feature_lineage'])
    assert manifests[-1]['status'] == 'failed'
    assert manifests[-1]['outputs'] == [asdict(committed)]
    assert manifests[-1]['quality_rows'] == [{'rule_id': 'coverage', 'checked_at': checked_at.isoformat()}]
    spark.stop.assert_called_once()
