"""Fail closed when Spark planning evidence is stale or loses a basin."""
from copy import deepcopy

import pytest

from flashflood_data.pipelines.silver_static_features.spark_planner import validate_selection


def fixture():
    document = {'basins': [{'basin_id': '1', 'basin_version': 'v'}, {'basin_id': '2', 'basin_version': 'v'}],
                'reused_publications': {'1': 'build-1'}, 'pipeline_run_id': 'run',
                'build_signature': 'signature', 'snapshots': [{'table': 'silver.dim_basin', 'snapshot_id': 42}]}
    report = {'application_id': 'app', 'input_plan_checksum': 'sha', 'pipeline_run_id': 'run',
              'build_signature': 'signature', 'snapshots': document['snapshots'], 'outputs': [],
              'planner': 'spark-dirty-basin-v1', 'status': 'succeeded',
              'dirty_basins': [document['basins'][1]], 'reused_basins': [document['basins'][0]]}
    return document, deepcopy(report)


def test_valid_partition_and_complete_reuse():
    document, report = fixture()
    validate_selection(document, report, 'app', 'sha')
    document['reused_publications']['2'] = 'build-2'
    report['reused_basins'].extend(report['dirty_basins'])
    report['dirty_basins'] = []
    validate_selection(document, report, 'app', 'sha')


@pytest.mark.parametrize('field,value', [
    ('input_plan_checksum', 'stale'), ('application_id', 'other'),
    ('pipeline_run_id', 'other'), ('build_signature', 'other'),
    ('snapshots', []), ('outputs', [{'table': 'silver.dim_basin'}]),
    ('status', 'failed'), ('dirty_basins', []), ('reused_basins', []),
    ('dirty_basins', [{'basin_id': '2', 'basin_version': 'wrong'}]),
])
def test_invalid_manifest_rejected(field, value):
    document, report = fixture()
    report[field] = value
    with pytest.raises(ValueError):
        validate_selection(document, report, 'app', 'sha')


def test_duplicate_or_overlap_cannot_hide_missing_scope():
    document, report = fixture()
    report['dirty_basins'] *= 2
    with pytest.raises(ValueError, match='duplicate'):
        validate_selection(document, report, 'app', 'sha')
    report['dirty_basins'] = document['basins']
    with pytest.raises(ValueError, match='contract'):
        validate_selection(document, report, 'app', 'sha')
