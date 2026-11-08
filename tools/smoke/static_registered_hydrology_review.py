"""Exercise registered DIR provenance and expected hydrology quarantine end to end.

This review expects every selected basin to fail current 30 m hydrology DQ while
native references pass. It writes derived/audit/quarantine, never approves Tc/Kb.
"""

import argparse
import json
from pathlib import Path

from pyiceberg.expressions import EqualTo

from flashflood_data.pipelines.silver_static_features.native_reference import ROLE
from flashflood_data.pipelines.silver_static_features.raster_inputs import _key
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.storage.atomic import atomic_target


def review(run_id, basin_ids):
    runtime = StaticFeatureRuntime()
    runtime.config = runtime.config.model_copy(update={'feature_groups': ('terrain', 'hydrology')})
    protected = [*runtime.config.input_tables.model_dump().values(),
                 'silver.basin_static_feature', 'silver.basin_feature_lineage']

    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id
                for name in protected}

    before = snapshots()
    uri = runtime.plan(run_id, basin_ids)
    document = json.loads(runtime.store.read(_key(uri, 'staging')))
    try:
        runtime.execute(uri)
    except RuntimeError as error:
        expected_error = str(error)
    else:
        raise AssertionError('review expected hydrology quality rejection; inspect the changed cohort')
    manifest = json.loads(runtime.store.read(f"staging/{document['relative_root']}/spark-result.json"))
    assert manifest['status'] == 'failed'
    assert manifest['counts'] == {'input': len(basin_ids), 'accepted': 0, 'rejected': len(basin_ids)}
    assert [output['table'] for output in manifest['outputs']] == ['quarantine.rejected_rows']
    assert any(row['rule_id'] == 'hydrology_values_valid' and row['status'] == 'failed'
               for row in manifest['quality_rows'])
    artifacts = []
    for basin in document['basins']:
        rows = runtime.tables.get_keyed_rows(('meta', 'derived_objects'), {
            'feature_build_version': document['feature_build_version'], 'basin_id': basin['basin_id'],
        })
        selected = [row for row in rows if row['role'] == ROLE]
        assert len(selected) == 1
        row = selected[0]
        payload = json.loads(runtime.store.read(_key(row['object_uri'], 'derived')))
        assert payload['native_reference_status'] == 'passed'
        assert payload['source_object_id'] == basin['native_direction_object_id']
        assert basin['native_direction_object_id'] in json.loads(row['input_object_ids_json'])
        artifacts.append({key: row[key] for key in ('basin_id', 'object_id', 'object_uri', 'checksum', 'algorithm_version')})
    rejected = runtime.catalog.load_table(('quarantine', 'rejected_rows')).scan(
        row_filter=EqualTo('pipeline_run_id', document['pipeline_run_id']),
    ).to_arrow().to_pylist()
    assert len(rejected) == len(basin_ids)
    assert snapshots() == before
    report = {'plan_uri': uri, 'pipeline_run_id': document['pipeline_run_id'],
              'expected_quality_failure': expected_error, 'counts': manifest['counts'],
              'quarantine_output': manifest['outputs'][0], 'native_reference_artifacts': artifacts,
              'snapshots_before': before, 'snapshots_after': snapshots(), 'silver_feature_published': False}
    root = runtime.settings.staging_root / 'hydrology_review' / 'registered-reference' / run_id
    root.mkdir(exist_ok=True, parents=True)
    with atomic_target(root / 'review.json') as partial:
        partial.write_text(json.dumps(report, sort_keys=True), encoding='utf-8')
    print(json.dumps(report, sort_keys=True), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--basin-ids', nargs='+', default=['4120068000', '4120069620', '4121007960'])
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run-id must be one path component')
    review(args.run_id, args.basin_ids)


if __name__ == '__main__':
    main()
