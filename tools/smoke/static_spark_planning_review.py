"""Verify actual runtime uses Spark planning and preserves production snapshots."""
import argparse
import json
from copy import deepcopy
from pathlib import Path

from flashflood_data.pipelines.silver_static_features.raster_inputs import _key
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime


def review(run_id):
    runtime = StaticFeatureRuntime()
    tables = [*runtime.config.input_tables.model_dump().values(),
              'silver.basin_static_feature', 'silver.basin_feature_lineage']
    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id for name in tables}
    before = snapshots()
    uri = runtime.plan(run_id)
    document = json.loads(runtime.store.read(_key(uri, 'staging')))
    assert document['planning']['planner'] == 'spark-dirty-basin-v1'
    result = runtime.execute(uri)
    assert result['status'] == 'skipped' and result['counts']['requested'] == 179
    assert result['counts']['dirty'] == 0 and result['counts']['reused'] == 179
    # Use actual pinned identities and audited reuse evidence. Removing reuse
    # evidence simulates an affected group, never manufactures a publication.
    fixture = deepcopy(document)
    fixture['basins'] = fixture['requested_basins'][:2]
    identifiers = {b['basin_id'] for b in fixture['basins']}
    fixture['reused_publications'] = {k: v for k, v in fixture['reused_publications'].items() if k in identifiers}
    fixture['reused_publications'].pop(fixture['basins'][1]['basin_id'])
    fixture['relative_root'] += '/two-basin-mixed'
    mixed = runtime._spark_dirty_selection(fixture)
    assert len(mixed['dirty_basins']) == len(mixed['reused_basins']) == 1
    fixture['reused_publications'] = {}
    fixture['relative_root'] += '/both-dirty'
    dirty = runtime._spark_dirty_selection(fixture)
    assert len(dirty['dirty_basins']) == 2 and not dirty['reused_basins']
    after = snapshots()
    assert before == after
    report = {'plan_uri': uri, 'full_scope_result': result, 'full_scope_planning': document['planning'],
              'two_basin_mixed': mixed, 'two_basin_dirty': dirty,
              'snapshots_before': before, 'snapshots_after': after, 'silver_published': False}
    output = runtime.settings.staging_root / 'static-spark-planning-review' / run_id
    output.mkdir(parents=True, exist_ok=False)
    (output / 'review.json').write_text(json.dumps(report, sort_keys=True))
    print(json.dumps({'requested': 179, 'dirty': 0, 'reused': 179,
                      'mixed': [1, 1], 'both_dirty': 2, 'snapshots_unchanged': True}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run id must be a single path component')
    review(args.run_id)
