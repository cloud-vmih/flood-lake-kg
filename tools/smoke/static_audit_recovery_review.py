"""Inject a post-publish failure, then recover the same static build from staging.

Writes real versioned feature/lineage history and Meta audit for a small cohort.
Input tables, source objects and dim_basin remain read-only. A batch-size override
separates this review's build from the production configuration's audited builds.
"""

import argparse
import json
from pathlib import Path

from pyiceberg.expressions import EqualTo

from flashflood_data.pipelines.silver_static_features.raster_inputs import _key
from flashflood_data.pipelines.silver_static_features.runtime import OUTPUTS, StaticFeatureRuntime
from flashflood_data.storage.atomic import atomic_target


class InterruptedAudit(StaticFeatureRuntime):
    def audit(self, plan):
        raise RuntimeError('review_injected_post_publish_failure')


def review(run_id, basin_ids):
    runtime = InterruptedAudit()
    review_batch_size = 1 if runtime.config.batch_size != 1 else 2
    runtime.config = runtime.config.model_copy(update={'batch_size': review_batch_size})
    inputs = list(runtime.config.input_tables.model_dump().values())

    def snapshots(names):
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id
                for name in names}

    before = snapshots(inputs)
    uri = runtime.plan(run_id, basin_ids)
    document = json.loads(runtime.store.read(_key(uri, 'staging')))
    if document['action'] != 'build_or_repair' or len(document['basins']) != len(basin_ids):
        raise ValueError('review needs a fresh build under the alternate batch-size configuration')
    try:
        runtime.execute(uri)
    except RuntimeError as error:
        if str(error) != 'review_injected_post_publish_failure':
            raise
    else:
        raise AssertionError('injected audit failure was not reached')
    record = runtime.tables.get_meta_row(('meta', 'pipeline_runs'), {'pipeline_run_id': document['pipeline_run_id']})
    assert record['status'] == 'failed'
    committed = snapshots(OUTPUTS)
    staged = runtime.settings.staging_root / document['relative_root']
    assert any(staged.glob('batch-*/features.parquet'))
    recovered = StaticFeatureRuntime()
    recovered.config = recovered.config.model_copy(update={'batch_size': review_batch_size})
    result = recovered.execute(uri)
    assert recovered._complete(recovered.steps_document)
    assert result['cache_counts'] == {'computed': {}, 'reused': {}}
    assert result['counts'] == {'input': len(basin_ids), 'accepted': len(basin_ids), 'rejected': 0}
    assert snapshots(OUTPUTS) == committed
    assert not list(staged.glob('batch-*/features.parquet'))
    version = document['feature_build_version']
    rows = recovered.catalog.load_table(('silver', 'basin_static_feature')).scan(
        row_filter=EqualTo('feature_build_version', version),
    ).to_arrow().to_pylist()
    assert len(rows) == len(basin_ids)
    assert snapshots(inputs) == before
    report = {
        'plan_uri': uri, 'feature_build_version': version, 'pipeline_run_id': document['pipeline_run_id'],
        'injected_failure_recorded': True, 'committed_outputs_before_retry': committed,
        'outputs_after_retry': snapshots(OUTPUTS), 'retry_restored_staging_without_compute': True,
        'retry_did_not_create_output_snapshots': True, 'cleanup_after_audit': True,
        'input_snapshots_before': before, 'input_snapshots_after': snapshots(inputs), 'result': result,
    }
    root = runtime.settings.staging_root / 'static_publication_review' / run_id
    root.mkdir(parents=True, exist_ok=True)
    with atomic_target(root / 'review.json') as partial:
        partial.write_text(json.dumps(report, sort_keys=True), encoding='utf-8')
    print(json.dumps(report, sort_keys=True), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--basin-ids', nargs='+', default=['4120068000', '4120069620'])
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run-id must be one path component')
    review(args.run_id, args.basin_ids)


if __name__ == '__main__':
    main()
