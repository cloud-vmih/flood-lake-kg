"""Review selective publication against real inputs, without writing input tables.

Default is plan-only. --execute publishes only dirty static-feature basins via
Spark. A report always retains before/after input snapshots and output versions.
Run in the Airflow image with current source mounted and core/Spark available.
"""

import argparse
import json
import logging
import time
from pathlib import Path

from flashflood_data.pipelines.silver_static_features.raster_inputs import _key
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.storage.atomic import atomic_target


def review(runtime, *, run_id, basin_ids=None, execute=False):
    names = list(runtime.config.input_tables.model_dump().values())

    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id
                for name in names}

    before = snapshots()
    start = time.monotonic()
    report = {'run_id': run_id, 'input_snapshots_before': before, 'execute': execute}
    directory = runtime.settings.staging_root / 'static_publication_review' / run_id
    directory.mkdir(parents=True, exist_ok=True)
    try:
        uri = runtime.plan(run_id, basin_ids)
        document = json.loads(runtime.store.read(_key(uri, 'staging')))
        report.update(plan_uri=uri, action=document['action'],
                      requested_count=len(document['requested_basins']), dirty_count=len(document['basins']),
                      reused_publications=document['reused_publications'])
        print(json.dumps(report, sort_keys=True), flush=True)
        if execute:
            report['result'] = runtime.execute(uri)
        return report
    except Exception as error:
        report.update(error_type=type(error).__name__, error=str(error))
        raise
    finally:
        report['input_snapshots_after'] = snapshots()
        report['input_snapshots_unchanged'] = report['input_snapshots_after'] == before
        report['duration_seconds'] = time.monotonic() - start
        with atomic_target(directory / 'review.json') as partial:
            partial.write_text(json.dumps(report, sort_keys=True, default=str), encoding='utf-8')
        print(json.dumps(report, sort_keys=True, default=str), flush=True)
        if not report['input_snapshots_unchanged']:
            raise RuntimeError('input snapshot changed during static publication review')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--basin-id', action='append', dest='basin_ids')
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run-id must be a single path component')
    logger = logging.getLogger('flashflood_data.pipelines.silver_static_features.runtime')
    logger.setLevel(logging.INFO)
    logger.addHandler(logging.StreamHandler())
    review(StaticFeatureRuntime(), run_id=args.run_id, basin_ids=args.basin_ids, execute=args.execute)


if __name__ == '__main__':
    main()
