"""Land and parse only the checksum-pinned HydroSHEDS DIR source.

Uses the production landing/Bronze services and their audit/cleanup. Optional
local seeding still passes normal checksum, categorical validation and adoption.
Other source objects and Silver basin/features are not rewritten.
"""

import argparse
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

from flashflood_data.pipelines.silver_static_features.raster_inputs import _digest
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.pipelines.static_bronze.runtime import build_bronze_service
from flashflood_data.pipelines.static_landing.audit import audit_registered_batch
from flashflood_data.pipelines.static_landing.runtime import build_static_landing_service
from flashflood_data.shared.geospatial.hydrosheds import SOURCE_ID
from flashflood_data.shared.metadata.registry import load_static_registry
from flashflood_data.storage.atomic import atomic_target


def review(run_id, seed_archive=None):
    runtime = StaticFeatureRuntime()
    protected = ['silver.dim_basin', 'silver.basin_static_feature', 'silver.basin_feature_lineage',
                 'bronze.basin_polygon_raw', 'bronze.river_reach_raw']

    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id
                for name in protected}

    before = snapshots()
    landing = build_static_landing_service()
    specs, _ = load_static_registry(landing.paths.root / 'config/shared/metadata.yaml',
                                   landing.source_specs, catalog_name=landing.catalog_name)
    for row in specs:
        if row['source_id'] == SOURCE_ID:
            landing.meta.register_source(row)
    if seed_archive is not None:
        spec = landing.source_specs[SOURCE_ID]
        if seed_archive.stat().st_size != spec.settings['expected_size'] or _digest(seed_archive) != spec.settings['expected_checksum']:
            raise ValueError('seed archive does not match the configured version pin')
        target = landing.paths.raw / SOURCE_ID / 'hyd_as_dir_15s.zip'
        target.parent.mkdir(exist_ok=True, parents=True)
        if not target.exists():
            with atomic_target(target) as partial:
                shutil.copyfile(seed_archive, partial)
    published = landing.publish_source(SOURCE_ID, run_id)
    registered = landing.register_batch(published)
    audit_registered_batch(registered, published.rows, landing.meta, catalog_name=landing.catalog_name,
                           checked_at=datetime.now(UTC))
    landing.cleanup_batch(registered)
    if len(registered.object_ids) != 1:
        raise ValueError('native direction ingest must produce exactly one object')
    object_id = registered.object_ids[0]
    bronze = build_bronze_service()
    version = 'hydrosheds-native-dir-v1'
    pending = bronze.discover(SOURCE_ID, parser_version=version)
    result = (bronze.process_object(SOURCE_ID, object_id, run_id=f'{run_id}-bronze', parser_version=version)
              if object_id in pending else {'status': 'skipped', 'object_id': object_id})
    assert not bronze.discover(SOURCE_ID, parser_version=version)
    assert snapshots() == before
    report = {'source_id': SOURCE_ID, 'object_id': object_id, 'raw_snapshot': registered.snapshot_id,
              'raw_reused': all(item.reused for item in published.objects), 'bronze': result,
              'protected_snapshots_before': before, 'protected_snapshots_after': snapshots()}
    root = runtime.settings.staging_root / 'hydrology_review' / 'source-registration' / run_id
    root.mkdir(exist_ok=True, parents=True)
    with atomic_target(root / 'review.json') as partial:
        partial.write_text(json.dumps(report, sort_keys=True, default=str), encoding='utf-8')
    print(json.dumps(report, sort_keys=True, default=str), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--seed-archive', type=Path)
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run-id must be one path component')
    review(args.run_id, args.seed_archive)


if __name__ == '__main__':
    main()
