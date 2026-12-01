"""Read-only Spark dirty-basin selection from pinned basins and verified reuse.

Python validates cache/Meta evidence before submission. Spark owns the relational
selection; this application writes only a staging manifest, never an Iceberg table.
"""
from dataclasses import asdict
from pathlib import Path

from flashflood_data.pipelines.silver_static_features.spark_job import _put_manifest, read_plan
from flashflood_data.shared.spark.models import SparkApplicationResult, load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

KEYS = ['basin_id', 'basin_version']


def select_dirty(spark, document, pinned):
    """Anti-join requested keys against independently verified reusable versions."""
    from pyspark.sql import functions as F

    rows = document['basins']
    keys = [(row['basin_id'], row['basin_version']) for row in rows]
    if len(set(keys)) != len(keys) or len({key[0] for key in keys}) != len(keys):
        raise ValueError('duplicate requested basin identity')
    reusable = document['reused_publications']
    if set(reusable) - {key[0] for key in keys}:
        raise ValueError('reused basin is outside the requested scope')
    schema = 'basin_id string, basin_version string'
    requested = spark.createDataFrame(keys, schema)
    usable = pinned.where(F.col('quality_status').isin('passed', 'warning')).select(*KEYS)
    matched = requested.join(usable, KEYS, 'inner')
    if matched.count() != len(keys) or matched.dropDuplicates(KEYS).count() != len(keys):
        raise ValueError('requested keys missing, duplicated or unusable in pinned dim_basin')
    reuse = spark.createDataFrame([key for key in keys if key[0] in reusable], schema)
    dirty = matched.join(reuse, KEYS, 'left_anti').orderBy(*KEYS)
    clean = matched.join(reuse, KEYS, 'inner').orderBy(*KEYS)
    return {
        'dirty_basins': [row.asDict() for row in dirty.collect()],
        'reused_basins': [row.asDict() for row in clean.collect()],
    }


def run(request):
    import json
    import traceback

    spark = None
    try:
        document = read_plan(request)
        config = load_spark_runtime_config(Path('/opt/flashflood/config/spark/local.yaml'))
        spark = build_spark_session(request.application_id, config=config, pipeline=request.pipeline,
                                    pipeline_run_id=request.pipeline_run_id, build_signature=request.build_signature)
        snapshot = next(item for item in request.snapshots if item.table == 'silver.dim_basin')
        selected = select_dirty(spark, document, SparkSnapshotManager(config.catalog_name).read(spark, snapshot))
        report = {
            'application_id': request.application_id, 'pipeline_run_id': request.pipeline_run_id,
            'build_signature': request.build_signature, 'status': 'succeeded',
            'planner': 'spark-dirty-basin-v1', 'input_plan_checksum': dict(
                arg.split('=', 1) for arg in request.arguments)['plan_checksum'],
            'snapshots': [asdict(item) for item in request.snapshots], 'outputs': [], **selected,
        }
        _put_manifest(spark, request.output_manifest_uri, json.dumps(report, sort_keys=True))
        return SparkApplicationResult(application_id=request.application_id, status='succeeded',
                                      output_manifest_uri=request.output_manifest_uri)
    except Exception as error:  # noqa: BLE001 - Spark process boundary
        traceback.print_exc()
        return SparkApplicationResult(application_id=request.application_id, status='failed',
                                      output_manifest_uri=None, error_code=f'static_plan_{type(error).__name__.lower()}')
    finally:
        if spark is not None:
            spark.stop()


def validate_selection(document, report, application_id, checksum):
    """Reject stale, forged, missing or overlapping selection manifests."""
    expected = {(b['basin_id'], b['basin_version']) for b in document['basins']}
    def keys(name):
        rows = report[name]
        values = [(row['basin_id'], row['basin_version']) for row in rows]
        if len(values) != len(set(values)):
            raise ValueError('duplicate Spark planning result')
        return set(values)
    dirty, clean = keys('dirty_basins'), keys('reused_basins')
    reusable = document['reused_publications']
    if (report.get('application_id') != application_id or report.get('input_plan_checksum') != checksum
            or report.get('pipeline_run_id') != document['pipeline_run_id']
            or report.get('build_signature') != document['build_signature']
            or report.get('snapshots') != document['snapshots'] or report.get('outputs') != []
            or report.get('planner') != 'spark-dirty-basin-v1' or report.get('status') != 'succeeded'
            or dirty & clean or dirty | clean != expected
            or {key[0] for key in clean} != set(reusable)):
        raise ValueError('static Spark planning manifest contract mismatch')
