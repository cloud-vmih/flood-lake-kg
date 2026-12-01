"""Publication reuse requires exact per-basin dependencies and durable approval."""

from copy import deepcopy

import pytest

from flashflood_data.pipelines.silver_static_features.publication import reusable_versions


def fixture():
    basins = [{"basin_id": str(i), "basin_version": "v1", "dem_object_ids": ["dem"],
               "extra_inputs": [{"object_id": f"soil-{i}", "group": "soil"}]} for i in (1, 2)]
    document = {
        "feature_groups": ["terrain", "soil"], "basins": basins,
        "group_cache": {str(i): {group: {"object_id": f"cache-{group}-{i}", "signature": f"sig-{group}-{i}"}
                                 for group in ("terrain", "soil")} for i in (1, 2)},
    }
    features, lineages = [], []
    for basin in basins:
        key = {name: basin[name] for name in ("basin_id", "basin_version")}
        key["feature_build_version"] = "static-old"
        features.append({**key, "pipeline_run_id": "run", "quality_status": "warning"})
        inputs = [("dem", "dem", "terrain elevation and slope"),
                  (f"soil-{basin['basin_id']}", "soil", "soil")]
        inputs += [(entry["object_id"], f"cache_{group}", entry["signature"])
                   for group, entry in document["group_cache"][basin["basin_id"]].items()]
        lineages += [{**key, "object_id": oid, "role": role, "contribution": contribution, "qa_status": "passed"}
                     for oid, role, contribution in inputs]
    return document, features, lineages


def select(document, features, lineages, audited=None):
    return reusable_versions(document, features, lineages, audited_runs={"run": "static-old"} if audited is None else audited)


def test_unrelated_snapshot_does_not_republish_and_existing_versions_are_preserved():
    document, features, lineages = fixture()
    document["snapshots"] = [{"table": "bronze.raster_coverage", "snapshot_id": 999}]
    result = select(document, features, lineages)
    assert set(result) == {"1", "2"}
    assert {item["feature_build_version"] for item in result.values()} == {"static-old"}


def test_changed_source_or_geometry_only_dirties_affected_basin():
    document, features, lineages = fixture()
    document["group_cache"]["1"]["soil"].update(object_id="new-content", signature="new-signature")
    assert set(select(document, features, lineages)) == {"2"}


@pytest.mark.parametrize("damage", ["raw", "signature", "duplicate_feature", "duplicate_lineage", "qa", "missing_cache", "missing_lineage"])
def test_incomplete_or_inconsistent_evidence_must_republish(damage):
    document, features, lineages = fixture()
    if damage == "raw":
        document["basins"][0]["dem_object_ids"] = ["dem-new"]
    elif damage == "signature":
        document["group_cache"]["1"]["terrain"]["signature"] = "changed"
    elif damage == "duplicate_feature":
        features.append(deepcopy(features[0]))
    elif damage == "duplicate_lineage":
        lineages.append(deepcopy(lineages[0]))
    elif damage == "qa":
        lineages[0]["qa_status"] = "pending"
    elif damage == "missing_cache":
        del document["group_cache"]["1"]["soil"]["object_id"]
    else:
        lineages.pop(0)
    assert set(select(document, features, lineages)) == {"2"}


def test_changed_policy_failed_audit_or_wrong_build_cannot_reuse():
    document, features, lineages = fixture()
    assert select(document, features, lineages, {}) == {}
    assert select(document, features, lineages, {"run": "static-other"}) == {}


def test_hydrology_is_not_covered_by_metric_cache():
    document, features, lineages = fixture()
    document["feature_groups"].append("hydrology")
    assert select(document, features, lineages) == {}


@pytest.mark.parametrize('damage', [None, 'config', 'failed_run', 'missing_quality', 'failed_reject', 'snapshot', 'registry'])
def test_runtime_checks_policy_audit_snapshots_and_registry_before_reuse(damage):
    import json
    from types import SimpleNamespace

    from flashflood_data.pipelines.silver_static_features.runtime import (
        OUTPUTS,
        StaticFeatureRuntime,
    )

    document, features, lineages = fixture()
    document['config_hash'] = 'config'
    for entries in document['group_cache'].values():
        for entry in entries.values():
            entry.update(uri='s3://derived/metric', checksum='checksum')
    runtime = StaticFeatureRuntime.__new__(StaticFeatureRuntime)
    runtime.config = SimpleNamespace(enable_group_cache=True, feature_groups=('terrain', 'soil'))
    datasets = {'basin_static_feature': features, 'basin_feature_lineage': lineages}
    runtime.catalog = SimpleNamespace(load_table=lambda key: SimpleNamespace(
        scan=lambda **kwargs: SimpleNamespace(to_arrow=lambda: SimpleNamespace(to_pylist=lambda: datasets[key[1]])),
    ))
    run = {'status': 'succeeded_with_warning', 'job_name': 'silver_basin_static_features', 'config_hash': 'config',
           'metrics_json': json.dumps({'build_signature': 'old', 'output_snapshots': {name: 1 for name in OUTPUTS}})}
    quality = [{'severity': 'warning', 'status': 'failed'}]
    refs = [{'table_name': name, 'role': 'output', 'quality_status': 'warning', 'iceberg_snapshot_id': 1} for name in OUTPUTS]
    registry = {'checksum': 'checksum', 'object_uri': 's3://derived/metric'}
    if damage == 'config':
        run['config_hash'] = 'different-policy'
    elif damage == 'failed_run':
        run['status'] = 'failed'
    elif damage == 'missing_quality':
        quality = []
    elif damage == 'failed_reject':
        quality.append({'severity': 'reject', 'status': 'failed'})
    elif damage == 'snapshot':
        refs[0]['iceberg_snapshot_id'] = 999
    elif damage == 'registry':
        registry['checksum'] = 'different'
    datasets['derived_objects'] = [
        {**registry, 'object_id': entry['object_id']}
        for entries in document['group_cache'].values() for entry in entries.values()
    ]
    runtime.tables = SimpleNamespace(
        get_meta_row=lambda key, _: registry if key[1] == 'derived_objects' else run,
        get_keyed_rows=lambda key, _: quality if key[1] == 'quality_results' else refs if key[1] == 'table_snapshot_ref' else [{}],
    )
    assert set(runtime._reusable_publications(document)) == ({'1', '2'} if damage is None else set())
