"""Selective invalidation and verified reuse, independent of table-wide snapshots."""

from copy import deepcopy
from hashlib import sha256
from pathlib import Path

import pytest
from shapely.geometry import box

from flashflood_data.pipelines.silver_static_features.group_cache import (
    CACHE_GROUPS,
    StaticGroupCache,
    dependency_identity,
    dependency_signature,
)
from flashflood_data.pipelines.silver_static_features.pipeline_config import (
    load_static_feature_pipeline_config,
)
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.staging import StagingConflict

ROOT = Path(__file__).resolve().parents[4]


class Store:
    def __init__(self):
        self.data = {}
        self.uploads = 0

    def exists(self, key):
        return key in self.data

    def read(self, key):
        return self.data[key]

    def sha256(self, key):
        return sha256(self.data[key]).hexdigest()

    def upload(self, path, key, metadata):
        self.uploads += 1
        self.data[key] = path.read_bytes()


def fixture():
    config = load_static_feature_pipeline_config(ROOT / "config/pipelines/silver/basin_static_features.yaml")
    objects = {name: {"object_id": name, "checksum": sha256(name.encode()).hexdigest(),
                      "size_bytes": 100, "object_uri": f"s3://raw/{name}.tif"}
               for name in ("dem", "soil", "landcover", "atlas")}
    basin = {
        "basin_id": "1", "basin_version": "v1", "geometry_hex": box(103, 21, 103.1, 21.1).wkb.hex(),
        "dem_object_ids": ["dem"], "atlas": {"fields": {"ele_mt_sav": 100}},
        "extra_inputs": [{"group": name, "object_id": name} for name in ("soil", "landcover", "atlas")],
    }
    return {"objects": objects}, basin, config


def signatures(document, basin, config):
    return {group: dependency_signature(dependency_identity(document, basin, group, config)) for group in CACHE_GROUPS}


def test_soil_revision_dirties_only_soil_for_the_affected_basin():
    document, basin, config = fixture()
    before = signatures(document, basin, config)
    unaffected = deepcopy(basin)
    unaffected["basin_id"] = "2"
    unaffected_before = signatures(document, unaffected, config)
    revised = deepcopy(document["objects"]["soil"])
    revised.update(object_id="soil-revised", checksum="a" * 64)
    document["objects"]["soil-revised"] = revised
    basin["extra_inputs"][0]["object_id"] = "soil-revised"
    after = signatures(document, basin, config)
    assert {group for group in before if before[group] != after[group]} == {"soil"}
    assert signatures(document, unaffected, config) == unaffected_before


def test_snapshot_and_dq_threshold_changes_reuse_metrics_but_geometry_does_not():
    document, basin, config = fixture()
    before = signatures(document, basin, config)
    document["snapshots"] = [{"table": "meta.source_objects", "snapshot_id": 999}]
    assert signatures(document, basin, config) == before
    assert signatures(document, basin, config.model_copy(update={"min_valid_coverage_fraction": 1.0})) == before
    basin["geometry_hex"] = box(103, 21, 103.2, 21.1).wkb.hex()
    assert all(value != before[group] for group, value in signatures(document, basin, config).items())


def test_resolution_change_invalidates_terrain_only():
    document, basin, config = fixture()
    before = signatures(document, basin, config)
    after = signatures(document, basin, config.model_copy(update={"terrain_resolution_m": 60}))
    assert {group for group in before if before[group] != after[group]} == {"terrain"}


def test_committed_cache_reuses_identical_metrics_and_original_snapshot_evidence():
    document, basin, config = fixture()
    identity = dependency_identity(document, basin, "terrain", config)
    store = Store()
    cache = StaticGroupCache(store)
    original = cache.save(identity, {"dem_coverage_fraction": .2, "elevation_mean_m": None},
                          (PinnedSnapshot("silver.dim_basin", 1),))
    loaded = cache.load(identity)
    assert loaded == original
    assert loaded.metrics == {"dem_coverage_fraction": .2, "elevation_mean_m": None}  # No fill/approval.
    count = store.uploads
    retried = cache.save(identity, loaded.metrics, (PinnedSnapshot("silver.dim_basin", 2),))
    assert retried.manifest.input_snapshots == (PinnedSnapshot("silver.dim_basin", 1),)
    assert retried.object_id == original.object_id
    assert store.uploads == count


def test_corrupt_cache_is_not_used_or_silently_overwritten():
    document, basin, config = fixture()
    identity = dependency_identity(document, basin, "terrain", config)
    store = Store()
    cache = StaticGroupCache(store)
    saved = cache.save(identity, {"elevation_mean_m": 10}, (PinnedSnapshot("silver.dim_basin", 1),))
    key = saved.dataset.uri.removeprefix("s3://")
    store.data[key] = b"corrupt"
    with pytest.raises(StagingConflict, match="checksum"):
        cache.load(identity)
    with pytest.raises(StagingConflict, match="different metrics"):
        cache.save(identity, saved.metrics, (PinnedSnapshot("silver.dim_basin", 1),))
    assert store.data[key] == b"corrupt"


def test_same_dependencies_with_nondeterministic_results_are_rejected():
    document, basin, config = fixture()
    identity = dependency_identity(document, basin, "terrain", config)
    cache = StaticGroupCache(Store())
    cache.save(identity, {"elevation_mean_m": 10}, (PinnedSnapshot("silver.dim_basin", 1),))
    with pytest.raises(StagingConflict, match="different metrics"):
        cache.save(identity, {"elevation_mean_m": 11}, (PinnedSnapshot("silver.dim_basin", 1),))
