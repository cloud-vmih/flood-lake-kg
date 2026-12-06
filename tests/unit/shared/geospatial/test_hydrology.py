from dataclasses import replace

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from flashflood_data.shared.geospatial.hydrology import (
    RoutingGrid,
    RoutingPolicy,
    build_routing_artifact,
    load_routing_artifact,
    trace_flow_path,
)


def test_policy_rejects_nonmetric_and_unbounded_inputs():
    for kwargs in (
        {"resolution_m": float("nan")},
        {"max_cells": 0},
        {"metric_crs": "EPSG:4326"},
        {"algorithm_version": ""},
        {"vertical_unit": "feet"},
    ):
        with pytest.raises(ValueError):
            RoutingPolicy(**kwargs)


def grid(flow, valid=None):
    flow = np.array(flow)
    dem = np.arange(flow.size, dtype=float).reshape(flow.shape)
    return RoutingGrid(
        dem,
        dem.copy(),
        flow,
        np.ones(flow.shape),
        np.ones(flow.shape, dtype=bool) if valid is None else valid,
        from_origin(0, 90, 30, 30),
        "EPSG:32648",
    )


def test_trace_diagonal_length_cycle_nodata_and_boundary():
    result = trace_flow_path(grid([[2, 0, 0], [0, 2, 0], [0, 0, 0]]), (0, 0), (2, 2), 10)
    assert result.reached and result.length_m == pytest.approx(60 * 2**0.5)
    assert result.boundary_touched
    assert trace_flow_path(grid([[1, 16], [0, 0]]), (0, 0), (1, 1), 10).reason_code == "flow_cycle"
    assert (
        trace_flow_path(
            grid([[1, 1], [0, 0]], np.array([[True, False], [True, True]])), (0, 0), (1, 1), 10
        ).reason_code
        == "nodata"
    )
    assert (
        trace_flow_path(grid([[64, 0], [0, 0]]), (0, 0), (1, 1), 10).reason_code == "boundary_hit"
    )
    assert trace_flow_path(grid([[1, 4], [0, 0]]), (0, 0), (1, 1), 1).reason_code == "max_steps"


def source(tmp_path, values):
    path = tmp_path / "raw.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=values.shape[1],
        height=values.shape[0],
        count=1,
        dtype="float64",
        crs="EPSG:32648",
        transform=from_origin(500000, 2400000, 30, 30),
        nodata=-9999,
    ) as dst:
        dst.write(values, 1)
    return path


def test_preflight_before_backend_or_allocations(tmp_path):
    path = source(tmp_path, np.ones((5, 5)))
    with pytest.raises(ValueError, match="budget"):
        build_routing_artifact(
            [path],
            {"bounds": [500000, 2399850, 500150, 2400000]},
            RoutingPolicy(max_cells=10),
            tmp_path / "out",
        )


def test_artifact_conditioning_reuse_checksum_and_recovery(tmp_path):
    pytest.importorskip("pysheds")
    raw = np.array(
        [[9, 8, 7, 6, 5], [8, 7, 6, 5, 4], [7, 6, 0, 4, 3], [6, 5, 4, 4, 2], [5, 4, 3, 2, 1]],
        dtype=float,
    )
    path = source(tmp_path, raw)
    domain = {"bounds": [500000, 2399850, 500150, 2400000]}
    policy = RoutingPolicy()
    manifest = build_routing_artifact([path], domain, policy, tmp_path / "out")
    loaded = load_routing_artifact(manifest["manifest_uri"])
    np.testing.assert_array_equal(loaded.original_dem, raw)
    assert loaded.conditioned_dem[2, 2] > raw[2, 2]
    assert not np.shares_memory(loaded.original_dem, loaded.conditioned_dem)
    assert not loaded.original_dem.flags.writeable
    assert manifest["accumulation_scope"] == "local_to_domain"
    assert np.nanmax(loaded.flow_accumulation) > 1
    assert build_routing_artifact([path], domain, policy, tmp_path / "out") == manifest
    artifact = tmp_path / "out" / manifest["artifact_id"] / "original_metric_dem.tif"
    artifact.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        load_routing_artifact(manifest["manifest_uri"])
    with pytest.raises(ValueError, match="checksum"):
        build_routing_artifact([path], domain, policy, tmp_path / "out")
    # A builder crash before publication leaves no reusable manifest.
    artifact_dir = artifact.parent
    (artifact_dir / "manifest.json").unlink()
    rebuilt = build_routing_artifact([path], domain, policy, tmp_path / "out")
    assert load_routing_artifact(rebuilt["manifest_uri"]).original_dem[2, 2] == 0
    changed = build_routing_artifact(
        [path], domain, replace(policy, algorithm_version="v2"), tmp_path / "out"
    )
    assert changed["artifact_id"] != manifest["artifact_id"]


def test_pinned_source_checksum_and_vertical_metadata(tmp_path):
    path = source(tmp_path, np.ones((5, 5)))
    domain = {"bounds": [500000, 2399850, 500150, 2400000]}
    with pytest.raises(ValueError, match="checksum"):
        build_routing_artifact(
            [{"path": str(path), "sha256": "0" * 64}], domain, RoutingPolicy(), tmp_path / "out"
        )
    with rasterio.open(path, "r+") as dst:
        dst.update_tags(vertical_unit="feet")
    with pytest.raises(ValueError, match="unit mismatch"):
        build_routing_artifact([path], domain, RoutingPolicy(), tmp_path / "out")


def test_real_backend_flat_nodata_and_adjacent_tile_seam(tmp_path):
    pytest.importorskip("pysheds")
    raw = np.array(
        [
            [10, 9, 8, 7, 6, 5],
            [9, 8, 7, 6, 5, 4],
            [8, 7, 6, 6, 4, 3],
            [7, 6, 6, 6, 3, 2],
            [6, 5, 4, 3, 2, -9999],
        ],
        dtype=float,
    )
    paths = []
    for part in range(2):
        path = tmp_path / f"tile{part}.tif"
        with rasterio.open(
            path,
            "w",
            driver="GTiff",
            width=3,
            height=5,
            count=1,
            dtype="float64",
            crs="EPSG:32648",
            transform=from_origin(500000 + part * 90, 2400000, 30, 30),
            nodata=-9999,
        ) as dst:
            dst.write(raw[:, part * 3 : (part + 1) * 3], 1)
        paths.append(path)
    manifest = build_routing_artifact(
        paths, {"bounds": [500000, 2399850, 500180, 2400000]}, RoutingPolicy(), tmp_path / "out"
    )
    loaded = load_routing_artifact(manifest)
    assert np.isnan(loaded.original_dem[-1, -1])
    assert not loaded.valid_mask[-1, -1]
    np.testing.assert_allclose(loaded.original_dem[:-1], raw[:-1])
    assert loaded.conditioned_dem[2, 3] > loaded.original_dem[2, 3]
    for cell in zip(*np.nonzero(loaded.valid_mask)):
        result = trace_flow_path(loaded, cell, (-1, -1), max_steps=raw.size + 1)
        assert result.reason_code != "flow_cycle"
    assert manifest["accumulation_scope"] == "local_to_domain"


def test_artifact_concurrent_builders_publish_one_ready_result(tmp_path):
    pytest.importorskip("pysheds")
    from concurrent.futures import ThreadPoolExecutor

    path = source(tmp_path, np.arange(25, 0, -1, dtype=float).reshape(5, 5))
    domain = {"bounds": [500000, 2399850, 500150, 2400000]}
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(build_routing_artifact, [path], domain, RoutingPolicy(), tmp_path / "out")
            for _ in range(2)
        ]
        manifests = [future.result() for future in futures]
    assert manifests[0] == manifests[1]
    assert len(list((tmp_path / "out").glob("*/manifest.json"))) == 1
    load_routing_artifact(manifests[0])


def test_trace_flags_nodata_cut_adjacent_to_valid_path():
    valid = np.ones((5, 5), dtype=bool)
    valid[1, 2] = False
    flow = np.zeros((5, 5), dtype=int)
    flow[2, 1] = 1
    result = trace_flow_path(grid(flow, valid), (2, 1), (2, 2), 10)
    assert result.reached and result.boundary_touched


def test_same_pinned_input_extracted_to_new_path_reuses_artifact(tmp_path):
    pytest.importorskip("pysheds")
    import shutil

    original = source(tmp_path, np.arange(25, 0, -1, dtype=float).reshape(5, 5))
    copy = tmp_path / "another_extraction.tif"
    shutil.copyfile(original, copy)
    domain = {"bounds": [500000, 2399850, 500150, 2400000]}
    first = build_routing_artifact(
        [{"path": original, "object_id": "raw-revision-123"}],
        domain,
        RoutingPolicy(),
        tmp_path / "out",
    )
    second = build_routing_artifact(
        [{"path": copy, "object_id": "raw-revision-123"}], domain, RoutingPolicy(), tmp_path / "out"
    )
    assert first == second
    assert "path" not in first["inputs"][0]


def test_packed_raster_scale_offset_are_physical_elevations(tmp_path, monkeypatch):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from flashflood_data.shared.geospatial import hydrology as h

    source = tmp_path / "packed.tif"
    with rasterio.open(
        source,
        "w",
        driver="GTiff",
        width=5,
        height=5,
        count=1,
        dtype="int16",
        crs="EPSG:32648",
        transform=from_origin(0, 150, 30, 30),
    ) as dst:
        dst.write(np.full((5, 5), 100, dtype="int16"), 1)
        dst.scales = (0.1,)
        dst.offsets = (50.0,)
    monkeypatch.setattr(
        h,
        "_condition",
        lambda dem, valid, transform, crs, policy: (
            dem.copy(),
            np.ones(dem.shape, dtype="int16"),
            np.ones(dem.shape),
        ),
    )
    manifest = h.build_routing_artifact(
        [str(source)], {"bounds": [0, 0, 150, 150]}, h.RoutingPolicy(), tmp_path / "out"
    )
    grid = h.load_routing_artifact(manifest["manifest_uri"])
    assert np.allclose(grid.original_dem, 60)


def test_submillimetre_noise_does_not_split_a_routing_flat(tmp_path):
    pytest.importorskip("pysheds")
    raw = np.full((9, 9), 250.0)
    raw[1:8, 1:8] = 210.0
    raw[4, 8] = 209.0
    noisy = raw.copy()
    offsets = np.random.default_rng(35).integers(-2, 3, size=(7, 7))
    noisy[1:8, 1:8] += offsets * np.spacing(210.0)
    domain = {"bounds": [500000, 2399730, 500270, 2400000]}
    policy = RoutingPolicy()
    path = source(tmp_path, raw)
    clean = load_routing_artifact(build_routing_artifact([path], domain, policy, tmp_path / "out"))
    source(tmp_path, noisy)
    perturbed = load_routing_artifact(
        build_routing_artifact([path], domain, policy, tmp_path / "out")
    )

    np.testing.assert_array_equal(perturbed.original_dem, noisy)
    np.testing.assert_array_equal(perturbed.flow_direction, clean.flow_direction)
    assert trace_flow_path(perturbed, (4, 1), (4, 8)).reached
