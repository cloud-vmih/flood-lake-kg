"""Numerical contracts for basin-scale hydrography predictors."""

from __future__ import annotations

import hashlib

import geopandas as gpd
import pytest
from shapely.geometry import LineString, box

from flashflood_data.pipelines.silver_static_features.hydrology import derive_hydrology_features


@pytest.fixture
def basin() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {"HYBAS_ID": [31]}, geometry=[box(500_000, 0, 501_000, 800)], crs="EPSG:32648"
    )


@pytest.fixture
def rivers() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        geometry=[
            LineString([(500_000, 200), (501_000, 200)]),
            LineString([(500_000, 600), (501_000, 600)]),
        ],
        crs="EPSG:32648",
    )


def test_drainage_density_is_length_over_area(
    rivers: gpd.GeoDataFrame, basin: gpd.GeoDataFrame
) -> None:
    """Changing river length or basin area changes drainage density in km/km²."""
    result = derive_hydrology_features(rivers, basin, dem_path=None, basinatlas=None)

    assert result.loc[0, "HYBAS_ID"] == 31
    assert result.loc[0, "drainage_density_km_per_km2"] == pytest.approx(2.5)
    assert result.loc[0, "river_length_km"] == pytest.approx(2.0)
    assert result.loc[0, "river_reach_count"] == 2


def test_hydrology_requires_configured_basinatlas_fields(
    rivers: gpd.GeoDataFrame, basin: gpd.GeoDataFrame
) -> None:
    """A silently partial BasinATLAS join would make its provenance untrustworthy."""
    incomplete = basin[["HYBAS_ID", "geometry"]].copy()

    with pytest.raises(ValueError, match="BasinATLAS is missing required fields"):
        derive_hydrology_features(rivers, basin, dem_path=None, basinatlas=incomplete)


def test_hydrology_rejects_nonfinite_basinatlas_values(
    rivers: gpd.GeoDataFrame, basin: gpd.GeoDataFrame
) -> None:
    """Infinite baseline fields must be rejected before any Parquet writer runs."""
    from flashflood_data.pipelines.silver_static_features.config import load_feature_config

    atlas = basin.copy()
    for field in load_feature_config().basinatlas_fields:
        atlas[field] = 1.0
    atlas.loc[0, "pre_mm_syr"] = float("inf")

    with pytest.raises(ValueError, match="nonfinite BasinATLAS"):
        derive_hydrology_features(rivers, basin, dem_path=None, basinatlas=atlas)


@pytest.fixture
def routing_artifact(tmp_path, monkeypatch):
    """Build real checksummed files; conditioning physics is tested by the kernel suite."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from flashflood_data.shared.geospatial import hydrology

    source = tmp_path / "dem.tif"
    with rasterio.open(
        source,
        "w",
        driver="GTiff",
        width=12,
        height=10,
        count=1,
        dtype="float64",
        crs="EPSG:32648",
        transform=from_origin(499900, 900, 100, 100),
    ) as dataset:
        dataset.write(np.ones((10, 12)), 1)
    monkeypatch.setattr(
        hydrology,
        "_condition",
        lambda dem, valid, transform, crs, policy: (
            dem.copy(),
            np.ones(dem.shape, dtype="int16"),
            np.ones(dem.shape),
        ),
    )
    return hydrology.build_routing_artifact(
        [source],
        {"bounds": [499900, -100, 501100, 900]},
        hydrology.RoutingPolicy(resolution_m=100),
        tmp_path / "artifacts",
    )


def diagnostic(artifact, reach_id, coordinates, drop=10.0, **changes):
    length = LineString(coordinates).length
    return {
        "river_reach_id": reach_id,
        "matching_signature": "selected-matching-signature",
        "hydraulic_method": "dem_d8_topology_snap_v1",
        "hydraulic_quality_status": "passed",
        "hydrology_artifact_id": artifact["artifact_id"],
        "elevation_drop_m": drop,
        "dem_path_length_m": length,
        "path_coordinates": coordinates,
        **changes,
    }


def derive_routed(rivers, basin, artifact, diagnostics, **changes):
    import pandas as pd

    geometries = (
        dict(zip(rivers.river_reach_id, rivers.geometry)) if "river_reach_id" in rivers else {}
    )
    diagnostics = [dict(record) for record in diagnostics]
    for record in diagnostics:
        geometry = geometries.get(record["river_reach_id"])
        if geometry is not None:
            record.setdefault("source_geometry_sha256", hashlib.sha256(geometry.wkb).hexdigest())
            record.setdefault("source_geometry_crs", rivers.crs.to_string())
    return derive_hydrology_features(
        rivers,
        basin,
        gradient_method="dem_d8_topology_snap_v1",
        routing_artifact=artifact,
        expected_routing_signature=artifact["signature"],
        expected_matching_signature="selected-matching-signature",
        reach_diagnostics=pd.DataFrame(diagnostics),
        **changes,
    )


def test_routed_gradient_uses_accepted_path_lengths_only(basin, routing_artifact):
    """Rejecting diagnostics must remove their lengths from the slope denominator."""
    lines = [LineString([(500100, y), (500900, y)]) for y in range(100, 701, 100)]
    rivers = gpd.GeoDataFrame({"river_reach_id": list(range(7))}, geometry=lines, crs="EPSG:32648")
    paths = [list(line.coords) for line in lines]
    diagnostics = [
        diagnostic(routing_artifact, 0, paths[0], drop=8),
        diagnostic(routing_artifact, 1, [(500100, 200), (500500, 250), (500900, 200)], drop=16),
        diagnostic(routing_artifact, 2, paths[2], drop=-8),
        diagnostic(routing_artifact, 3, paths[3], hydraulic_quality_status="warning"),
        diagnostic(routing_artifact, 4, paths[4], hydrology_artifact_id="unproven"),
        diagnostic(routing_artifact, 5, paths[5], path_coordinates=None),
        # Reach 6 intentionally has no diagnostics.
    ]
    result = derive_routed(rivers, basin, routing_artifact, diagnostics).iloc[0]
    expected_length = 800 + LineString(diagnostics[1]["path_coordinates"]).length
    assert result.stream_gradient_m_per_m == pytest.approx(24 / expected_length)
    assert result.stream_gradient_valid_reach_count == 2
    assert result.stream_gradient_rejected_reach_count == 5
    assert result.stream_gradient_abs_applied_reach_count == 0
    assert result.stream_gradient_method == "dem_d8_topology_snap_v1"
    assert result.stream_gradient_matching_signature == "selected-matching-signature"


def test_routed_gradient_excludes_partial_reaches_and_paths_outside_basin(basin, routing_artifact):
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1, 2]},
        geometry=[
            LineString([(499950, 200), (500900, 200)]),
            LineString([(500100, 300), (500900, 300)]),
        ],
        crs="EPSG:32648",
    )
    diagnostics = [
        diagnostic(routing_artifact, 1, list(rivers.geometry.iloc[0].coords)),
        diagnostic(routing_artifact, 2, [(500100, 300), (500500, 850), (500900, 300)]),
    ]
    result = derive_routed(rivers, basin, routing_artifact, diagnostics).iloc[0]
    assert result.stream_gradient_valid_reach_count == 0
    assert result.stream_gradient_rejected_reach_count == 2
    assert result.stream_gradient_boundary_rejected_reach_count == 2
    assert result.river_length_km == pytest.approx(1.7)
    assert result.stream_gradient_m_per_m != result.stream_gradient_m_per_m


def test_routed_gradient_requires_verified_matching_artifact(basin, rivers, routing_artifact):
    import pandas as pd

    with pytest.raises(ValueError, match="signature"):
        derive_hydrology_features(
            rivers,
            basin,
            gradient_method="dem_d8_topology_snap_v1",
            routing_artifact=routing_artifact,
            expected_routing_signature="wrong",
            reach_diagnostics=pd.DataFrame(),
        )
    raster = __import__("pathlib").Path(routing_artifact["manifest_uri"]).parent / "valid_mask.tif"
    raster.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        derive_routed(rivers, basin, routing_artifact, [])


def test_legacy_abs_gradient_remains_explicit(basin, tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    path = tmp_path / "rising.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=10,
        height=8,
        count=1,
        dtype="float64",
        crs="EPSG:32648",
        transform=from_origin(500000, 800, 100, 100),
    ) as dataset:
        dataset.write(np.tile(np.arange(10.0), (8, 1)), 1)
    rivers = gpd.GeoDataFrame(
        geometry=[LineString([(500050, 350), (500950, 350)])], crs="EPSG:32648"
    )
    result = derive_hydrology_features(rivers, basin, dem_path=path).iloc[0]
    assert result.stream_gradient_m_per_m == pytest.approx(0.01)
    assert result.stream_gradient_reversed_reach_count == 1
    assert result.stream_gradient_abs_applied_reach_count == 1
    assert result.stream_gradient_method == "legacy_endpoint_abs_v1"


@pytest.mark.parametrize(
    "changes",
    [
        {"hydraulic_method": "endpoint_abs"},
        {"dem_path_length_m": 0},
        {"dem_path_length_m": 100},
        {"elevation_drop_m": float("nan")},
        {"path_coordinates": [(float("nan"), 200), (500900, 200)]},
    ],
)
def test_routed_gradient_rejects_unapproved_or_inconsistent_metrics(
    basin, routing_artifact, changes
):
    coordinates = [(500100, 200), (500900, 200)]
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1]}, geometry=[LineString(coordinates)], crs="EPSG:32648"
    )
    result = derive_routed(
        rivers,
        basin,
        routing_artifact,
        [diagnostic(routing_artifact, 1, coordinates, **changes)],
    ).iloc[0]
    assert result.stream_gradient_valid_reach_count == 0
    assert result.stream_gradient_rejected_reach_count == 1
    assert result.stream_gradient_m_per_m != result.stream_gradient_m_per_m


def test_routed_gradient_does_not_choose_duplicate_diagnostics(basin, routing_artifact):
    coordinates = [(500100, 200), (500900, 200)]
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1]}, geometry=[LineString(coordinates)], crs="EPSG:32648"
    )
    record = diagnostic(routing_artifact, 1, coordinates)
    with pytest.raises(ValueError, match="unique"):
        derive_routed(rivers, basin, routing_artifact, [record, record])


@pytest.mark.parametrize(
    "field",
    [
        "hydraulic_method",
        "hydraulic_quality_status",
        "hydrology_artifact_id",
    ],
)
def test_routed_gradient_excludes_nullable_provenance(basin, routing_artifact, field):
    import pandas as pd

    coordinates = [(500100, 200), (500900, 200)]
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1]}, geometry=[LineString(coordinates)], crs="EPSG:32648"
    )
    result = derive_routed(
        rivers,
        basin,
        routing_artifact,
        [diagnostic(routing_artifact, 1, coordinates, **{field: pd.NA})],
    ).iloc[0]
    assert result.stream_gradient_valid_reach_count == 0
    assert result.stream_gradient_rejected_reach_count == 1


def test_routed_gradient_includes_physical_flat_warning_in_denominator(basin, routing_artifact):
    paths = [[(500100, 200), (500900, 200)], [(500100, 300), (500900, 300)]]
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1, 2]},
        geometry=[LineString(path) for path in paths],
        crs="EPSG:32648",
    )
    result = derive_routed(
        rivers,
        basin,
        routing_artifact,
        [
            diagnostic(routing_artifact, 1, paths[0], drop=8),
            diagnostic(
                routing_artifact,
                2,
                paths[1],
                drop=0,
                hydraulic_quality_status="warning",
                hydraulic_reason_code="flat_or_waterbody",
            ),
        ],
        allow_flat_gradients=True,
    ).iloc[0]
    assert result.stream_gradient_flat_policy == "include_approved_zero_warning_v1"
    assert result.stream_gradient_m_per_m == pytest.approx(8 / 1600)
    assert result.stream_gradient_valid_reach_count == 2
    assert result.stream_gradient_flat_reach_count == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"matching_signature": "old-revision-or-policy"},
        {
            "source_geometry_sha256": hashlib.sha256(
                LineString([(500100, 210), (500900, 210)]).wkb
            ).hexdigest()
        },
        {"source_geometry_crs": "EPSG:4326"},
        {"source_geometry_crs": None},
    ],
)
def test_routed_gradient_excludes_stale_revision_geometry_or_policy(
    basin, routing_artifact, changes
):
    coordinates = [(500100, 200), (500900, 200)]
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1]}, geometry=[LineString(coordinates)], crs="EPSG:32648"
    )
    result = derive_routed(
        rivers, basin, routing_artifact, [diagnostic(routing_artifact, 1, coordinates, **changes)]
    ).iloc[0]
    assert result.stream_gradient_valid_reach_count == 0
    assert result.stream_gradient_rejected_reach_count == 1


def test_routed_gradient_excludes_flat_warning_by_default(basin, routing_artifact):
    coordinates = [(500100, 200), (500900, 200)]
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1]}, geometry=[LineString(coordinates)], crs="EPSG:32648"
    )
    result = derive_routed(
        rivers,
        basin,
        routing_artifact,
        [
            diagnostic(
                routing_artifact,
                1,
                coordinates,
                drop=0,
                hydraulic_quality_status="warning",
                hydraulic_reason_code="flat_or_waterbody",
            )
        ],
    ).iloc[0]
    assert result.stream_gradient_valid_reach_count == 0
    assert result.stream_gradient_rejected_reach_count == 1


@pytest.mark.parametrize("allow_flat", [False, True])
def test_routed_gradient_does_not_silently_promote_flat_zero_to_passed(
    basin, routing_artifact, allow_flat
):
    coordinates = [(500100, 200), (500900, 200)]
    rivers = gpd.GeoDataFrame(
        {"river_reach_id": [1]}, geometry=[LineString(coordinates)], crs="EPSG:32648"
    )
    result = derive_routed(
        rivers,
        basin,
        routing_artifact,
        [diagnostic(routing_artifact, 1, coordinates, drop=0)],
        allow_flat_gradients=allow_flat,
    ).iloc[0]
    assert result.stream_gradient_valid_reach_count == 0
