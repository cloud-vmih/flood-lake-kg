"""Literal synthetic raster elevations exercise real bounded endpoint sampling."""

from datetime import UTC, datetime, timedelta

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin


def tile(
    tmp_path,
    name="dem",
    values=((100.0, 60.0), (0.0, -9999.0)),
    origin=(104.0, 22.0),
    crs="EPSG:4326",
):
    from flashflood_data.pipelines.silver_river.dem import DemTile

    path = tmp_path / f"{name}.DEM"
    data = np.asarray(values, dtype="float32")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=data.shape[1],
        height=data.shape[0],
        count=1,
        dtype="float32",
        crs=crs,
        transform=from_origin(*origin, 0.1, 0.1),
        nodata=-9999.0,
    ) as ds:
        ds.write(data, 1)
    return DemTile(
        name,
        str(path),
        1,
        (origin[0], origin[1] - 0.1 * data.shape[0], origin[0] + 0.1 * data.shape[1], origin[1]),
        "a" * 64,
    )


def row(**changes):
    return dict(
        river_reach_id="river:1",
        river_version="v1",
        length_km=1.0,
        upstream_lon=104.05,
        upstream_lat=21.95,
        downstream_lon=104.15,
        downstream_lat=21.95,
        **changes,
    )


def test_real_dem_samples_drop_and_slope_without_reading_entire_band(tmp_path, monkeypatch):
    from flashflood_data.pipelines.silver_river.dem import sample_reach_partition

    sample = next(iter(sample_reach_partition([row()], (tile(tmp_path),))))
    assert sample == ("river:1", "v1", 40.0, 0.04, "sampled")


@pytest.mark.parametrize(
    "up,down,status,drop",
    [
        ((104.05, 21.85), (104.05, 21.85), "sampled", 0.0),
        ((104.15, 21.95), (104.05, 21.95), "negative_drop", None),
        ((104.05, 21.95), (104.15, 21.85), "nodata", None),
        ((104.05, 21.95), (103.0, 21.95), "outside_coverage", None),
    ],
)
def test_missing_invalid_and_zero_are_distinct(tmp_path, up, down, status, drop):
    from flashflood_data.pipelines.silver_river.dem import sample_reach_partition

    r = row()
    r.update(upstream_lon=up[0], upstream_lat=up[1], downstream_lon=down[0], downstream_lat=down[1])
    sample = next(iter(sample_reach_partition([r], (tile(tmp_path),))))
    assert sample[4] == status
    assert sample[2] == drop
    assert sample[3] == (None if drop is None else drop / 1000)


def test_overlapping_inconsistent_tiles_are_not_silently_prioritized(tmp_path):
    from flashflood_data.pipelines.silver_river.dem import sample_reach_partition

    a = tile(tmp_path, "a")
    b = tile(tmp_path, "b", values=((110.0, 65.0), (0.0, -9999.0)))
    sample = next(iter(sample_reach_partition([row()], (a, b))))
    assert sample[2:] == (None, None, "ambiguous_overlap")


def test_io_failure_is_not_misclassified_as_nodata(tmp_path):
    from flashflood_data.pipelines.silver_river.dem import sample_reach_partition

    t = tile(tmp_path)
    __import__("pathlib").Path(t.object_uri).unlink()
    with pytest.raises(rasterio.errors.RasterioIOError):
        list(sample_reach_partition([row()], (t,)))


def test_selection_uses_available_parsed_revisions_and_binds_raw_identity():
    from flashflood_data.pipelines.silver_river.dem import select_dem_tiles

    now = datetime(2026, 11, 15, tzinfo=UTC)
    objects = [
        {
            "object_id": i,
            "asset_id": "tile1",
            "source_id": "cop_dem_glo30_2024_1",
            "status": "available",
            "retrieved_at": now,
            "first_seen_at": now + timedelta(hours=n),
            "checksum": "a" * 64,
            "object_uri": f"s3://raw/{i}.DEM",
        }
        for n, i in enumerate(["old", "new", "notparsed"])
    ]
    cover = [
        {
            "object_id": i,
            "band_or_layer": "band-1",
            "property": "elevation",
            "quality_status": "passed",
            "object_uri": f"s3://raw/{i}.DEM",
            "checksum": "a" * 64,
            "bbox_wgs84": [104, 21, 105, 22],
        }
        for i in ["old", "new"]
    ]
    assert [t.object_id for t in select_dem_tiles(cover, objects)] == ["new"]
    with pytest.raises(ValueError, match="selection"):
        select_dem_tiles(cover, objects, object_ids=("old",))
    cover[1]["checksum"] = "b" * 64
    with pytest.raises(ValueError, match="checksum"):
        select_dem_tiles(cover, objects)


def test_projected_raster_uses_wgs84_endpoints(tmp_path):
    from rasterio.warp import transform

    from flashflood_data.pipelines.silver_river.dem import DemTile, sample_reach_partition

    x, y = transform("EPSG:4326", "EPSG:3857", [104.05, 104.15], [21.95, 21.95])
    step = x[1] - x[0]
    p = tmp_path / "projected.tif"
    with rasterio.open(
        p,
        "w",
        driver="GTiff",
        height=1,
        width=2,
        count=1,
        dtype="float32",
        crs="EPSG:3857",
        transform=from_origin(x[0] - step / 2, y[0] + 500, step, 1000),
    ) as ds:
        ds.write(np.array([[100.0, 60.0]], dtype="float32"), 1)
    tile = DemTile("projected", str(p), 1, (104.0, 21.0, 105.0, 23.0), "a" * 64)
    assert next(sample_reach_partition([row()], (tile,)))[2:] == (40.0, 0.04, "sampled")


def test_different_adjacent_tiles_can_supply_each_endpoint(tmp_path):
    from flashflood_data.pipelines.silver_river.dem import sample_reach_partition

    a = tile(tmp_path, "left", values=((100.0,),), origin=(104.0, 22.0))
    b = tile(tmp_path, "right", values=((60.0,),), origin=(104.1, 22.0))
    assert next(sample_reach_partition([row()], (a, b)))[2:] == (40.0, 0.04, "sampled")


def test_raw_zip_disguised_as_dem_is_extracted_once_with_checksum(tmp_path):
    import hashlib
    import zipfile

    from flashflood_data.pipelines.silver_river.dem import DemTile, sample_reach_partition

    original = tile(tmp_path)
    archive = tmp_path / "provider.DEM"
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as out:
        out.write(original.object_uri, arcname="product/DEM/tile_DEM.tif")
    checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
    t = DemTile("zip", str(archive), 1, original.bbox_wgs84, checksum)
    assert next(sample_reach_partition([row()], (t,)))[2:] == (40.0, 0.04, "sampled")
    bad = DemTile("zip", str(archive), 1, original.bbox_wgs84, "b" * 64)
    with pytest.raises(ValueError, match="checksum"):
        list(sample_reach_partition([row()], (bad,)))


def test_spark_epoch_metadata_becomes_exact_aware_utc():
    from flashflood_data.pipelines.silver_river.dem import decode_dem_object_row

    record = decode_dem_object_row(
        {"object_id": "dem", "_retrieved_us": 0, "_first_seen_us": 123456}
    )
    assert record["retrieved_at"] == datetime(1970, 1, 1, tzinfo=UTC)
    assert record["first_seen_at"] == datetime(1970, 1, 1, 0, 0, 0, 123456, tzinfo=UTC)
    assert "_retrieved_us" not in record
    with pytest.raises(TypeError, match="epoch"):
        decode_dem_object_row({"object_id": "dem", "_retrieved_us": None, "_first_seen_us": 123456})


@pytest.mark.parametrize(
    "field,value",
    [
        ("checksum", ""),
        ("checksum", "x" * 64),
        ("object_uri", ""),
        ("object_uri", "https://unapproved.example/file"),
        ("property", "sand"),
    ],
)
def test_selection_rejects_missing_or_wrong_raw_identity(field, value):
    from flashflood_data.pipelines.silver_river.dem import select_dem_tiles

    now = datetime(2026, 11, 15, tzinfo=UTC)
    obj = {
        "object_id": "dem",
        "asset_id": "tile",
        "source_id": "cop_dem_glo30_2024_1",
        "status": "available",
        "retrieved_at": now,
        "first_seen_at": now,
        "checksum": "a" * 64,
        "object_uri": "s3://raw/tile.DEM",
    }
    coverage = {
        "object_id": "dem",
        "band_or_layer": "band-1",
        "property": "elevation",
        "quality_status": "passed",
        "checksum": "a" * 64,
        "object_uri": "s3://raw/tile.DEM",
        "bbox_wgs84": [104, 21, 105, 22],
    }
    coverage[field] = value
    if field in obj:
        obj[field] = value
    with pytest.raises(ValueError):
        select_dem_tiles([coverage], [obj])
