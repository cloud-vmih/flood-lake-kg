"""Bounded raster endpoint kernel; Spark owns geometry, topology and publication."""

from __future__ import annotations

import math
import os
import re
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

_UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10.


@dataclass(frozen=True)
class DemTile:
    object_id: str
    object_uri: str
    band: int
    bbox_wgs84: tuple[float, float, float, float]
    checksum: str


def select_dem_tiles(
    coverage_rows,
    source_objects,
    *,
    source_id="cop_dem_glo30_2024_1",
    band=1,
    object_ids=None,
    property_name="elevation",
):
    """Bind newest parsed revision of each provider asset to immutable Raw metadata."""
    coverage = {}
    for r in coverage_rows:
        if r["band_or_layer"] in (str(band), f"band-{band}") and r.get("quality_status") in (
            "passed",
            "warning",
        ):
            if r["object_id"] in coverage:
                raise ValueError("duplicate DEM raster coverage")
            coverage[r["object_id"]] = r
    grouped = {}
    for r in source_objects:
        if (
            r.get("source_id") != source_id
            or r.get("status") != "available"
            or r["object_id"] not in coverage
        ):
            continue
        key = (r["retrieved_at"], r.get("first_seen_at", r["retrieved_at"]))
        if any(t.tzinfo is None for t in key):
            raise ValueError("DEM revision times must be timezone aware")
        grouped.setdefault(r["asset_id"], []).append((key, r))
    selected = []
    for candidates in grouped.values():
        newest = max(key for key, _ in candidates)
        matches = [r for key, r in candidates if key == newest]
        if len(matches) != 1:
            raise ValueError("ambiguous DEM tile revision")
        obj = matches[0]
        raster = coverage[obj["object_id"]]
        checksum = obj.get("checksum")
        if not isinstance(checksum, str) or re.fullmatch("[0-9a-f]{64}", checksum) is None:
            raise ValueError("DEM checksum requires canonical SHA-256 identity")
        uri = obj.get("object_uri")
        if not isinstance(uri, str) or not uri.strip():
            raise ValueError("DEM URI identity must not be empty")
        parsed = urlsplit(uri)
        if parsed.scheme == "s3":
            valid = bool(
                parsed.netloc
                and parsed.path.strip("/")
                and not parsed.query
                and not parsed.fragment
            )
        elif parsed.scheme == "file":
            valid = parsed.netloc in ("", "localhost") and Path(unquote(parsed.path)).is_absolute()
        else:
            valid = not parsed.scheme and Path(uri).is_absolute()
        if not valid:
            raise ValueError("DEM URI must identify an immutable S3 object or local fixture")
        if raster.get("property") != property_name:
            raise ValueError(f"raster property must be {property_name}")
        if raster["checksum"] != obj["checksum"]:
            raise ValueError("DEM checksum differs from Raw metadata")
        if raster["object_uri"] != obj["object_uri"]:
            raise ValueError("DEM URI differs from Raw metadata")
        bounds = tuple(float(v) for v in raster["bbox_wgs84"])
        if (
            len(bounds) != 4
            or not all(math.isfinite(v) for v in bounds)
            or not bounds[0] < bounds[2]
            or not bounds[1] < bounds[3]
        ):
            raise ValueError("invalid DEM coverage bounds")
        selected.append(DemTile(obj["object_id"], obj["object_uri"], band, bounds, obj["checksum"]))
    selected = tuple(sorted(selected, key=lambda t: t.object_id))
    if object_ids is not None and (
        tuple(sorted(object_ids)) != tuple(t.object_id for t in selected)
    ):
        raise ValueError("DEM selection differs from planned objects")
    return selected


def decode_dem_object_row(raw):
    """Spark TimestampType collects naive local times; decode integer instants instead."""
    from datetime import datetime, timedelta

    row = raw.asDict() if hasattr(raw, "asDict") else dict(raw)
    for field, key in [("retrieved_at", "_retrieved_us"), ("first_seen_at", "_first_seen_us")]:
        value = row.pop(key)
        if not isinstance(value, int) or isinstance(value, bool):
            raise TypeError("DEM timestamp requires integer epoch microseconds")
        row[field] = datetime(1970, 1, 1, tzinfo=_UTC) + timedelta(microseconds=value)
    return row


def collect_dem_objects(frame):
    from pyspark.sql import functions as F

    selected = frame.select(
        "object_id",
        "asset_id",
        "source_id",
        "status",
        "checksum",
        "object_uri",
        F.unix_micros("retrieved_at").alias("_retrieved_us"),
        F.unix_micros("first_seen_at").alias("_first_seen_us"),
    )
    return [decode_dem_object_row(row) for row in selected.toLocalIterator()]


def _raw_stream(uri, endpoint):
    """Use the shared SigV4 key derivation; stream an archive without collecting bytes."""
    import hashlib
    import hmac
    import urllib.request
    from datetime import datetime
    from urllib.parse import quote

    from flashflood_data.shared.spark.manifest import _signing_key, manifest_key

    target = urlsplit(endpoint or "")
    if target.scheme not in ("http", "https") or not target.netloc:
        raise ValueError("S3 DEM archives require a valid MinIO endpoint")
    path = "/" + "/".join(quote(part, safe="-_.~") for part in manifest_key(uri).split("/"))
    now = datetime.now(_UTC)
    date, stamp = now.strftime("%Y%m%d"), now.strftime("%Y%m%dT%H%M%SZ")
    region = os.environ.get("AWS_REGION", "us-east-1")
    payload = hashlib.sha256(b"").hexdigest()
    headers = f"host:{target.netloc}\nx-amz-content-sha256:{payload}\nx-amz-date:{stamp}\n"
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = f"GET\n{path}\n\n{headers}\n{signed}\n{payload}"
    scope = f"{date}/{region}/s3/aws4_request"
    message = (
        f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    )
    secret = os.environ["AWS_SECRET_ACCESS_KEY"]
    signature = hmac.new(
        _signing_key(secret, date, region), message.encode(), hashlib.sha256
    ).hexdigest()
    auth = f"AWS4-HMAC-SHA256 Credential={os.environ['AWS_ACCESS_KEY_ID']}/{scope}, SignedHeaders={signed}, Signature={signature}"
    request = urllib.request.Request(
        f"{target.scheme}://{target.netloc}{path}",
        headers={"Authorization": auth, "x-amz-content-sha256": payload, "x-amz-date": stamp},
    )
    return urllib.request.urlopen(request, timeout=60)


def _open_dem(tile, endpoint, stack):
    """GeoTIFF range-read first; provider ZIPs spool/extract on disk once per partition."""
    import hashlib
    import shutil
    import tempfile
    import zipfile
    from pathlib import Path, PurePosixPath

    import rasterio

    uri = tile.object_uri
    if uri.startswith("file://"):
        uri = unquote(urlsplit(uri).path)
    try:
        return stack.enter_context(rasterio.open(uri))
    except rasterio.errors.RasterioIOError:
        if not uri.startswith("s3://") and not zipfile.is_zipfile(uri):
            raise
        scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="river-dem-")))
        archive = scratch / "provider.zip"
        digest = hashlib.sha256()
        total = 0
        with (
            (
                _raw_stream(uri, endpoint) if uri.startswith("s3://") else Path(uri).open("rb")
            ) as source,
            archive.open("wb") as destination,
        ):
            while chunk := source.read(1024 * 1024):
                total += len(chunk)
                if total > 1024**3:
                    raise ValueError("DEM archive exceeds bounded scratch limit")
                digest.update(chunk)
                destination.write(chunk)
        if digest.hexdigest() != tile.checksum:
            raise ValueError("DEM archive checksum mismatch")
        with zipfile.ZipFile(archive) as bundle:
            if any(
                PurePosixPath(m.filename).is_absolute() or ".." in PurePosixPath(m.filename).parts
                for m in bundle.infolist()
            ):
                raise ValueError("unsafe DEM archive member")
            members = [m for m in bundle.infolist() if m.filename.lower().endswith("_dem.tif")]
            if len(members) != 1:
                raise ValueError("DEM archive must contain exactly one DEM TIFF")
            member = members[0]
            if (
                member.file_size > 1024**3
                or shutil.disk_usage(scratch).free < member.file_size + 16 * 1024**2
            ):
                raise ValueError("insufficient bounded DEM scratch capacity")
            target = scratch / "elevation.tif"
            with bundle.open(member) as data, target.open("wb") as output:
                shutil.copyfileobj(data, output, length=1024 * 1024)
        return stack.enter_context(rasterio.open(target))


def sample_reach_partition(rows, tiles, *, endpoint=None):
    """Read only endpoint pixels; cap GDAL cache and close readers per partition."""
    import numpy as np
    import rasterio
    from rasterio.warp import transform
    from rasterio.windows import Window

    options = {"GDAL_CACHEMAX": 32 * 1024 * 1024, "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR"}
    if endpoint:
        parsed = urlsplit(endpoint)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError("DEM endpoint must be absolute HTTP(S)")
        options.update(
            AWS_S3_ENDPOINT=parsed.netloc,
            AWS_HTTPS="YES" if parsed.scheme == "https" else "NO",
            AWS_VIRTUAL_HOSTING="FALSE",
            AWS_REGION=os.environ.get("AWS_REGION", "us-east-1"),
        )
    with ExitStack() as stack:
        stack.enter_context(rasterio.Env(**options))
        readers = {}

        def sample(lon, lat):
            candidates = []
            covered = False
            for tile in tiles:
                x0, y0, x1, y1 = tile.bbox_wgs84
                if not x0 <= lon <= x1 or not y0 <= lat <= y1:
                    continue
                if tile.object_id not in readers:
                    ds = _open_dem(tile, endpoint, stack)
                    if ds.crs is None or tile.band < 1 or tile.band > ds.count:
                        raise ValueError("DEM CRS/band missing")
                    readers[tile.object_id] = ds
                ds = readers[tile.object_id]
                x, y = transform("EPSG:4326", ds.crs, [lon], [lat])
                ri, ci = ds.index(x[0], y[0])
                if not (0 <= ri < ds.height and 0 <= ci < ds.width):
                    continue
                covered = True
                value = ds.read(tile.band, window=Window(ci, ri, 1, 1), masked=True)[0, 0]
                if np.ma.is_masked(value) or not math.isfinite(float(value)):
                    continue
                value = float(value) * ds.scales[tile.band - 1] + ds.offsets[tile.band - 1]
                if math.isfinite(value):
                    candidates.append(value)
            if not candidates:
                return None, "nodata" if covered else "outside_coverage"
            if max(candidates) - min(candidates) > 1e-6:
                return None, "ambiguous_overlap"
            return candidates[0], "sampled"

        for raw in rows:
            r = raw.asDict() if hasattr(raw, "asDict") else raw
            coords = [
                r[k] for k in ("upstream_lon", "upstream_lat", "downstream_lon", "downstream_lat")
            ]
            if any(v is None or not math.isfinite(v) for v in coords):
                yield r["river_reach_id"], r["river_version"], None, None, "unsupported_geometry"
                continue
            length = float(r["length_km"]) * 1000
            if not math.isfinite(length) or length <= 0:
                raise ValueError("DEM sampling requires positive reach length")
            up, us = sample(*coords[:2])
            down, ds = sample(*coords[2:])
            status = us if us != "sampled" else ds
            drop = None
            slope = None
            if status == "sampled":
                if up < down:
                    status = "negative_drop"
                else:
                    drop = up - down
                    slope = drop / length
            yield r["river_reach_id"], r["river_version"], drop, slope, status


def enrich_edges_with_dem(reaches, edges, tiles, config):
    """Sedona extracts provider-oriented endpoints; native raster kernel samples them."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    if not tiles:
        return (
            edges.withColumn("_topology_quality_status", F.col("quality_status"))
            .withColumn("_dem_status", F.lit("no_dem_tiles"))
            .withColumn("quality_status", F.lit("warning"))
            .withColumn("dem_path_length_m", F.lit(None).cast("double"))
            .withColumn("hydraulic_method", F.lit("endpoint_pixel"))
            .withColumn("hydraulic_quality_status", F.lit("unavailable"))
            .withColumn("hydraulic_reason_code", F.col("_dem_status"))
            .withColumn("hydrology_artifact_id", F.lit(None).cast("string"))
        )

    pts = reaches.select(
        "river_reach_id",
        "river_version",
        "length_km",
        F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_g"),
    )
    pts = pts.withColumn("_merged", F.expr("ST_LineMerge(_g)"))
    pts = pts.withColumn(
        "_first",
        F.expr(
            "CASE WHEN ST_GeometryType(_g) IN ('ST_MultiLineString','MultiLineString') THEN ST_GeometryN(_g,0) ELSE _g END"
        ),
    )
    pts = pts.withColumn(
        "_last",
        F.expr(
            "CASE WHEN ST_GeometryType(_g) IN ('ST_MultiLineString','MultiLineString') THEN ST_GeometryN(_g,ST_NumGeometries(_g)-1) ELSE _g END"
        ),
    )
    pts = pts.withColumn("_up", F.expr("ST_StartPoint(_first)")).withColumn(
        "_down", F.expr("ST_EndPoint(_last)")
    )
    pts = pts.withColumn(
        "_usable",
        F.expr(
            "ST_GeometryType(_merged) IN ('ST_LineString','LineString') AND ((ST_Equals(_up,ST_StartPoint(_merged)) AND ST_Equals(_down,ST_EndPoint(_merged))) OR (ST_Equals(_down,ST_StartPoint(_merged)) AND ST_Equals(_up,ST_EndPoint(_merged))))"
        ),
    )
    points = pts.select(
        "river_reach_id",
        "river_version",
        "length_km",
        *[
            F.when(F.col("_usable"), F.expr(expr)).alias(name)
            for name, expr in [
                ("upstream_lon", "ST_X(_up)"),
                ("upstream_lat", "ST_Y(_up)"),
                ("downstream_lon", "ST_X(_down)"),
                ("downstream_lat", "ST_Y(_down)"),
            ]
        ],
    )
    endpoint = os.environ.get("MINIO_ENDPOINT")
    schema = StructType(
        [
            StructField("river_reach_id", StringType(), False),
            StructField("river_version", StringType(), False),
            StructField("_drop", DoubleType()),
            StructField("_slope", DoubleType()),
            StructField("_dem_status", StringType(), False),
        ]
    )
    sampled = reaches.sparkSession.createDataFrame(
        points.repartition(config.dem_sampling_partitions).rdd.mapPartitions(
            lambda rows: sample_reach_partition(rows, tiles, endpoint=endpoint)
        ),
        schema,
    )
    sampled = sampled.withColumnRenamed("river_reach_id", "upstream_reach_id")
    edges = edges.withColumn("_topology_quality_status", F.col("quality_status"))
    joined = edges.drop("elevation_drop_m", "channel_slope_m_m").join(
        sampled, ["upstream_reach_id", "river_version"], "left"
    )
    return (
        joined.withColumn("elevation_drop_m", F.col("_drop"))
        .withColumn("channel_slope_m_m", F.col("_slope"))
        .withColumn(
            "quality_status",
            F.when(
                (F.col("quality_status") == "warning")
                | (F.coalesce(F.col("_dem_status"), F.lit("missing")) != "sampled"),
                "warning",
            ).otherwise("passed"),
        )
        .withColumn("dem_path_length_m", F.lit(None).cast("double"))
        .withColumn("hydraulic_method", F.lit("endpoint_pixel"))
        .withColumn(
            "hydraulic_quality_status",
            F.when(F.col("_dem_status") == "sampled", "passed").otherwise("warning"),
        )
        .withColumn(
            "hydraulic_reason_code", F.when(F.col("_dem_status") != "sampled", F.col("_dem_status"))
        )
        .withColumn("hydrology_artifact_id", F.lit(None).cast("string"))
        .drop("_drop", "_slope")
    )
