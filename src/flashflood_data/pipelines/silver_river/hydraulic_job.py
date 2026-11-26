"""Prepare bounded hydrology in one Spark worker; exchange only artifact references."""

from __future__ import annotations

import hashlib
import json
import math
import os
import tempfile
from contextlib import ExitStack
from dataclasses import asdict, replace
from pathlib import Path
from urllib.parse import unquote, urlsplit

from flashflood_data.pipelines.silver_river.dem import DemTile, _open_dem, _raw_stream

METHOD = "dem_d8_topology_snap_v1"
ARTIFACT_ROOT = "/opt/flashflood/spark-checkpoints/river-hydrology"
_METRICS = ("elevation_drop_m", "channel_slope_m_m", "dem_path_length_m")
_LABELS = (
    "hydraulic_method",
    "hydraulic_quality_status",
    "hydraulic_reason_code",
    "hydrology_artifact_id",
)


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def domain_preflight(bbox, policy):
    """Reject native memory/cell excess before any archive download or extraction."""
    from rasterio.warp import transform_bounds

    bounds = transform_bounds("EPSG:4326", policy.metric_crs, *bbox, densify_pts=21)
    width = math.ceil((bounds[2] - bounds[0]) / policy.resolution_m)
    height = math.ceil((bounds[3] - bounds[1]) / policy.resolution_m)
    cells = width * height
    estimate = math.ceil(cells * policy.memory_bytes_per_cell * policy.memory_headroom)
    native_cap = int(os.environ.get("FLASHFLOOD_HYDROLOGY_NATIVE_MAX_BYTES", str(128 * 1024**2)))
    if native_cap <= 0:
        raise ValueError("native hydrology resource budget requires a positive worker cap")
    if cells > policy.max_cells or estimate > min(policy.max_memory_bytes, native_cap):
        raise ValueError(
            f"native hydrology resource budget exceeded: {cells} cells, {estimate} array bytes; "
            f"policy limit {policy.max_memory_bytes}, worker limit {native_cap}"
        )
    return {
        "bounds": list(bounds),
        "crs": policy.metric_crs,
        "upstream_complete": policy.domain_complete,
    }


def local_dem_source(tile, endpoint, stack):
    """Verify Raw bytes, materialize remote objects, then reuse the archive reader."""
    uri = tile.object_uri
    if uri.startswith("s3://"):
        scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="river-raw-")))
        path = scratch / "provider.DEM"
        source = _raw_stream(uri, endpoint)
    else:
        path = Path(unquote(urlsplit(uri).path) if uri.startswith("file://") else uri)
        source = path.open("rb")
    digest, total = hashlib.sha256(), 0
    with source:
        output = stack.enter_context(path.open("wb")) if uri.startswith("s3://") else None
        while chunk := source.read(1024 * 1024):
            total += len(chunk)
            if total > 1024**3:
                raise ValueError("DEM Raw object exceeds bounded scratch limit")
            digest.update(chunk)
            if output is not None:
                output.write(chunk)
        if output is not None:
            output.close()
    if digest.hexdigest() != tile.checksum:
        raise ValueError("DEM Raw checksum mismatch")
    if tile.band != 1:
        raise ValueError("hydrologic DEM requires band 1")
    ds = _open_dem(replace(tile, object_uri=str(path)), endpoint, stack)
    return {"path": ds.name, "object_id": tile.object_id, "original_raw_checksum": tile.checksum}


def _write_diagnostics(result, reaches, target):
    import pyarrow as pa
    import pyarrow.parquet as pq

    versions = {r["river_reach_id"]: r["river_version"] for r in reaches}
    schema = pa.schema(
        [
            pa.field("river_reach_id", pa.string(), nullable=False),
            pa.field("river_version", pa.string(), nullable=False),
            *[pa.field(name, pa.float64()) for name in _METRICS],
            *[pa.field(name, pa.string()) for name in _LABELS],
            pa.field("diagnostic_json", pa.string(), nullable=False),
        ]
    )
    rows = [
        {
            "river_reach_id": r["river_reach_id"],
            "river_version": versions[r["river_reach_id"]],
            **{k: r.get(k) for k in (*_METRICS, *_LABELS)},
            "diagnostic_json": _canonical(r),
        }
        for r in result["reaches"]
    ]
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), target / "reaches.parquet")
    node_schema = pa.schema([("node_id", pa.string()), ("diagnostic_json", pa.string())])
    pq.write_table(
        pa.Table.from_pylist(
            [{"node_id": n["node_id"], "diagnostic_json": _canonical(n)} for n in result["nodes"]],
            schema=node_schema,
        ),
        target / "nodes.parquet",
    )


def prepare_hydraulics(payload, *, output_root=ARTIFACT_ROOT):
    """Worker-only native entrypoint. Return compact refs/counters, never raster arrays."""
    import fcntl

    import rasterio

    from flashflood_data.pipelines.silver_river.hydraulics import HydraulicPolicy, derive_hydraulics
    from flashflood_data.shared.geospatial.hydrology import (
        RoutingPolicy,
        build_routing_artifact,
        load_routing_artifact,
    )

    routing = RoutingPolicy(**payload["routing_policy"])
    domain = domain_preflight(payload["domain_bbox_wgs84"], routing)
    domain["domain_id"] = payload["domain_id"]
    matching = HydraulicPolicy(**payload["matching_policy"])
    options = {"GDAL_CACHEMAX": 32 * 1024 * 1024, "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR"}
    endpoint = payload.get("endpoint")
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
    bbox = payload["domain_bbox_wgs84"]
    tiles = [
        DemTile(**t)
        for t in payload["tiles"]
        if t["bbox_wgs84"][0] <= bbox[2]
        and t["bbox_wgs84"][2] >= bbox[0]
        and t["bbox_wgs84"][1] <= bbox[3]
        and t["bbox_wgs84"][3] >= bbox[1]
    ]
    with ExitStack() as stack:
        stack.enter_context(rasterio.Env(**options))
        sources = [local_dem_source(t, endpoint, stack) for t in tiles]
        manifest = build_routing_artifact(sources, domain, routing, Path(output_root) / "routing")
    identity = {
        "artifact_id": manifest["artifact_id"],
        "matching_policy": asdict(matching),
        "reaches": [
            {
                **{
                    k: r[k]
                    for k in (
                        "river_reach_id",
                        "river_version",
                        "upstream_node_id",
                        "downstream_node_id",
                    )
                },
                "geometry_sha256": hashlib.sha256(bytes(r["geometry_wkb"])).hexdigest(),
            }
            for r in sorted(
                payload["reaches"], key=lambda r: (r["river_version"], r["river_reach_id"])
            )
        ],
    }
    signature = hashlib.sha256(_canonical(identity).encode()).hexdigest()
    root = Path(output_root) / "matching"
    root.mkdir(parents=True, exist_ok=True)
    target = root / signature
    with (root / f".{signature}.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        # Validate the routing artifact on every attempt, including diagnostic reuse.
        grid = load_routing_artifact(manifest, expected_signature=manifest["signature"])
        target.mkdir(exist_ok=True)
        result = derive_hydraulics(payload["reaches"], grid, matching)
        source_rows = {r["river_reach_id"]: r for r in payload["reaches"]}
        for diagnostic in result["reaches"]:
            source = source_rows[diagnostic["river_reach_id"]]
            diagnostic.update(
                river_version=source["river_version"],
                matching_signature=signature,
                source_geometry_sha256=hashlib.sha256(bytes(source["geometry_wkb"])).hexdigest(),
                source_geometry_crs=matching.source_crs,
            )
        for diagnostic in result["nodes"]:
            diagnostic.update(matching_signature=signature, source_geometry_crs=matching.source_crs)
        with tempfile.TemporaryDirectory(prefix=".diagnostics-", dir=root) as scratch:
            stage = Path(scratch)
            _write_diagnostics(result, payload["reaches"], stage)
            for name in ("reaches.parquet", "nodes.parquet"):
                os.replace(stage / name, target / name)
    import resource

    return {
        "phase": "prepare_hydrology",
        # Linux worker high-water RSS includes imports/GDAL/Numba overhead; the
        # array preflight estimate is not a claim that total process RSS fits.
        "native_worker_peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        "estimated_array_memory_bytes": manifest["estimated_memory_bytes"],
        "hydrology_artifact_id": manifest["artifact_id"],
        "routing_manifest_uri": manifest["manifest_uri"],
        "matching_signature": signature,
        "reach_diagnostics_uri": str(target / "reaches.parquet"),
        "node_diagnostics_uri": str(target / "nodes.parquet"),
        "reach_count": len(result["reaches"]),
        "node_count": len(result["nodes"]),
        "accumulation_scope": manifest["accumulation_scope"],
    }


def enrich_edges_with_hydrology(reaches, edges, tiles, config, *, output_root=ARTIFACT_ROOT):
    """Collect bounded WKB only; execute preparation once in a single worker task."""
    from pyspark.sql import functions as F

    hydrology = config.hydrology
    x0, y0, x1, y1 = hydrology.domain_bbox_wgs84
    envelope = f"ST_PolygonFromEnvelope({x0},{y0},{x1},{y1})"
    selected = (
        reaches.filter(F.expr(f"ST_Intersects(ST_GeomFromWKB(geometry_wkb),{envelope})"))
        .select(
            "river_reach_id",
            "river_version",
            "upstream_node_id",
            "downstream_node_id",
            "geometry_wkb",
            "length_km",
        )
        .limit(hydrology.max_reaches + 1)
    )
    rows = [r.asDict() for r in selected.toLocalIterator()]
    if len(rows) > hydrology.max_reaches:
        raise ValueError("hydrology pilot exceeds max_reaches")
    payload = {
        **hydrology.model_dump(mode="python"),
        "tiles": [asdict(t) for t in tiles],
        "reaches": rows,
        "endpoint": os.environ.get("MINIO_ENDPOINT"),
    }

    # Parallelize only this tiny metadata payload. No raster is collected or broadcast.
    def prepare_partition(items):
        for item in items:
            yield _canonical(prepare_hydraulics(item, output_root=output_root))

    refs = (
        reaches.sparkSession.sparkContext.parallelize([payload], 1)
        .mapPartitions(prepare_partition)
        .collect()
    )
    summary = json.loads(refs[0])
    metrics = (
        reaches.sparkSession.read.parquet(summary["reach_diagnostics_uri"])
        .drop("diagnostic_json")
        .withColumnRenamed("river_reach_id", "upstream_reach_id")
    )
    joined = (
        edges.withColumn("_topology_quality_status", F.col("quality_status"))
        .drop(*_METRICS, *_LABELS)
        .join(metrics, ["upstream_reach_id", "river_version"], "left")
    )
    joined = (
        joined.withColumn("hydraulic_method", F.lit(METHOD))
        .withColumn(
            "hydraulic_quality_status", F.coalesce("hydraulic_quality_status", F.lit("warning"))
        )
        .withColumn(
            "hydraulic_reason_code",
            F.when(F.col("hydrology_artifact_id").isNull(), "outside_coverage").otherwise(
                F.col("hydraulic_reason_code")
            ),
        )
    )
    numeric = F.lit(True)
    for name in _METRICS:
        numeric = numeric & F.col(name).isNotNull() & ~F.isnan(name) & (F.col(name) < float("inf"))
        numeric = numeric & (F.col(name) > 0 if name == "dem_path_length_m" else F.col(name) >= 0)
    joined = joined.withColumn(
        "_dem_status",
        F.when(numeric, "sampled").otherwise(F.coalesce("hydraulic_reason_code", F.lit("missing"))),
    ).withColumn(
        "quality_status",
        F.when(
            (F.col("_topology_quality_status") == "warning")
            | (F.col("hydraulic_quality_status") != "passed"),
            "warning",
        ).otherwise("passed"),
    )
    return joined, summary
