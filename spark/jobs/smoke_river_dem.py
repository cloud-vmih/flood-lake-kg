"""Disposable Sedona + native Rasterio endpoint sampling; no production I/O."""

from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import rasterio
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from rasterio.transform import from_origin

from flashflood_data.pipelines.silver_river.config import load_river_config
from flashflood_data.pipelines.silver_river.dem import (
    collect_dem_objects,
    enrich_edges_with_dem,
    select_dem_tiles,
)
from flashflood_data.pipelines.silver_river.normalize import normalize_reaches
from flashflood_data.pipelines.silver_river.quality import (
    EDGE_COLUMNS,
    EDGE_KEYS,
    compile_river_quality_plans,
    evaluate_edge_quality,
)
from flashflood_data.pipelines.silver_river.topology import build_reach_edges
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.publish import SparkTablePublisher

_UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10.

config = load_river_config(Path("/opt/flashflood/config/pipelines/silver/river_network.yaml"))
policy = load_quality_policy(Path("/opt/flashflood") / config.quality_policy_path)
spark = (
    SparkSession.builder.master("local[1]")
    .appName("river-dem-smoke")
    .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
try:
    with TemporaryDirectory() as tmp:
        p = Path(tmp) / "tile.DEM"
        with rasterio.open(
            p,
            "w",
            driver="GTiff",
            height=2,
            width=2,
            count=1,
            dtype="float32",
            crs="EPSG:4326",
            transform=from_origin(104, 22, 0.1, 0.1),
            nodata=-9999.0,
        ) as ds:
            ds.write(np.array([[100, 60], [0, -9999]], dtype="float32"), 1)
        stamp = datetime(2026, 11, 15, tzinfo=_UTC)
        object_frame = spark.createDataFrame(
            [("dem-1", "tile", config.dem_source_id, "available", "a" * 64, str(p), stamp, stamp)],
            "object_id string,asset_id string,source_id string,status string,checksum string,object_uri string,retrieved_at timestamp,first_seen_at timestamp",
        )
        objects = collect_dem_objects(object_frame)
        assert objects[0]["retrieved_at"].tzinfo is not None
        tiles = select_dem_tiles(
            [
                {
                    "object_id": "dem-1",
                    "band_or_layer": "band-1",
                    "property": "elevation",
                    "quality_status": "passed",
                    "checksum": "a" * 64,
                    "object_uri": str(p),
                    "bbox_wgs84": (104, 21.8, 104.2, 22),
                }
            ],
            objects,
        )
        tile = tiles[0]
        raw = spark.createDataFrame(
            [
                (
                    "obj",
                    "1",
                    '{"HYRIV_ID":1,"NEXT_DOWN":0}',
                    "LINESTRING (104.05 21.95,104.15 21.95)",
                    "EPSG:4326",
                ),
                (
                    "obj",
                    "2",
                    '{"HYRIV_ID":2,"NEXT_DOWN":0}',
                    "LINESTRING (104.15 21.95,104.05 21.95)",
                    "EPSG:4326",
                ),
                (
                    "obj",
                    "3",
                    '{"HYRIV_ID":3,"NEXT_DOWN":0}',
                    "LINESTRING (105 21.95,105.1 21.95)",
                    "EPSG:4326",
                ),
                (
                    "obj",
                    "4",
                    '{"HYRIV_ID":4,"NEXT_DOWN":0}',
                    "MULTILINESTRING ((104.05 21.95,104.10 21.95),(104.10 21.95,104.15 21.95))",
                    "EPSG:4326",
                ),
                (
                    "obj",
                    "5",
                    '{"HYRIV_ID":5,"NEXT_DOWN":0}',
                    "MULTILINESTRING ((104.05 21.95,104.07 21.95),(104.10 21.95,104.15 21.95))",
                    "EPSG:4326",
                ),
            ],
            "object_id string, source_feature_id string,source_fields_json string,wkt string,crs string",
        ).withColumn("geometry_wkb", F.expr("ST_AsBinary(ST_GeomFromWKT(wkt))"))
        normalized = normalize_reaches(raw, config, river_version="rv-dem").cache()
        edges, report = build_reach_edges(normalized, config)
        result = enrich_edges_with_dem(normalized, edges, (tile,), config).cache()
        rows = {r.upstream_reach_id: r for r in result.collect()}
        for key in ("hydrorivers_v10:1", "hydrorivers_v10:4"):
            assert rows[key].elevation_drop_m == 40, rows[key]
            assert abs(rows[key].channel_slope_m_m - 40 / (rows[key].length_km * 1000)) < 1e-10
            assert rows[key].quality_status == "passed"
        assert rows["hydrorivers_v10:2"]._dem_status == "negative_drop"
        assert rows["hydrorivers_v10:3"]._dem_status == "outside_coverage"
        assert rows["hydrorivers_v10:5"]._dem_status == "unsupported_geometry"
        assert rows["hydrorivers_v10:2"].channel_slope_m_m is None
        plan = compile_river_quality_plans(policy, report).edge
        outcome = evaluate_edge_quality(result, plan, pipeline_run_id="dem-smoke")
        assert not outcome.blocked and outcome.quality_status == "warning"
        bad = result.withColumn(
            "channel_slope_m_m",
            F.when(F.col("_dem_status") == "sampled", F.lit(999.0)).otherwise(
                F.col("channel_slope_m_m")
            ),
        )
        assert evaluate_edge_quality(bad, plan, pipeline_run_id="bad-dem-smoke").blocked
        spark.conf.set("spark.sql.catalog.dem_test", "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set("spark.sql.catalog.dem_test.type", "hadoop")
        spark.conf.set("spark.sql.catalog.dem_test.warehouse", str(Path(tmp) / "warehouse"))
        spark.sql("CREATE NAMESPACE IF NOT EXISTS dem_test.silver")
        spark.sql(
            "CREATE TABLE dem_test.silver.river_reach_edge (river_version string, upstream_reach_id string, downstream_reach_id string, topology_version string, length_km double, elevation_drop_m double, channel_slope_m_m double, quality_status string) USING iceberg"
        )
        frame = result.select(*EDGE_COLUMNS)
        first = SparkTablePublisher(spark, "dem_test.silver.river_reach_edge").publish(
            frame, key_fields=EDGE_KEYS, mode="append"
        )
        second = SparkTablePublisher(spark, "dem_test.silver.river_reach_edge").publish(
            frame, key_fields=EDGE_KEYS, mode="append"
        )
        assert first.snapshot_id == second.snapshot_id and second.row_count == 5
        assert (
            spark.table("dem_test.silver.river_reach_edge")
            .filter("elevation_drop_m IS NOT NULL")
            .count()
            == 2
        )
        print("RIVER_DEM_SPARK_SMOKE_OK sampled=2 negative=1 outside=1 unsupported=1", flush=True)
finally:
    spark.stop()
