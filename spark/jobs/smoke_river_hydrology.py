"""Disposable Spark/Sedona -> native worker -> Parquet -> join smoke; no catalog writes.

Run in the pinned Spark image with the project installed. All source and output files
live under the shared checkpoint mount in a temporary directory; no production I/O.
"""

import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow.parquet as pq
import rasterio
from pyproj import Transformer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from rasterio.transform import from_origin
from rasterio.warp import transform_bounds
from shapely.geometry import LineString
from shapely.ops import transform

from flashflood_data.pipelines.silver_river.config import load_river_config
from flashflood_data.pipelines.silver_river.dem import DemTile
from flashflood_data.pipelines.silver_river.hydraulic_job import enrich_edges_with_hydrology
from flashflood_data.pipelines.silver_river.models import RiverTopologyReport
from flashflood_data.pipelines.silver_river.quality import (
    EDGE_COLUMNS,
    EDGE_KEYS,
    compile_river_quality_plans,
    evaluate_edge_quality,
)
from flashflood_data.pipelines.silver_river.spark_job import (
    RiverQualityBlocked,
    assert_hydrology_publication_approved,
)
from flashflood_data.shared.quality.policy import load_quality_policy

spark = (
    SparkSession.builder.master("local[1]")
    .appName("river-hydrology-smoke")
    .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
try:
    shared = Path("/opt/flashflood/spark-checkpoints")
    with TemporaryDirectory(prefix="river-hydrology-smoke-", dir=shared) as scratch:
        root = Path(scratch)
        source = root / "raw.tif"
        with rasterio.open(
            source,
            "w",
            driver="GTiff",
            width=7,
            height=7,
            count=1,
            dtype="float64",
            crs="EPSG:32648",
            transform=from_origin(500000, 2400000, 30, 30),
        ) as ds:
            ds.write(np.tile(np.arange(7, 0, -1, dtype=float), (7, 1)), 1)
        bbox = transform_bounds("EPSG:32648", "EPSG:4326", 500000, 2399790, 500210, 2400000)
        project = Transformer.from_crs("EPSG:32648", "EPSG:4326", always_xy=True).transform
        inside = transform(project, LineString([(500045, 2399895), (500135, 2399895)]))
        outside = LineString([(100, 10), (100.001, 10)])
        reaches = spark.createDataFrame(
            [
                ("r", "v1", "u", "d", bytearray(inside.wkb), 0.5),
                ("outside", "v1", "x", "y", bytearray(outside.wkb), 0.1),
            ],
            "river_reach_id string,river_version string,upstream_node_id string,downstream_node_id string,geometry_wkb binary,length_km double",
        )
        edges = spark.createDataFrame(
            [
                ("v1", "r", None, "v1", 0.5, None, None, "passed"),
                ("v1", "outside", None, "v1", 0.1, None, None, "warning"),
            ],
            "river_version string,upstream_reach_id string,downstream_reach_id string,topology_version string,length_km double,elevation_drop_m double,channel_slope_m_m double,quality_status string",
        )
        edges = edges.withColumn("_has_provider_link", F.lit(False)).withColumn(
            "_target_exists", F.lit(False)
        )
        config_data = load_river_config(
            Path("/opt/flashflood/config/pipelines/silver/river_network.yaml")
        ).model_dump()
        config_data.update(
            hydraulic_method="dem_d8_topology_snap_v1",
            hydrology={
                "domain_id": "synthetic-smoke",
                "domain_bbox_wgs84": bbox,
                "routing_policy": {"max_cells": 1000},
                "matching_policy": {
                    "search_radius_m": 10,
                    "min_contributing_area_km2": 0,
                    "allow_local_domain_metrics": True,
                },
                "publish_enabled": False,
            },
        )
        config = type(
            load_river_config(Path("/opt/flashflood/config/pipelines/silver/river_network.yaml"))
        ).model_validate(config_data)
        tile = DemTile(
            "synthetic", str(source), 1, bbox, hashlib.sha256(source.read_bytes()).hexdigest()
        )
        enriched, refs = enrich_edges_with_hydrology(
            reaches, edges, (tile,), config, output_root=root / "artifacts"
        )
        rows = {r["upstream_reach_id"]: r.asDict() for r in enriched.collect()}
        assert rows["r"]["elevation_drop_m"] > 0
        assert rows["r"]["dem_path_length_m"] > 0
        assert rows["r"]["_dem_status"] == "sampled"
        assert rows["outside"]["hydraulic_reason_code"] == "outside_coverage"
        assert rows["outside"]["elevation_drop_m"] is None
        assert rows["outside"]["quality_status"] == "warning"
        assert pq.read_table(refs["node_diagnostics_uri"]).num_rows == 2
        # The source length deliberately differs from the measured D8 length.
        assert (
            abs(
                rows["r"]["channel_slope_m_m"] * rows["r"]["length_km"] * 1000
                - rows["r"]["elevation_drop_m"]
            )
            > 0.1
        )
        policy = load_quality_policy(Path("/opt/flashflood") / config.quality_policy_path)
        plans = compile_river_quality_plans(policy, RiverTopologyReport())
        outcome = evaluate_edge_quality(enriched, plans.edge, pipeline_run_id="synthetic-smoke")
        assert not outcome.blocked
        assert outcome.accepted.count() == 2
        wrong_denominator = enriched.withColumn(
            "channel_slope_m_m",
            F.when(
                F.col("upstream_reach_id") == "r",
                F.col("elevation_drop_m") / (F.col("length_km") * 1000),
            ).otherwise(F.col("channel_slope_m_m")),
        )
        assert evaluate_edge_quality(
            wrong_denominator, plans.edge, pipeline_run_id="synthetic-bad"
        ).blocked
        summary = {"hydrology": refs}
        try:
            assert_hydrology_publication_approved(config, summary)
        except RiverQualityBlocked as error:
            assert "pilot_not_approved" in str(error)
        else:
            raise AssertionError("unapproved pilot was eligible for business publication")
        assert summary["publication_status"] == "pilot_not_approved"
        assert summary["hydrology"]["routing_manifest_uri"] == refs["routing_manifest_uri"]
        repeated, replay = enrich_edges_with_hydrology(
            reaches, edges, (tile,), config, output_root=root / "artifacts"
        )
        assert replay["matching_signature"] == refs["matching_signature"]
        assert repeated.count() == 2
        # Disposable real Iceberg publication/replay of all 13 physical columns.
        from flashflood_data.shared.spark.publish import SparkTablePublisher

        spark.conf.set("spark.sql.catalog.hydro_smoke", "org.apache.iceberg.spark.SparkCatalog")
        spark.conf.set("spark.sql.catalog.hydro_smoke.type", "hadoop")
        spark.conf.set("spark.sql.catalog.hydro_smoke.warehouse", (root / "warehouse").as_uri())
        spark.sql("CREATE NAMESPACE hydro_smoke.silver")
        frame = enriched.select(*EDGE_COLUMNS)
        target = "hydro_smoke.silver.edge"
        frame.limit(0).writeTo(target).using("iceberg").create()
        published = SparkTablePublisher(spark, target).publish(
            frame, key_fields=EDGE_KEYS, mode="append"
        )
        replayed = SparkTablePublisher(spark, target).publish(
            frame, key_fields=EDGE_KEYS, mode="append"
        )
        assert published.snapshot_id == replayed.snapshot_id
        assert spark.table(target).count() == 2
        print("disposable Iceberg hydraulic publish/replay passed")
        print("native worker peak RSS bytes:", refs["native_worker_peak_rss_bytes"])
        print("native estimated array memory bytes:", refs["estimated_array_memory_bytes"])
        print("river hydrology Spark worker smoke passed")
finally:
    spark.stop()
