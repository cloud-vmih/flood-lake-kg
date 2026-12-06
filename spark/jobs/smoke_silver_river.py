"""Disposable, in-memory Sedona fixture. Never reads/writes production tables."""

from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flashflood_data.pipelines.silver_river.basin_overlay import (
    overlay_reaches_with_basins,
    scope_reaches_to_basins,
)
from flashflood_data.pipelines.silver_river.config import load_river_config
from flashflood_data.pipelines.silver_river.dem import enrich_edges_with_dem
from flashflood_data.pipelines.silver_river.models import RiverTopologyReport
from flashflood_data.pipelines.silver_river.normalize import normalize_reaches
from flashflood_data.pipelines.silver_river.osm import enrich_reach_attribution, select_osm_object
from flashflood_data.pipelines.silver_river.quality import (
    BASIN_COLUMNS,
    BASIN_KEYS,
    EDGE_COLUMNS,
    EDGE_KEYS,
    REACH_COLUMNS,
    REACH_KEYS,
    compile_river_quality_plans,
    evaluate_edge_quality,
    evaluate_reach_quality,
    evaluate_relation_quality,
)
from flashflood_data.pipelines.silver_river.reader import select_river_inputs
from flashflood_data.pipelines.silver_river.spark_job import (
    RiverJobArguments,
    _publish,
    _run_enrichment,
    river_data_version,
)
from flashflood_data.pipelines.silver_river.topology import build_reach_edges
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

root = Path("/opt/flashflood")
if not root.exists():
    root = Path(__file__).resolve().parents[2]
config = load_river_config(root / "config/pipelines/silver/river_network.yaml")
policy = load_quality_policy(root / config.quality_policy_path)
workspace = TemporaryDirectory(prefix="river-domain-smoke-")
spark = (
    SparkSession.builder.master("local[1]")
    .appName("river-domain-smoke")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.apache.sedona.sql.SedonaSqlExtensions",
    )
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.catalog.river_test", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.river_test.type", "hadoop")
    .config("spark.sql.catalog.river_test.warehouse", f"{workspace.name}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
try:

    def bronze(rows):
        return (
            spark.createDataFrame(
                rows,
                "object_id STRING, source_feature_id STRING, source_fields_json STRING, wkt STRING, crs STRING",
            )
            .withColumn("geometry_wkb", F.expr("ST_AsBinary(ST_GeomFromWKT(wkt))"))
            .drop("wkt")
        )

    raw = bronze(
        [
            (
                "obj",
                "1",
                '{"HYRIV_ID":1.0,"NEXT_DOWN":2,"ORD_STRA":3,"LENGTH_KM":100}',
                "LINESTRING (105 21, 105.02 21)",
                "EPSG:4326",
            ),
            (
                "obj",
                "2",
                '{"HYRIV_ID":"0002","NEXT_DOWN":90}',
                "MULTILINESTRING ((105.02 21, 105.03 21),(105.03 21,105.04 21))",
                "EPSG:4326",
            ),
            (
                "obj",
                "0",
                '{"HYRIV_ID":0,"NEXT_DOWN":0}',
                "LINESTRING (105 21.1,105.01 21.1)",
                "EPSG:4326",
            ),
            (
                "obj",
                "bad-id",
                '{"HYRIV_ID":null,"NEXT_DOWN":0}',
                "LINESTRING (105 21,105.01 21)",
                "EPSG:4326",
            ),
            ("obj", "bad-geom", '{"HYRIV_ID":8,"NEXT_DOWN":0}', "POINT (105 21)", "EPSG:4326"),
            ("obj", "empty-geom", '{"HYRIV_ID":9,"NEXT_DOWN":0}', "LINESTRING EMPTY", "EPSG:4326"),
        ]
    )
    normalized = normalize_reaches(
        raw, config, river_version=river_data_version("obj", config, basin_version="bv1")
    ).cache()
    plan = compile_river_quality_plans(policy, RiverTopologyReport())
    outcome = evaluate_reach_quality(normalized, plan.reach, pipeline_run_id="smoke")
    assert not outcome.blocked
    assert outcome.rejected.count() == 3
    rows = {r.hydrorivers_id: r for r in outcome.accepted.collect()}
    assert set(rows) == {"0", "1", "2"}
    assert 2 < rows["1"].length_km < 2.2
    assert rows["1"].river_reach_id == "hydrorivers_v10:1"
    assert rows["1"].stream_order == 3
    edges, report = build_reach_edges(outcome.accepted, config, rejected=outcome.rejected)
    edge_rows = {r.upstream_reach_id: r for r in edges.collect()}
    assert edge_rows["hydrorivers_v10:1"].downstream_reach_id == "hydrorivers_v10:2"
    assert edge_rows["hydrorivers_v10:2"].downstream_reach_id is None
    assert edge_rows["hydrorivers_v10:2"].quality_status == "warning"
    assert edge_rows["hydrorivers_v10:0"].quality_status == "passed"
    assert edge_rows["hydrorivers_v10:1"].elevation_drop_m is None
    assert not report.cycle_reach_ids
    edges = enrich_edges_with_dem(outcome.accepted, edges, (), config).cache()
    assert edges.filter("hydraulic_reason_code = 'no_dem_tiles'").count() == 3

    basins = (
        spark.createDataFrame(
            [
                (
                    "left",
                    "bv1",
                    "POLYGON ((104.99 20.99,105.01 20.99,105.01 21.01,104.99 21.01,104.99 20.99))",
                ),
                (
                    "right",
                    "bv1",
                    "POLYGON ((105.01 20.99,105.02 20.99,105.02 21.01,105.01 21.01,105.01 20.99))",
                ),
                ("touch", "bv1", "POLYGON ((104.99 21,105 21,105 21.01,104.99 21.01,104.99 21))"),
            ],
            "basin_id STRING, basin_version STRING, wkt STRING",
        )
        .withColumn("geometry_wkb", F.expr("ST_AsBinary(ST_GeomFromWKT(wkt))"))
        .drop("wkt")
    )
    source_objects = spark.createDataFrame(
        [("obj", "hydrorivers_v10", "available")],
        "object_id STRING, source_id STRING, status STRING",
    )
    current_basins = (
        basins.filter("basin_id <> 'touch'")
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("crs", F.lit("EPSG:4326"))
    )
    selected_inputs = select_river_inputs(
        raw, current_basins, source_objects, config, source_object_id="obj", basin_version="bv1"
    )
    assert selected_inputs.reaches.count() == 6
    assert selected_inputs.basins.count() == 2
    try:
        select_river_inputs(
            raw,
            current_basins,
            source_objects,
            config,
            source_object_id="missing",
            basin_version="bv1",
        )
    except ValueError:
        pass
    else:
        raise AssertionError("missing source metadata was accepted")
    try:
        select_river_inputs(
            raw,
            current_basins.unionByName(current_basins),
            source_objects,
            config,
            source_object_id="obj",
            basin_version="bv1",
        )
    except ValueError:
        pass
    else:
        raise AssertionError("duplicate current basin IDs were accepted")
    relations = overlay_reaches_with_basins(
        outcome.accepted.filter("hydrorivers_id = '1'"), basins, config
    ).cache()
    rels = {r.basin_id: r for r in relations.collect()}
    assert set(rels) == {"left", "right", "touch"}
    assert abs(rels["left"].intersection_ratio + rels["right"].intersection_ratio - 1) < 1e-6
    assert rels["touch"].spatial_relation == "touches"
    assert rels["touch"].length_inside_km == 0
    assert rels["touch"].quality_status == "warning"
    assert all(0 <= r.intersection_ratio <= 1 for r in rels.values())
    local_relations = overlay_reaches_with_basins(
        outcome.accepted, basins.filter("basin_id = 'left'"), config
    )
    local_reaches = scope_reaches_to_basins(outcome.accepted, local_relations)
    local_rows = local_reaches.collect()
    assert [row.hydrorivers_id for row in local_rows] == ["1"]
    assert local_rows[0].geometry_wkb == rows["1"].geometry_wkb
    local_edges, _ = build_reach_edges(local_reaches, config, rejected=outcome.rejected)
    local_edge = local_edges.first()
    assert local_edge.downstream_reach_id is None and local_edge.quality_status == "warning"
    plans = compile_river_quality_plans(policy, report)
    assert not evaluate_edge_quality(edges, plans.edge, pipeline_run_id="smoke").blocked
    assert not evaluate_relation_quality(relations, plans.basin, pipeline_run_id="smoke").blocked
    assert evaluate_relation_quality(
        relations.withColumn("intersection_ratio", F.lit(1.01)),
        plans.basin,
        pipeline_run_id="smoke",
    ).blocked
    assert evaluate_reach_quality(
        normalized.unionByName(normalized), plan.reach, pipeline_run_id="smoke"
    ).blocked
    invalid_identity_and_geometry = normalize_reaches(
        bronze(
            [
                (
                    "obj",
                    "bad-id-point",
                    '{"HYRIV_ID":null,"NEXT_DOWN":0}',
                    "POINT (105 21)",
                    "EPSG:4326",
                )
            ]
        ),
        config,
        river_version="rv1",
    )
    mixed = evaluate_reach_quality(
        normalized.filter("hydrorivers_id = '1'")
        .unionByName(normalized.filter("hydrorivers_id = '1'"))
        .unionByName(invalid_identity_and_geometry),
        plan.reach,
        pipeline_run_id="smoke",
    )
    assert mixed.blocked
    assert mixed.rejected.count() == 1
    assert mixed.rejected.first()._source_feature_id == "bad-id-point"
    assert {finding.rule_id for finding in mixed.findings if finding.status == "failed"} >= {
        "river_business_key_unique",
        "river_source_id_present",
        "river_geometry_usable",
    }
    assert evaluate_reach_quality(
        normalized.withColumn("length_km", F.lit(0.0)), plan.reach, pipeline_run_id="smoke"
    ).blocked
    assert not evaluate_relation_quality(
        relations.limit(0), plans.basin, pipeline_run_id="smoke"
    ).blocked
    rejected_target_raw = bronze(
        [
            (
                "obj",
                "11",
                '{"HYRIV_ID":11,"NEXT_DOWN":12}',
                "LINESTRING (105 21,105.01 21)",
                "EPSG:4326",
            ),
            ("obj", "12", '{"HYRIV_ID":12,"NEXT_DOWN":0}', "POINT (105.01 21)", "EPSG:4326"),
        ]
    )
    rejected_target = evaluate_reach_quality(
        normalize_reaches(rejected_target_raw, config, river_version="rv1"),
        plan.reach,
        pipeline_run_id="smoke",
    )
    target_edges, target_report = build_reach_edges(
        rejected_target.accepted, config, rejected=rejected_target.rejected
    )
    assert target_report.rejected_target_ids == ("hydrorivers_v10:12",)
    target_plan = compile_river_quality_plans(policy, target_report)
    assert evaluate_edge_quality(
        enrich_edges_with_dem(rejected_target.accepted, target_edges, (), config),
        target_plan.edge,
        pipeline_run_id="smoke",
    ).blocked
    cycle_raw = bronze(
        [
            (
                "obj",
                "1",
                '{"HYRIV_ID":1,"NEXT_DOWN":2}',
                "LINESTRING (105 21,105.01 21)",
                "EPSG:4326",
            ),
            (
                "obj",
                "2",
                '{"HYRIV_ID":2,"NEXT_DOWN":1}',
                "LINESTRING (105.01 21,105.02 21)",
                "EPSG:4326",
            ),
        ]
    )
    cycle_edges, cycle_report = build_reach_edges(
        normalize_reaches(cycle_raw, config, river_version="rv1"), config
    )
    assert evaluate_edge_quality(
        enrich_edges_with_dem(None, cycle_edges, (), config),
        compile_river_quality_plans(policy, cycle_report).edge,
        pipeline_run_id="smoke",
    ).blocked
    # Use the real shared publisher with independent DDL from data.md. Keep the
    # test catalog local and disposable; never configure MinIO or Polaris here.
    spark.sql("CREATE NAMESPACE river_test.silver")
    definitions = {
        "dim_river_reach": "river_reach_id STRING NOT NULL, river_version STRING NOT NULL, geometry_wkb BINARY NOT NULL, crs STRING NOT NULL, hydrorivers_id STRING, osm_way_id STRING, river_name STRING, stream_order INT, length_km DOUBLE NOT NULL, upstream_node_id STRING, downstream_node_id STRING, source_object_id STRING NOT NULL",
        "river_reach_edge": "river_version STRING NOT NULL, upstream_reach_id STRING NOT NULL, downstream_reach_id STRING, topology_version STRING NOT NULL, length_km DOUBLE, elevation_drop_m DOUBLE, channel_slope_m_m DOUBLE, quality_status STRING NOT NULL, dem_path_length_m DOUBLE, hydraulic_method STRING, hydraulic_quality_status STRING, hydraulic_reason_code STRING, hydrology_artifact_id STRING",
        "river_basin": "river_reach_id STRING NOT NULL, river_version STRING NOT NULL, basin_id STRING NOT NULL, basin_version STRING NOT NULL, geometry_processing_version STRING NOT NULL, length_inside_km DOUBLE NOT NULL, intersection_ratio DOUBLE NOT NULL, spatial_relation STRING NOT NULL, quality_status STRING NOT NULL",
    }
    checked_edges = evaluate_edge_quality(edges, plans.edge, pipeline_run_id="smoke-publish")
    checked_relations = evaluate_relation_quality(
        relations, plans.basin, pipeline_run_id="smoke-publish"
    )
    assert not checked_edges.blocked and not checked_relations.blocked
    frames = {
        "dim_river_reach": (outcome.accepted.select(*REACH_COLUMNS), REACH_KEYS),
        "river_reach_edge": (checked_edges.accepted.select(*EDGE_COLUMNS), EDGE_KEYS),
        "river_basin": (checked_relations.accepted.select(*BASIN_COLUMNS), BASIN_KEYS),
    }
    core_snapshots = {}
    for name, (frame, keys) in frames.items():
        table = f"river_test.silver.{name}"
        spark.sql(f"CREATE TABLE {table} ({definitions[name]}) USING iceberg")
        first = _publish(spark, "river_test", f"silver.{name}", frame, keys)
        core_snapshots[name] = PinnedSnapshot(f"silver.{name}", first.snapshot_id)
        assert first.row_count == 3
        original_rows = spark.table(table).orderBy(*keys).collect()
        original_snapshots = spark.sql(f"SELECT COUNT(*) n FROM {table}.snapshots").first().n
        second = _publish(spark, "river_test", f"silver.{name}", frame, keys)
        assert second.snapshot_id == first.snapshot_id
        assert second.row_count == 3
        assert (
            spark.sql(f"SELECT COUNT(*) n FROM {table}.snapshots").first().n
            == original_snapshots
            == 1
        )
        assert spark.table(table).orderBy(*keys).collect() == original_rows
        assert spark.table(table).select(*keys).distinct().count() == 3
        print(f"RIVER_LOCAL_ICEBERG_PUBLISH_OK {name} rows=3 snapshots=1", flush=True)
    edge_frame, keys = frames["river_reach_edge"]
    refresh = (
        edge_frame.filter("upstream_reach_id = 'hydrorivers_v10:1'")
        .withColumn("elevation_drop_m", F.lit(10.0))
        .withColumn("channel_slope_m_m", F.col("elevation_drop_m") / (F.col("length_km") * 1000))
        .withColumn("hydraulic_quality_status", F.lit("passed"))
        .withColumn("hydraulic_reason_code", F.lit(None).cast("string"))
    )
    refreshed = _publish(spark, "river_test", "silver.river_reach_edge", refresh, keys)
    assert refreshed.row_count == 3
    assert _publish(spark, "river_test", "silver.river_reach_edge", refresh, keys) == refreshed
    assert (
        spark.table("river_test.silver.river_reach_edge")
        .filter("upstream_reach_id = 'hydrorivers_v10:1'")
        .first()
        .elevation_drop_m
        == 10.0
    )
    osm = spark.createDataFrame(
        [
            ("old", "90", "Tên cũ", "LINESTRING (105 21,105.02 21)"),
            ("latest", "101", "Suối A", "LINESTRING (105 21,105.02 21)"),
            ("latest", "102", "Sông B", "LINESTRING (105.02 21,105.03 21)"),
            ("latest", "103", "sông b", "LINESTRING (105.03 21,105.04 21)"),
            ("latest", "104", "Tên khác", "LINESTRING (105.021 21,105.039 21)"),
        ],
        ["object_id", "osm_id", "name", "wkt"],
    ).selectExpr(
        "object_id",
        "osm_id",
        "'way' AS osm_type",
        "'passed' AS quality_status",
        "'EPSG:4326' AS crs",
        "ST_AsBinary(ST_GeomFromWKT(wkt)) AS geometry_wkb",
        "to_json(named_struct('name', name, 'waterway', 'river')) AS tags_json",
    )
    metadata = spark.createDataFrame(
        [("old", "2026-01-01"), ("latest", "2026-01-02"), ("not_parsed", "2026-01-03")],
        ["object_id", "day"],
    ).selectExpr(
        "object_id",
        "'geofabrik_vietnam_snapshot' AS source_id",
        "'available' AS status",
        "CAST(day AS TIMESTAMP) AS retrieved_at",
        "CAST(day AS TIMESTAMP) AS first_seen_at",
    )
    osm_id = select_osm_object(osm, metadata)
    assert osm_id == "latest"
    reach_frame, keys = frames["dim_river_reach"]
    named = (
        enrich_reach_attribution(
            reach_frame,
            osm.filter("osm_id <> '104'"),
            object_id=osm_id,
            config=config,
        )
        .select(*REACH_COLUMNS)
        .cache()
    )
    named_rows = {r.hydrorivers_id: (r.osm_way_id, r.river_name) for r in named.collect()}
    assert named_rows == {"0": (None, None), "1": ("101", "Suối A"), "2": (None, "Sông B")}
    ambiguous = enrich_reach_attribution(reach_frame, osm, object_id=osm_id, config=config)
    assert ambiguous.filter("hydrorivers_id = '2'").select("osm_way_id", "river_name").first() == (
        None,
        None,
    )
    attribution = _publish(spark, "river_test", "silver.dim_river_reach", named, keys)
    assert attribution.row_count == 3
    assert _publish(spark, "river_test", "silver.dim_river_reach", named, keys) == attribution
    print("RIVER_OSM_ATTRIBUTION_SMOKE_OK")
    from types import SimpleNamespace

    request = SimpleNamespace(pipeline_run_id="stage-smoke")
    snapshots = SparkSnapshotManager("river_test")
    stage_inputs = {
        "silver.dim_river_reach": snapshots.read(spark, core_snapshots["dim_river_reach"]),
        "silver.river_reach_edge": snapshots.read(spark, core_snapshots["river_reach_edge"]),
        "bronze.osm_feature_raw": osm.filter("osm_id <> '104'"),
        "meta.source_objects": spark.createDataFrame(
            [],
            "source_id string, object_id string, asset_id string, status string, checksum string, "
            "object_uri string, retrieved_at timestamp, first_seen_at timestamp",
        ),
        "bronze.raster_coverage": spark.createDataFrame([], "object_id string"),
    }
    for stage, table_name in (
        ("osm", "silver.dim_river_reach"),
        ("hydraulics", "silver.river_reach_edge"),
    ):
        findings, cached, dem_summary = [], [], {}
        stage_output = _run_enrichment(
            spark,
            "river_test",
            stage_inputs,
            RiverJobArguments(
                "obj",
                (),
                "bv1",
                (table_name,),
                "smoke",
                "hash",
                stage,
                "latest" if stage == "osm" else None,
            ),
            config,
            policy,
            request,
            findings,
            cached,
            dem_summary,
        )
        assert stage_output.table == table_name and stage_output.row_count == 3
        assert findings and all(row["dataset_id"] == table_name for row in findings)
        for cached_frame in cached:
            cached_frame.unpersist()
    assert (
        spark.table("river_test.silver.dim_river_reach").filter("osm_way_id = '101'").count() == 1
    )
    assert (
        spark.table("river_test.silver.river_reach_edge")
        .filter("hydraulic_reason_code = 'no_dem_tiles' AND channel_slope_m_m IS NULL")
        .count()
        == 3
    )
    print("RIVER_SPLIT_ENRICHMENT_SMOKE_OK")
    print("SILVER_RIVER_DOMAIN_SMOKE_OK")
finally:
    spark.stop()
    workspace.cleanup()
