"""Bounded diagnostic of spatial plans inside the project's review catalog."""

import json
import os
import re
from dataclasses import replace
from pathlib import Path

from flashflood_data.pipelines.flood_events.basin_link import link_event_basin_frame
from flashflood_data.pipelines.flood_events.staging import SparkFileStore
from flashflood_data.shared.spark.models import SparkApplicationResult, load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session


def run(request):
    args = dict(a.split("=", 1) for a in request.arguments)
    catalog, bucket, event_run = args["catalog_name"], args["staging_bucket"], args["event_run_id"]
    if (
        not re.fullmatch(r"flood_event_review_[a-z0-9_]+", catalog)
        or not re.fullmatch(r"flood-review-[a-z0-9-]+", bucket)
        or not re.fullmatch(r"flood-[0-9a-f]{64}", event_run)
        or not request.output_manifest_uri.startswith("s3://" + bucket + "/")
    ):
        raise ValueError("spatial probe only accepts the review catalog and bucket")
    config = replace(
        load_spark_runtime_config(Path("/opt/flashflood/config/spark/local.yaml")),
        catalog_name=catalog,
        warehouse=catalog,
    )
    spark = build_spark_session(
        request.application_id,
        config=config,
        environ={**os.environ, "POLARIS_CATALOG": catalog},
        pipeline=request.pipeline,
        pipeline_run_id=request.pipeline_run_id,
        build_signature=request.build_signature,
    )
    spark.sparkContext.setLogLevel("WARN")
    store = SparkFileStore(spark)
    report = {}
    try:
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        from flashflood_data.pipelines.flood_events.frames import independent_frame
        from flashflood_data.pipelines.flood_events.quality import domain_quality_plan
        from flashflood_data.pipelines.flood_events.spark_job import _evaluate
        from flashflood_data.shared.quality.policy import load_quality_policy

        events = spark.table(
            ".".join(
                "`" + p + "`"
                for p in (catalog, "silver", "silver_flood_events", event_run, "events")
            )
        )
        basins = spark.table(f"{catalog}.silver.dim_basin")
        if events.count() != 1 or basins.count() != 2:
            raise ValueError("spatial probe is restricted to the 1-event/2-basin fixtures")
        raw_events = events
        evidence_table = ".".join(
            "`" + p + "`" for p in (catalog, "silver", "silver_flood_events", event_run, "evidence")
        )
        evidence = independent_frame(spark.table(evidence_table))
        checked = independent_frame(events).withColumn(
            "_key_count", F.count("*").over(Window.partitionBy("flood_event_id", "event_revision"))
        )
        identities = (
            evidence.select("flood_event_id", "event_revision")
            .dropDuplicates()
            .withColumn("_has_evidence", F.lit(True))
        )
        policy = load_quality_policy(
            Path("/opt/flashflood/config/quality/silver_flood_events.yaml")
        )
        events = _evaluate(
            checked.join(identities, ["flood_event_id", "event_revision"], "left"),
            domain_quality_plan(policy, "observed_flood_event"),
            run_id=request.pipeline_run_id,
            dataset="silver.observed_flood_event",
            keys=("flood_event_id", "event_revision"),
        ).accepted
        minimal_events = events.select(
            "flood_event_id",
            "event_revision",
            "geometry_wkb",
            "geometry_kind",
            "crs",
            "footprint_verified",
        )
        minimal_basins = basins.select("basin_id", "basin_version", "geometry_wkb", "crs")
        for mode in ("nonequi", "none"):
            spark.conf.set("sedona.join.optimizationmode", mode)
            for label, e, b in (
                ("raw", raw_events, basins),
                ("full", events, basins),
                ("minimal", minimal_events, minimal_basins),
            ):
                key = mode + "_" + label
                try:
                    links = link_event_basin_frame(e, b)
                    found = links.collect()
                    report[key] = {"status": "passed", "count": len(found)}
                except Exception as error:  # noqa: BLE001 - report each independent diagnostic case
                    current = getattr(error, "java_exception", None)
                    messages = []
                    for _ in range(8):
                        if current is None:
                            break
                        messages.append(str(current.toString()))
                        current = current.getCause()
                    report[key] = {
                        "status": "failed",
                        "message": " | ".join(reversed(messages))[:1800] or str(error)[:1800],
                    }
        from flashflood_data.pipelines.flood_events.staging import has_rows, stage_frame

        basin_table = f"{catalog}.silver.dim_basin"
        basin_snapshot = spark.sql(
            f"SELECT snapshot_id FROM {basin_table}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).first()[0]
        for action in ("collect", "probe", "count"):
            for filtered in (False, True):
                key = f"pinned_{filtered}_{action}"
                try:
                    pinned = spark.read.option("versionAsOf", str(basin_snapshot)).table(
                        basin_table
                    )
                    if filtered:
                        pinned = pinned.filter(F.col("basin_version") == "fixture-basin-v1")
                    links = link_event_basin_frame(events, pinned)
                    value = (
                        len(links.collect())
                        if action == "collect"
                        else has_rows(links)
                        if action == "probe"
                        else links.limit(1).count()
                    )
                    report[key] = {"status": "passed", "value": value}
                except Exception as error:  # noqa: BLE001 - bounded diagnostic cases
                    report[key] = {"status": "failed", "message": str(error)[:500]}
        try:
            staged = stage_frame(
                spark,
                link_event_basin_frame(events, basins),
                request=request,
                table_name="basin_links",
                catalog=catalog,
                store=store,
                bucket=bucket,
            )
            report["stage"] = {"status": "passed", "count": staged.count()}
        except Exception as error:  # noqa: BLE001 - bounded diagnostic case
            report["stage"] = {"status": "failed", "message": str(error)[-3500:]}
        # Test plain scalar predicates without spatial-join rewrite or a window.
        try:
            e = minimal_events.select(
                "flood_event_id", F.expr("ST_GeomFromWKB(geometry_wkb)").alias("eg")
            )
            b = minimal_basins.select(
                "basin_id", F.expr("ST_GeomFromWKB(geometry_wkb)").alias("bg")
            )
            report["basic_predicate"] = {
                "count": e.crossJoin(b).filter(F.expr("ST_Intersects(eg,bg)")).count(),
                "status": "passed",
            }
        except Exception as error:  # noqa: BLE001 - report each independent diagnostic case
            report["basic_predicate"] = {"status": "failed", "message": str(error)[:1800]}
        store.put(request.output_manifest_uri, json.dumps(report).encode())
        return SparkApplicationResult(
            request.application_id, "succeeded", request.output_manifest_uri
        )
    finally:
        store.io.close()
        spark.stop()
