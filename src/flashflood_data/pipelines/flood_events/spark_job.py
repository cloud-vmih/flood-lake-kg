"""Flood Silver application: pinned reads, executor transforms, staging, DQ and MERGE."""

from __future__ import annotations

import json
import os
import re
import sys
import traceback
from dataclasses import asdict, replace
from datetime import datetime, timezone
from pathlib import Path

from flashflood_data.pipelines.flood_events.config import (
    gazetteer_identity,
    load_event_config,
    load_mention_config,
)
from flashflood_data.pipelines.flood_events.frames import independent_frame
from flashflood_data.pipelines.flood_events.models import EVENT_TABLE_KEYS
from flashflood_data.pipelines.flood_events.quality import domain_quality_plan
from flashflood_data.pipelines.flood_events.staging import SparkFileStore, stage_frame
from flashflood_data.shared.flood_review import BATCH_PATTERN, load_reviews, review_directory
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import (
    PublishedSnapshot,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import (
    SparkQualityOutcome,
    apply_quality_plan,
    build_quarantine_frame,
    quality_rows,
)
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_UTC = timezone.utc  # noqa: UP017 - Spark image Python 3.10
_PIPELINES = {
    "flood_event_mentions": ("source_document", "flood_event_mention"),
    "silver_flood_events": ("observed_flood_event", "event_evidence", "event_basin"),
}


def parse_arguments(request):
    if request.pipeline not in _PIPELINES:
        raise ValueError("unknown Flood application")
    if (
        not re.fullmatch(r"[0-9a-f]{64}", request.build_signature)
        or request.pipeline_run_id != "flood-" + request.build_signature
    ):
        raise ValueError("invalid Flood build identity")
    args = {}
    for raw in request.arguments:
        name, sep, value = raw.partition("=")
        if not sep or not value or name in args:
            raise ValueError("invalid Flood application arguments")
        args[name] = value
    if (
        not {"config_hash"} <= set(args)
        or set(args) - {"config_hash", "catalog_name", "staging_bucket", "review_batch"}
        or ("review_batch" in args and not re.fullmatch(BATCH_PATTERN, args["review_batch"]))
        or (
            "catalog_name" in args
            and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", args["catalog_name"])
        )
        or (
            "staging_bucket" in args
            and not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", args["staging_bucket"])
        )
        or not re.fullmatch(r"[0-9a-f]{64}", args.get("config_hash", ""))
    ):
        raise ValueError("Flood application requires only the pinned config_hash")
    return args


def _evaluate(frame, plan, *, run_id, dataset, keys):
    if frame.limit(1).count():
        return apply_quality_plan(
            frame, plan, pipeline_run_id=run_id, dataset_id=dataset, key_fields=keys
        )
    findings = tuple(
        QualityFinding(
            r.rule_id, "passed", r.severity, {"failed_row_count": 0}, 0, r.rule_version, dataset
        )
        for r in plan.rules
    )
    return SparkQualityOutcome(frame, frame.limit(0), findings, False, "passed")


def _publish(spark, manager, name, frame, keys):
    target = manager.qualify(name)
    schema = spark.table(target).schema
    from pyspark.sql import functions as F

    frame = frame.select(
        *[F.col(field.name).cast(field.dataType).alias(field.name) for field in schema]
    )
    if frame.limit(1).count():
        # Spark 4.1/Iceberg MERGE can leak TableReference nodes from an Iceberg
        # source/temp view into its rewrite. A distributed RDD boundary keeps
        # that source query separate; no rows are collected into the driver.
        independent = independent_frame(frame)
        return SparkTablePublisher(spark, target).publish(
            independent, key_fields=keys, mode="merge"
        )
    # An initial empty append creates an Iceberg snapshot without inventing a business row.
    snapshots = spark.sql(
        f"SELECT snapshot_id FROM {target}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    if not snapshots:
        frame.writeTo(target).append()
        snapshots = spark.sql(
            f"SELECT snapshot_id FROM {target}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()
    if not snapshots:
        raise RuntimeError(f"catalog did not create an empty snapshot for {name}")
    return PublishedSnapshot(
        name,
        int(snapshots[0]["snapshot_id"]),
        spark.table(target).count(),
        spark.sql(f"SELECT file_path FROM {target}.files").count(),
    )


def _run(request, root=Path("/opt/flashflood")):
    args = parse_arguments(request)
    mentions_config = load_mention_config(root / "config/pipelines/flood_events/mentions.yaml")
    event_config = load_event_config(root / "config/pipelines/flood_events/events.yaml")
    config = mentions_config if request.pipeline == "flood_event_mentions" else event_config
    policy = load_quality_policy(root / config.quality_policy_path)
    from flashflood_data.pipelines.flood_events.config import flood_config_hash

    reviews = load_reviews(review_directory(root), batch=args.get("review_batch"))
    if args["config_hash"] != flood_config_hash(
        mentions_config, event_config, root, request.pipeline, reviews=reviews
    ):
        raise ValueError("Flood config changed after planning")
    runtime_config = load_spark_runtime_config(root / "config/spark/local.yaml")
    environment = dict(os.environ)
    if "catalog_name" in args:
        runtime_config = replace(
            runtime_config, catalog_name=args["catalog_name"], warehouse=args["catalog_name"]
        )
        environment["POLARIS_CATALOG"] = args["catalog_name"]
    spark = build_spark_session(
        request.application_id,
        config=runtime_config,
        environ=environment,
        pipeline=request.pipeline,
        pipeline_run_id=request.pipeline_run_id,
        build_signature=request.build_signature,
    )
    spark.sparkContext.setLogLevel("WARN")
    store = None
    phase = "read_inputs"
    try:
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        from flashflood_data.pipelines.flood_events.events import (
            consolidate_event_frames,
            preserve_revision_history,
        )

        manager = SparkSnapshotManager(runtime_config.catalog_name)
        pins = {s.table: s for s in request.snapshots}
        store = SparkFileStore(spark)
        frames, checks, quarantine = {}, [], []
        incremental_metrics = None

        def staged(frame, name):
            nonlocal phase
            phase = "stage:" + name
            return stage_frame(
                spark,
                frame,
                request=request,
                table_name=name,
                catalog=runtime_config.catalog_name,
                store=store,
                bucket=args.get("staging_bucket", "warehouse"),
            )

        def dq(frame, name, pin):
            nonlocal phase
            phase = "quality:" + name
            plan = domain_quality_plan(policy, name)
            outcome = _evaluate(
                frame,
                plan,
                run_id=request.pipeline_run_id,
                dataset="silver." + name,
                keys=EVENT_TABLE_KEYS[name],
            )
            checks.extend(
                quality_rows(
                    outcome.findings,
                    pipeline_run_id=request.pipeline_run_id,
                    dataset_id="silver." + name,
                    checked_at=datetime.now(_UTC),
                )
            )
            if outcome.blocked:
                raise ValueError(f"fatal Flood quality finding in {name}")
            if outcome.rejected.limit(1).count():
                quarantine.append(
                    build_quarantine_frame(
                        outcome.rejected,
                        pipeline_run_id=request.pipeline_run_id,
                        target_dataset_id="silver." + name,
                        quality_policy_id=policy.policy_id,
                        input_table=pin.table,
                        input_snapshot_id=pin.snapshot_id,
                        parser_version=config.contract_version,
                        rejected_at=datetime.now(_UTC),
                    )
                )
            return outcome.accepted

        if request.pipeline == "flood_event_mentions":
            from flashflood_data.pipelines.flood_events.document_revision import (
                DocumentRevisionPolicy,
            )
            from flashflood_data.pipelines.flood_events.mentions import extract_mentions_frame
            from flashflood_data.pipelines.flood_events.reader import build_source_document_frame

            bronze_pins = tuple(
                s
                for s in request.snapshots
                if s.table in mentions_config.input_tables or s.table == "meta.source_objects"
            )
            docs = staged(
                build_source_document_frame(
                    spark,
                    bronze_pins,
                    catalog_name=runtime_config.catalog_name,
                    policy=DocumentRevisionPolicy(version=mentions_config.revision_policy_version),
                ),
                "documents",
            )
            admin_pin = pins[mentions_config.admin_input_table]
            prior_mentions = spark.table(manager.qualify("silver.flood_event_mention"))
            reusable = prior_mentions.filter(
                (F.col("extractor_version") == mentions_config.extractor_version)
                & (F.col("gazetteer_version") == gazetteer_identity(mentions_config))
                & (F.col("admin_snapshot_id") == admin_pin.snapshot_id)
            )
            dirty = docs.join(
                reusable.select("document_id", "document_version").dropDuplicates(),
                ["document_id", "document_version"],
                "left_anti",
            )
            extracted = extract_mentions_frame(
                dirty,
                manager.read(spark, admin_pin),
                manager.read(spark, pins["meta.source_objects"]),
                config=mentions_config,
                admin_snapshot_id=admin_pin.snapshot_id,
                schema=spark.table(manager.qualify("silver.flood_event_mention")).schema,
            )
            if reviews:
                from flashflood_data.pipelines.flood_events.curation import reviewed_frame

                corrected = reviewed_frame(
                    reusable,
                    docs,
                    manager.read(spark, admin_pin),
                    manager.read(spark, pins["meta.source_objects"]),
                    reviews,
                    mentions_config,
                )
                extracted = extracted.unionByName(corrected)
            valid = dq(staged(extracted, "mentions"), "flood_event_mention", bronze_pins[0])
            # Freeze the complete history before any business commit so retry
            # reuses the exact pre-commit interpretation and current flags.
            frames["source_document"] = staged(
                preserve_revision_history(
                    spark.table(manager.qualify("silver.source_document")),
                    docs,
                    identity="document_id",
                    version="document_version",
                ),
                "document_history",
            )
            frames["flood_event_mention"] = valid
        else:
            from flashflood_data.pipelines.flood_events.basin_link import link_event_basin_frame
            from flashflood_data.pipelines.flood_events.incremental import (
                SCOPE,
                active_mentions,
                basin_link_candidates,
                changed_event_scopes,
                load_event_checkpoint,
                previous_active_mentions,
            )

            required = {
                "silver.source_document",
                "silver.flood_event_mention",
                "silver.dim_basin",
                mentions_config.admin_input_table,
            }
            if set(pins) != required:
                raise ValueError("event job input snapshots do not match contract")
            mentions = active_mentions(
                manager.read(spark, pins["silver.flood_event_mention"]),
                manager.read(spark, pins["silver.source_document"]),
                config=mentions_config,
                admin_snapshot_id=pins[mentions_config.admin_input_table].snapshot_id,
            )
            previous = spark.table(manager.qualify("silver.observed_flood_event"))
            phase = "plan_dirty_scopes"
            checkpoint = load_event_checkpoint(
                spark,
                manager,
                config_hash=args["config_hash"],
                admin_table=mentions_config.admin_input_table,
            )
            prior = (
                previous_active_mentions(spark, manager, checkpoint, config=mentions_config)
                if checkpoint
                else None
            )
            scopes = staged(changed_event_scopes(mentions, prior), "event_scopes").cache()
            relink_all = (
                checkpoint is None
                or checkpoint["inputs"]["silver.dim_basin"] != pins["silver.dim_basin"].snapshot_id
            )
            incremental_metrics = {
                "mode": "delta" if checkpoint else "full",
                "checkpoint_run_id": checkpoint["pipeline_run_id"] if checkpoint else None,
                "dirty_scope_count": scopes.count(),
                "relink_all": relink_all,
            }
            # The control row and scope set are immutable staging artifacts too:
            # a retry after partial publication must replay the original delta.
            incremental_metrics = (
                staged(
                    spark.createDataFrame(
                        [incremental_metrics],
                        "mode string, checkpoint_run_id string, dirty_scope_count long, relink_all boolean",
                    ),
                    "event_plan",
                )
                .first()
                .asDict()
            )
            relink_all = incremental_metrics["relink_all"]
            selected = mentions.join(scopes, SCOPE, "left_semi")
            phase = "consolidate"
            events, evidence = consolidate_event_frames(
                selected,
                previous.join(scopes, SCOPE, "left_semi"),
                config=event_config,
                event_schema=previous.schema,
                evidence_schema=spark.table(manager.qualify("silver.event_evidence")).schema,
            )
            # Stage the exact event payload BEFORE committing any business output. Retry reuses it.
            events, evidence = staged(events, "events"), staged(evidence, "evidence")
            # Keep the nullable JSON/staging schemas stable across the evidence
            # join and DQ plan; Spark 4.1 rewrites Iceberg-backed local aggregates.
            events = independent_frame(events)
            evidence = independent_frame(evidence)
            events = events.withColumn(
                "_key_count",
                F.count("*").over(Window.partitionBy("flood_event_id", "event_revision")),
            )
            evidence_ids = (
                evidence.select("flood_event_id", "event_revision")
                .dropDuplicates()
                .withColumn("_has_evidence", F.lit(True))
            )
            events = dq(
                events.join(evidence_ids, ["flood_event_id", "event_revision"], "left"),
                "observed_flood_event",
                pins["silver.flood_event_mention"],
            )
            evidence = evidence.join(
                events.select("flood_event_id", "event_revision"),
                ["flood_event_id", "event_revision"],
            )
            phase = "select_basin_version"
            basins = manager.read(spark, pins["silver.dim_basin"])
            # One coherent topology version, never mix independently ranked per-basin versions.
            latest = (
                basins.select("basin_version", "valid_from")
                .dropDuplicates()
                .orderBy(F.col("valid_from").desc(), F.col("basin_version").desc())
                .limit(1)
                .collect()
            )
            if not latest:
                raise ValueError("pinned basin snapshot contains no basin version")
            # One metadata row only: avoid a self-join to the same Iceberg scan.
            basins = basins.filter(F.col("basin_version") == latest[0]["basin_version"])
            phase = "link_basins"
            link_events = basin_link_candidates(previous, events, rebuild_all=relink_all)
            links = link_event_basin_frame(
                link_events, basins, method_version=event_config.basin_link_version
            )
            links = dq(staged(links, "basin_links"), "event_basin", pins["silver.dim_basin"])
            incremental_metrics["linked_event_count"] = (
                links.select("flood_event_id").distinct().count()
            )
            history = preserve_revision_history(
                previous,
                events.select(*previous.columns),
                identity="flood_event_id",
                version="event_revision",
            )
            # Absence/rejection is not an explicit event retraction. Preserve prior valid
            # current events unless a new accepted canonical revision supersedes them.
            frames.update(
                observed_flood_event=staged(history, "event_history"),
                event_evidence=evidence,
                event_basin=links,
            )
        # Quarantine commits precede business publication; failure leaves good output untouched.
        outputs = []
        if quarantine:
            rejected = quarantine[0]
            for extra in quarantine[1:]:
                rejected = rejected.unionByName(extra)
            outputs.append(
                _publish(
                    spark,
                    manager,
                    "quarantine.rejected_rows",
                    rejected.dropDuplicates(["rejection_id"]),
                    ("rejection_id",),
                )
            )
        for name in _PIPELINES[request.pipeline]:
            outputs.append(
                _publish(spark, manager, "silver." + name, frames[name], EVENT_TABLE_KEYS[name])
            )
        manifest = json.dumps(
            {
                "application_id": request.application_id,
                "pipeline_run_id": request.pipeline_run_id,
                "build_signature": request.build_signature,
                "outputs": [asdict(o) for o in outputs],
                "quality_rows": [{**r, "checked_at": r["checked_at"].isoformat()} for r in checks],
                "incremental": incremental_metrics,
            },
            sort_keys=True,
        )
        store.put(request.output_manifest_uri, manifest.encode())
        return SparkApplicationResult(
            request.application_id, "succeeded", request.output_manifest_uri, tuple(outputs)
        )
    except Exception as error:
        if store:
            message = str(error)
            java_error = getattr(error, "java_exception", None)
            causes = []
            for _ in range(8):
                if java_error is None:
                    break
                causes.append(str(java_error.toString()))
                java_error = java_error.getCause()
            if causes:
                message = "\nCAUSED BY: ".join(reversed(causes))
            for key, value in environment.items():
                if value and any(
                    part in key.upper() for part in ("SECRET", "PASSWORD", "TOKEN", "ACCESS_KEY")
                ):
                    message = message.replace(value, "[REDACTED]")
            failure = {
                "application_id": request.application_id,
                "pipeline_run_id": request.pipeline_run_id,
                "build_signature": request.build_signature,
                "status": "failed",
                "error_type": type(error).__name__,
                "error_message": phase + ": " + message[:6000],
                "outputs": [],
            }
            try:
                store.put(request.output_manifest_uri, json.dumps(failure).encode())
            except Exception:  # noqa: BLE001 - retain the primary Spark failure
                print("flood_failure_manifest_write_failed", file=sys.stderr)
        raise
    finally:
        if store:
            store.io.close()
        spark.stop()


def run(request):
    try:
        return _run(request)
    except Exception as error:  # noqa: BLE001 - Spark process boundary
        traceback.print_exc()
        return SparkApplicationResult(
            request.application_id,
            "failed",
            None,
            error_code="flood_" + type(error).__name__.lower(),
        )
