"""Consolidation runs as grouped Spark executor UDFs, with live idempotent event state."""

import json

from flashflood_data.pipelines.flood_events.consolidate import consolidate_scope
from flashflood_data.pipelines.flood_events.serialization import dumps


def consolidate_event_frames(mentions, previous, *, config, event_schema, evidence_schema):
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, StringType, StructField, StructType

    def consolidate(rows, previous_rows):
        events, evidence, _ = consolidate_scope(
            [json.loads(r) for r in rows or []],
            [json.loads(r) for r in previous_rows or []],
            config=config,
        )
        return {
            "events": [dumps(row) for row in events],
            "evidence": [dumps(row) for row in evidence],
        }

    active = mentions.filter("review_status = 'accepted'")
    grouped = active.groupBy("admin_id", "event_type").agg(
        F.collect_list(F.to_json(F.struct(*active.columns), options={"timeZone": "UTC"})).alias(
            "_mentions"
        )
    )
    if previous.limit(1).count():
        old = (
            previous.filter("is_current = true")
            .groupBy("admin_id", "event_type")
            .agg(
                F.collect_list(
                    F.to_json(F.struct(*previous.columns), options={"timeZone": "UTC"})
                ).alias("_previous")
            )
        )
        groups = grouped.join(old, ["admin_id", "event_type"], "left")
    else:
        groups = grouped.withColumn("_previous", F.array().cast("array<string>"))
    schema = StructType(
        [
            StructField("events", ArrayType(StringType())),
            StructField("evidence", ArrayType(StringType())),
        ]
    )
    output = groups.select(
        F.udf(consolidate, schema)("_mentions", "_previous").alias("_result")
    ).cache()
    events = (
        output.select(F.explode("_result.events").alias("_json"))
        .select(F.from_json("_json", event_schema, options={"timeZone": "UTC"}).alias("r"))
        .select("r.*")
    )
    evidence = (
        output.select(F.explode("_result.evidence").alias("_json"))
        .select(F.from_json("_json", evidence_schema).alias("r"))
        .select("r.*")
    )
    return events, evidence


def preserve_revision_history(previous, current, *, identity, version):
    """Demote only superseded identities, preserving all historical rows in one MERGE frame."""
    from pyspark.sql import functions as F

    if not previous.limit(1).count():
        return current
    keys = current.select(identity, F.col(version).alias("_current_version")).dropDuplicates()
    affected = (
        previous.join(keys, identity, "inner")
        .withColumn("is_current", F.col(version) == F.col("_current_version"))
        .drop("_current_version")
    )
    untouched = affected.join(current.select(identity, version), [identity, version], "left_anti")
    return untouched.select(*current.columns).unionByName(current)
