"""Plan changed event scopes from the inputs of a durable, matching publication."""

from flashflood_data.pipelines.flood_events.config import gazetteer_identity
from flashflood_data.shared.spark.models import PinnedSnapshot

EVENT_OUTPUTS = (
    "silver.observed_flood_event",
    "silver.event_evidence",
    "silver.event_basin",
)
SCOPE = ["admin_id", "event_type"]


def active_mentions(mentions, documents, *, config, admin_snapshot_id):
    from pyspark.sql import functions as F

    return mentions.join(
        documents.filter("is_current = true").select("document_id", "document_version"),
        ["document_id", "document_version"],
    ).filter(
        (F.col("extractor_version") == config.extractor_version)
        & (F.col("gazetteer_version") == gazetteer_identity(config))
        & (F.col("admin_snapshot_id") == admin_snapshot_id)
    )


def checkpoint_inputs(refs, *, admin_table):
    """Incomplete/ambiguous audit evidence is never a reason to skip computation."""
    required = {
        "silver.source_document",
        "silver.flood_event_mention",
        "silver.dim_basin",
        admin_table,
    }
    inputs = [r for r in refs if r["role"] == "input"]
    if len(inputs) != len(required) or {r["table_name"] for r in inputs} != required:
        return None
    return {r["table_name"]: int(r["iceberg_snapshot_id"]) for r in inputs}


def load_event_checkpoint(spark, manager, *, config_hash, admin_table):
    """Use a successful run only when all three live outputs still match its audit.

    This is a cache hint under the existing single writer, not a new business input.
    A missing checkpoint, changed policy, partial commit or expired snapshot causes
    a full calculation. Business rows never reach the driver.
    """
    from pyspark.sql import functions as F

    try:
        outputs = manager.pin(spark, EVENT_OUTPUTS)
    except ValueError:  # Initial tables have no snapshot yet.
        return None
    runs = spark.table(manager.qualify("meta.pipeline_runs")).filter(
        (F.col("job_name") == "silver_flood_events")
        & F.col("status").isin("succeeded", "succeeded_with_warning")
        & (F.col("config_hash") == config_hash)
    )
    recorded = F.from_json(F.col("metrics_json"), "struct<output_snapshots:map<string,bigint>>")[
        "output_snapshots"
    ]
    for pin in outputs:
        runs = runs.filter(recorded[pin.table] == pin.snapshot_id)
    matched = (
        runs.orderBy(F.col("finished_at").desc(), F.col("pipeline_run_id").desc())
        .select("pipeline_run_id")
        .limit(1)
        .collect()
    )
    if not matched:
        return None
    run_id = matched[0]["pipeline_run_id"]
    refs = (
        spark.table(manager.qualify("meta.table_snapshot_ref"))
        .filter(F.col("pipeline_run_id") == run_id)
        .select("table_name", "iceberg_snapshot_id", "role")
        .collect()
    )
    inputs = checkpoint_inputs(refs, admin_table=admin_table)
    if inputs is None:
        return None
    for table, snapshot in inputs.items():
        if (
            not spark.sql(f"SELECT snapshot_id FROM {manager.qualify(table)}.snapshots")
            .filter(F.col("snapshot_id") == snapshot)
            .limit(1)
            .count()
        ):
            return None
    return {"pipeline_run_id": run_id, "inputs": inputs}


def changed_event_scopes(current, previous=None):
    """A revision/move/removal dirties both old and new accepted scopes."""
    current = current.filter("review_status = 'accepted'")
    if previous is None:
        return current.select(*SCOPE).dropDuplicates()
    previous = previous.filter("review_status = 'accepted'")
    added = current.join(previous.select("mention_id"), "mention_id", "left_anti")
    removed = previous.join(current.select("mention_id"), "mention_id", "left_anti")
    return added.select(*SCOPE).unionByName(removed.select(*SCOPE)).dropDuplicates()


def previous_active_mentions(spark, manager, checkpoint, *, config):
    inputs = checkpoint["inputs"]
    return active_mentions(
        manager.read(
            spark,
            PinnedSnapshot("silver.flood_event_mention", inputs["silver.flood_event_mention"]),
        ),
        manager.read(
            spark, PinnedSnapshot("silver.source_document", inputs["silver.source_document"])
        ),
        config=config,
        admin_snapshot_id=inputs[config.admin_input_table],
    )


def basin_link_candidates(previous, updated, *, rebuild_all):
    """A basin change must also relink preserved events without current mentions."""
    updated = updated.select(*previous.columns)
    if not rebuild_all:
        return updated
    retained = previous.filter("is_current = true").join(
        updated.select("flood_event_id"), "flood_event_id", "left_anti"
    )
    return retained.select(*updated.columns).unionByName(updated)
