"""Lazy executor extraction and versioned administrative resolution."""

import json

from flashflood_data.pipelines.flood_events.config import gazetteer_identity
from flashflood_data.pipelines.flood_events.extractors.rules import RuleMentionExtractor
from flashflood_data.pipelines.flood_events.gazetteer import normalized_name, resolve_mention
from flashflood_data.pipelines.flood_events.quality import validate_mention
from flashflood_data.pipelines.flood_events.serialization import dumps


def admin_record(row, config):
    fields = json.loads(row["source_fields_json"])
    names = sorted(
        {
            fields[name].strip()
            for name in config.admin_name_fields
            if isinstance(fields.get(name), str) and fields[name].strip()
        }
    )
    # Use only complete administrative names from the pinned boundary feature.
    # The resolver still checks validity dates and rejects multiple matching units.
    former = fields.get("a05_truocsn") or fields.get("predecessors_text")
    if names and isinstance(former, str) and "mot phan" not in normalized_name(former):
        aliases = {
            part.strip()
            for part in former.split(",")
            if part.strip().casefold().startswith(("xã ", "phường ", "thị trấn "))
        }
        names = sorted(set(names) | aliases)
    return {
        "admin_id": row["source_id"] + ":" + row["source_feature_id"],
        "aliases": names,
        "geometry_wkb": row["geometry_wkb"],
        "crs": row["crs"],
        "valid_from": config.admin_valid_from,
        "admin_level": "commune",
    }


def select_current_admin_frame(admin, inventory, *, config):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # Each commune is a separate asset in this provider. Select a revision per
    # asset, not one object for the entire source, within one approved version.
    meta = (
        inventory.filter(
            (F.col("source_id") == config.admin_source_id)
            & (F.col("source_version") == config.admin_source_version)
            & (F.col("status") == "available")
        )
        .withColumn(
            "_rank",
            F.row_number().over(
                Window.partitionBy("source_id", "asset_id").orderBy(
                    F.col("retrieved_at").desc(), F.col("object_id").desc()
                )
            ),
        )
        .filter("_rank = 1")
        .select("object_id")
    )
    return admin.filter(
        (F.col("source_id") == config.admin_source_id)
        & F.col("quality_status").isin("passed", "warning")
    ).join(meta, "object_id")


def extract_mentions_frame(documents, admin, inventory, *, config, admin_snapshot_id, schema):
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, BooleanType, StringType

    def extract(payload):
        doc = json.loads(payload)
        result = []
        for item in RuleMentionExtractor(
            config.extractor_version,
            gazetteer_identity(config),
            timezone_name=config.event_timezone,
            reviewed_locations=config.reviewed_locations,
        ).extract(doc):
            item["_evidence_valid"] = not validate_mention(item, doc)
            result.append(dumps(item))
        return result

    def aliases(payload):
        return dumps(admin_record(json.loads(payload), config))

    def resolve(payload, records):
        row = json.loads(payload)
        candidates = [json.loads(r) for r in records if r]
        result = resolve_mention(row, candidates, admin_snapshot_id)
        return dumps(result)

    raw = documents.select(
        F.explode(
            F.udf(extract, ArrayType(StringType()))(
                F.to_json(F.struct("*"), options={"timeZone": "UTC"})
            )
        ).alias("_mention_json")
    )
    raw = raw.withColumn(
        "_place",
        F.udf(normalized_name, "string")(
            F.coalesce(F.get_json_object("_mention_json", "$.place_text"), F.lit(""))
        ),
    )
    selected = select_current_admin_frame(admin, inventory, config=config)
    records = selected.select(
        F.udf(aliases, "string")(F.to_json(F.struct("*"))).alias("_admin_json")
    )
    records = records.withColumn(
        "_aliases",
        F.udf(
            lambda payload: [normalized_name(a) for a in json.loads(payload)["aliases"]],
            ArrayType(StringType()),
        )("_admin_json"),
    )
    joined = raw.join(
        F.broadcast(records),
        F.expr("exists(_aliases, a -> instr(concat(' ', _place, ' '), concat(' ', a, ' ')) > 0)"),
        "left",
    )
    grouped = joined.groupBy("_mention_json").agg(
        F.collect_list("_admin_json").alias("_candidates")
    )
    output_schema = schema.add("_evidence_valid", BooleanType())
    return grouped.select(
        F.from_json(
            F.udf(resolve, "string")("_mention_json", "_candidates"),
            output_schema,
            options={"timeZone": "UTC"},
        ).alias("mention")
    ).select("mention.*")
