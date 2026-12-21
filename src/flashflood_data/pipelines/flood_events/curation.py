"""Apply a human decision to an exact extraction, preserving the original evidence."""

import json
import struct

from flashflood_data.pipelines.flood_events.serialization import dumps, geometry_bytes


def apply_decision(row, decision, admin):
    if row["review_status"] != "needs_review" or any(
        row[k] != decision[k]
        for k in ("mention_id", "document_id", "document_version", "evidence_text_hash")
    ):
        raise ValueError("review does not match the pending evidence")
    facts = json.loads(row["raw_facts_json"])
    facts["review"] = decision
    if decision["action"] == "reject":
        return dict(row, review_status="rejected", raw_facts_json=dumps(facts))
    if not admin or admin["admin_id"] != decision["admin_id"] or not admin["geometry_wkb"]:
        raise ValueError("reviewed commune not present in pinned admin data")
    geometry, kind, crs = admin["geometry_wkb"], "admin", admin["crs"]
    if decision["longitude"] is not None:
        from shapely import from_wkb
        from shapely.geometry import Point

        lon, lat = decision["longitude"], decision["latitude"]
        if crs != "EPSG:4326" or not from_wkb(geometry_bytes(geometry)).covers(Point(lon, lat)):
            raise ValueError("point outside selected commune")
        geometry, kind = struct.pack("<BIdd", 1, 1, lon, lat), "point"
    facts["damage_ambiguous"] = False
    return dict(
        row,
        **{
            k: decision[k]
            for k in (
                "admin_id",
                "event_type",
                "start_time",
                "end_time",
                "casualties",
                "affected_population",
                "damage_value",
            )
        },
        damage_unit="VND" if decision["damage_value"] is not None else None,
        place_text=admin["aliases"][0],
        time_precision=decision["precision"],
        geometry_wkb=geometry,
        geometry_kind=kind,
        crs=crs,
        footprint_verified=False,
        raw_facts_json=dumps(facts),
        review_status="accepted",
        quality_rule_ids=[],
        quality_status="passed",
    )


def reviewed_frame(prior, docs, admin, inventory, reviews, config):
    """Only re-evaluate previously published pending rows for current documents."""
    from pyspark.sql import functions as F

    from flashflood_data.pipelines.flood_events.mentions import (
        admin_record,
        select_current_admin_frame,
    )

    def update(payload, boundary):
        row = json.loads(payload)
        record = admin_record(json.loads(boundary), config) if boundary else None
        return dumps(apply_decision(row, reviews[row["mention_id"]], record))

    rows = prior.filter(
        (F.col("review_status") == "needs_review") & F.col("mention_id").isin(list(reviews))
    ).join(
        docs.select("document_id", "document_version"),
        ["document_id", "document_version"],
        "left_semi",
    )
    wanted = prior.sparkSession.createDataFrame(
        [(key, r.get("admin_id")) for key, r in reviews.items()], "mention_id string, wanted string"
    )
    rows = rows.select(
        "mention_id", F.to_json(F.struct("*"), options={"timeZone": "UTC"}).alias("payload")
    )
    places = select_current_admin_frame(admin, inventory, config=config).select(
        F.concat_ws(":", "source_id", "source_feature_id").alias("wanted"),
        F.to_json(
            F.struct("source_id", "source_feature_id", "source_fields_json", "geometry_wkb", "crs")
        ).alias("boundary"),
    )
    return (
        rows.join(F.broadcast(wanted), "mention_id")
        .join(F.broadcast(places), "wanted", "left")
        .select(
            F.from_json(
                F.udf(update, "string")("payload", "boundary"),
                prior.schema,
                options={"timeZone": "UTC"},
            ).alias("m")
        )
        .select("m.*")
        .withColumn("_evidence_valid", F.lit(True))
    )
