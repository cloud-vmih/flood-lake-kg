"""Domain evidence checks plus shared Spark DQ predicates."""

import hashlib

from flashflood_data.shared.spark.quality import SparkQualityRule, compile_quality_plan


def validate_mention(mention, document):
    rules = []
    text = document["content_text"]
    start, end = mention["evidence_start"], mention["evidence_end"]
    if (
        not (0 <= start < end <= len(text))
        or text[start:end] != mention["evidence_text"]
        or hashlib.sha256(text[start:end].encode()).hexdigest() != mention["evidence_text_hash"]
    ):
        rules.append("mention_evidence_valid")
    if (mention["document_id"], mention["document_version"]) != (
        document["document_id"],
        document["document_version"],
    ):
        rules.append("mention_evidence_valid")
    if not mention["observed"]:
        rules.append("mention_observed_flood")
    return tuple(sorted(set(rules)))


def domain_quality_plan(policy, table):
    predicates = {
        "flood_event_mention": {
            "mention_evidence_valid": "_evidence_valid",
            "mention_units_ambiguous": "coalesce(get_json_object(raw_facts_json, '$.damage_ambiguous'), 'false') <> 'true'",
            "mention_observed_flood": "observed = true",
            "mention_geometry_unverified": "geometry_kind IS NULL OR geometry_kind <> 'footprint' OR footprint_verified",
            "mention_place_ambiguous": "review_status <> 'needs_review' OR admin_id IS NOT NULL",
            "mention_time_unknown": "time_precision NOT IN ('unknown', 'month')",
        },
        "observed_flood_event": {
            "event_business_key_unique": "_key_count = 1",
            "event_evidence_exists": "_has_evidence",
            "event_footprint_verified": "geometry_kind IS NULL OR geometry_kind <> 'footprint' OR footprint_verified",
            "event_fact_conflict": "quality_status <> 'warning'",
        },
        "event_basin": {
            "event_basin_version_valid": "_basin_valid",
            "event_footprint_area_consistent": "_footprint_total_valid",
            "affected_area_verified_footprint": "affected_area_km2 IS NULL OR (footprint_verified AND relation_type = 'footprint_intersection' AND affected_area_km2 >= 0)",
        },
    }[table]
    selected = []
    for rule in policy.rules:
        if rule.enabled and rule.rule_id in predicates:
            selected.append(
                SparkQualityRule(
                    rule.rule_id, rule.rule_version, rule.severity, predicates[rule.rule_id]
                )
            )
    if set(predicates) - {r.rule_id for r in selected}:
        raise ValueError(f"missing required Flood DQ rules for {table}")
    return compile_quality_plan(selected)
