"""Read published 3h assessment coverage and flood evidence from pinned Iceberg snapshots."""

import argparse
import csv
import json
import re
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from flashflood_data.pipelines.gold_basin_flood_assessment.config import CONFIG_PATH, load_config

_TABLES = {
    "assessment": "gold.basin_flood_assessment",
    "runs": "meta.pipeline_runs",
    "snapshot_refs": "meta.table_snapshot_ref",
    "events": "silver.observed_flood_event",
    "basins": "silver.event_basin",
    "evidence": "silver.event_evidence",
    "mentions": "silver.flood_event_mention",
    "documents": "silver.source_document",
    "weather": "silver.basin_weather_value",
}


def event_readiness(row, *, max_event_hours):
    """Identify whether a Silver record can be reviewed for an offline split."""
    reasons = []
    if row["event_type"] != "flash_flood":
        reasons.append("EVENT_TYPE_REVIEW")
    if row["review_status"] != "accepted" or row["quality_status"] != "passed":
        reasons.append("EVENT_REVIEW_REQUIRED")
    start = datetime.fromisoformat(row["start_utc"]) if row["start_utc"] else None
    end = datetime.fromisoformat(row["end_utc"]) if row["end_utc"] else None
    precision = row["time_precision"]
    if (
        not start
        or precision not in {"exact", "range"}
        or (precision == "range" and (end is None or end == start))
        or (end is not None and not timedelta() <= end - start <= timedelta(hours=max_event_hours))
    ):
        reasons.append("TIME_TOO_COARSE")
    if not row["precise_basins"]:
        reasons.append("NO_PRECISE_BASIN_LINK")
    if not row["source_count"]:
        reasons.append("NO_SOURCE_URL")
    if not row["complete_precise_targets"]:
        reasons.append("NO_COMPLETE_MATCHED_3H_TARGET")
    return reasons


def assessment_cte():
    # Pick the latest audited result per basin, target and model context.
    return """
    audited AS (
      SELECT a.*,
        row_number() OVER (
          PARTITION BY a.run_mode, a.configuration_id, a.basin_version, a.basin_id, a.target_time
          ORDER BY a.as_of_time DESC, a.published_at DESC, a.assessment_id DESC
        ) AS revision_order
      FROM assessment a
      WHERE a.assessment_type = 'CURRENT' AND a.window_hours = 3
        AND EXISTS (
            SELECT 1 FROM runs r
            WHERE r.pipeline_run_id = a.assessment_set_id
              AND r.job_name = 'gold_basin_flood_assessment'
              AND r.status IN ('succeeded', 'succeeded_with_warning')
              AND json_extract_scalar(r.metrics_json, '$.build_metadata.is_full_scope') = 'true'
              AND EXISTS (
                SELECT 1 FROM snapshot_refs s
                WHERE s.pipeline_run_id = r.pipeline_run_id AND s.role = 'output'
                  AND s.table_name = 'gold.basin_flood_assessment'
                  AND s.iceberg_snapshot_id = try_cast(json_extract_scalar(
                    r.metrics_json, '$.output_snapshots["gold.basin_flood_assessment"]'
                  ) AS bigint)
              )
        )
    ),
    current_3h AS (
      SELECT *, coalesce(
        is_finite(excess_rainfall_mm) AND excess_rainfall_mm >= 0
        AND is_finite(runoff_mm) AND runoff_mm >= 0
        AND quality_status IN ('passed', 'warning'), false
      ) AS both_signals
      FROM audited WHERE revision_order = 1
    )
    """


def _assessment_sql():
    return """
      SELECT run_mode, configuration_id, basin_version, spatial_scope_id,
             count(*) AS basin_targets, count(DISTINCT basin_id) AS basins,
             count(DISTINCT target_time) AS target_hours,
             to_iso8601(at_timezone(min(target_time), 'UTC')) AS first_target_utc,
             to_iso8601(at_timezone(max(target_time), 'UTC')) AS last_target_utc,
             count_if(both_signals) AS complete_basin_targets,
             count_if(both_signals AND rain_event_id IS NOT NULL AND rainfall_mm > 0)
               AS complete_wet_basin_targets,
             count(DISTINCT CASE WHEN both_signals AND rainfall_mm > 0 THEN rain_event_id END)
               AS wet_basin_storm_ids
      FROM current_3h GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4
    """


def _event_sql():
    # Administrative references remain candidates. Only mapped points or verified footprints
    # qualify for the stricter overlap check.
    return """
    , link_summary AS (
      SELECT e.flood_event_id, e.event_revision,
        count(DISTINCT b.basin_id) AS linked_basins,
        count(DISTINCT b.basin_id) FILTER (
          WHERE b.relation_type = 'point_location'
             OR (b.relation_type = 'footprint_intersection' AND b.footprint_verified)
        ) AS precise_basins,
        count(DISTINCT (a.basin_id, a.target_time)) FILTER (
          WHERE a.both_signals
        ) AS complete_candidate_basin_targets,
        count(DISTINCT (a.basin_id, a.target_time)) FILTER (
          WHERE a.both_signals AND (
            b.relation_type = 'point_location'
            OR (b.relation_type = 'footprint_intersection' AND b.footprint_verified)
          )
        ) AS complete_precise_targets
      FROM events e
      LEFT JOIN basins b ON b.flood_event_id = e.flood_event_id
        AND b.event_revision = e.event_revision AND b.quality_status = 'passed'
      LEFT JOIN current_3h a ON a.basin_id = b.basin_id AND a.basin_version = b.basin_version
        AND a.run_mode = 'retrospective'
        AND a.target_time >= e.start_time
        AND a.target_time < coalesce(e.end_time, e.start_time) + INTERVAL '1' HOUR
      WHERE e.is_current GROUP BY 1, 2
    ),
    supporting_documents AS (
      SELECT v.flood_event_id, v.event_revision, m.place_text,
        coalesce(
          nullif(trim(d.source_url), ''),
          nullif(trim(json_extract_scalar(d.source_fields_json, '$.original_fields["Link minh chứng"]')), '')
        ) AS evidence_url
      FROM evidence v
      JOIN mentions m ON m.mention_id = v.mention_id
      JOIN documents d ON d.document_id = m.document_id AND d.document_version = m.document_version
      WHERE v.evidence_role = 'supports' AND m.observed AND m.review_status = 'accepted'
    ),
    sources AS (
      SELECT v.flood_event_id, v.event_revision,
        count(DISTINCT evidence_url) AS source_count,
        array_sort(array_agg(DISTINCT evidence_url) FILTER (
          WHERE evidence_url IS NOT NULL
        )) AS source_urls,
        array_sort(array_agg(DISTINCT place_text) FILTER (
          WHERE nullif(trim(place_text), '') IS NOT NULL
        )) AS reported_places
      FROM supporting_documents v GROUP BY 1, 2
    )
    SELECT e.flood_event_id, e.event_revision, e.event_type,
      to_iso8601(at_timezone(e.start_time, 'UTC')) AS start_utc,
      to_iso8601(at_timezone(e.end_time, 'UTC')) AS end_utc,
      e.time_precision, e.admin_id, e.geometry_kind, e.review_status, e.quality_status,
      l.linked_basins, l.precise_basins, l.complete_candidate_basin_targets,
      l.complete_precise_targets, coalesce(s.source_count, 0) AS source_count,
      coalesce(s.source_urls, ARRAY[]) AS source_urls,
      coalesce(s.reported_places, ARRAY[]) AS reported_places
    FROM events e
    JOIN link_summary l ON l.flood_event_id = e.flood_event_id AND l.event_revision = e.event_revision
    LEFT JOIN sources s ON s.flood_event_id = e.flood_event_id AND s.event_revision = e.event_revision
    WHERE e.is_current ORDER BY e.start_time, e.flood_event_id
    """


def read_review_cases(path):
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if len({row["case_id"] for row in rows}) != len(rows):
        raise ValueError("Duplicate research case ID")
    cases = []
    for row in rows:
        local = datetime.fromisoformat(row["event_time_local"])
        utc = datetime.fromisoformat(row["event_time_utc"])
        if local.utcoffset() is None or utc.utcoffset() != timedelta() or local != utc:
            raise ValueError(f"Inconsistent timestamps for {row['case_id']}")
        if row["study_period"] == "within_2020_2026" and 2020 <= local.year <= 2026:
            if utc.minute or utc.second or utc.microsecond:
                raise ValueError(f"Review weather requires an aligned target for {row['case_id']}")
            cases.append({**row, "event_time_utc": utc})
    return cases


def load_silver_review(path):
    document = json.loads(path.read_text(encoding="utf-8"))
    if (
        document["schema_version"] != "silver-flood-review-v1"
        or document["unreported_windows"] != "unlabeled"
        or not document["episodes"]
    ):
        raise ValueError("Invalid Silver flood research manifest")
    episodes, storm_ids, event_ids = [], set(), set()
    for episode in document["episodes"]:
        storm_id = episode["storm_id"]
        if not storm_id or storm_id in storm_ids or not episode["events"]:
            raise ValueError("Each storm requires one unique ID and at least one Silver event")
        storm_ids.add(storm_id)
        targets = []
        for field in ("first_target_local", "last_target_local"):
            stamp = datetime.fromisoformat(episode[field])
            if stamp.utcoffset() is None or stamp.minute or stamp.second or stamp.microsecond:
                raise ValueError("Silver review targets must be timezone-aware hours")
            targets.append(stamp.astimezone(UTC))
        first, last = targets
        if not timedelta() <= last - first < timedelta(hours=72):
            raise ValueError(f"Invalid Silver review time span for {storm_id}")
        for event in episode["events"]:
            event_id, revision = event["flood_event_id"], event["event_revision"]
            if (
                not re.fullmatch(r"[0-9a-f]{64}", event_id)
                or type(revision) is not int or revision < 1
                or event_id in event_ids
            ):
                raise ValueError("Duplicate or invalid Silver flood event identity")
            event_ids.add(event_id)
        episodes.append({**episode, "first_target": first, "last_target": last})
    return episodes


def _weather_sql(first, last, basin_version, config, *, event=None):
    history = first - timedelta(hours=48)
    elapsed_hours = int((last - first) // timedelta(hours=1))
    basin_literal = "'" + basin_version.replace("'", "''") + "'"
    allow_era5 = str(config.allow_era5_precipitation_fallback).lower()
    allow_pdir = str(config.allow_pdir_now_fallback).lower()
    restrict_event = ""
    if event:
        restrict_event = f"""
          AND basin_id IN (
            SELECT basin_id FROM basins
            WHERE flood_event_id = '{event["flood_event_id"]}'
              AND event_revision = {event["event_revision"]}
              AND basin_version = {basin_literal} AND quality_status = 'passed'
          )
        """
    return f"""
    , domain AS (
      SELECT DISTINCT basin_id FROM current_3h
      WHERE basin_version = {basin_literal} AND run_mode = 'retrospective'
        {restrict_event}
    ),
    targets AS (
      SELECT date_add('hour', hour_offset, from_iso8601_timestamp('{first.isoformat()}')) AS target
      FROM UNNEST(sequence(0, {elapsed_hours})) AS x(hour_offset)
    ),
    candidate_hours AS (
      SELECT w.basin_id, w.window_end,
        bool_or(w.variable = 'precipitation') AS has_rain,
        bool_or(w.variable = 'surface_runoff') AS has_runoff
      FROM weather w JOIN domain d ON d.basin_id = w.basin_id
      WHERE w.basin_version = {basin_literal}
        AND w.window_start >= from_iso8601_timestamp('{history.isoformat()}')
        AND w.window_end <= from_iso8601_timestamp('{last.isoformat()}')
        AND w.window_end = w.window_start + INTERVAL '1' HOUR
        AND w.window_start = date_trunc('hour', w.window_start) AND w.valid_time = w.window_end
        AND w.vertical_level = 'surface' AND w.unit = 'mm' AND w.value_kind = 'interval_sum'
        AND w.available_at IS NOT NULL AND w.source_revision >= 0
        AND is_finite(w.value) AND w.value >= 0
        AND w.valid_coverage_fraction BETWEEN {config.minimum_weather_coverage} AND 1
        AND (
          (w.source_id = 'era5_land' AND w.source_product = 'reanalysis-era5-land'
            AND (w.variable = 'surface_runoff' OR ({allow_era5} AND w.variable = 'precipitation')))
          OR (w.source_id = 'gsmap' AND w.source_product = 'gauge_standard_v8'
            AND w.variable = 'precipitation')
          OR ({allow_pdir} AND w.source_id = 'pdir_now' AND w.source_product = 'pdir_now_hourly'
            AND w.variable = 'precipitation' AND w.model_run_time IS NULL)
        )
      GROUP BY 1, 2
    ),
    counts AS (
      SELECT t.target, d.basin_id,
        count_if(has_rain) AS rain_48h_hours,
        count_if(has_runoff) AS runoff_48h_hours,
        count_if(has_rain AND has_runoff
          AND window_end > t.target - INTERVAL '3' HOUR) AS paired_3h_hours
      FROM targets t LEFT JOIN domain d ON true
      LEFT JOIN candidate_hours h ON h.basin_id = d.basin_id
        AND h.window_end > t.target - INTERVAL '48' HOUR AND h.window_end <= t.target
      GROUP BY 1, 2
    )
    SELECT to_iso8601(at_timezone(target, 'UTC')) AS target_utc,
      count(basin_id) AS scope_basins, count_if(rain_48h_hours > 0) AS basins_with_any_rain,
      count_if(runoff_48h_hours > 0) AS basins_with_any_runoff,
      count_if(rain_48h_hours = 48) AS basins_with_rain_48h,
      count_if(runoff_48h_hours = 48) AS basins_with_runoff_48h,
      count_if(paired_3h_hours = 3) AS basins_with_both_at_3h_target
    FROM counts GROUP BY target ORDER BY target
    """


def run_inventory(server, query, *, max_event_hours, pins=None, review_cases=None,
                  silver_review=None, basin_version=None):
    if pins is None:
        statements = []
        for alias, table in _TABLES.items():
            namespace, name = table.split(".")
            statements.append(
                f"""SELECT '{alias}' AS alias, snapshot_id FROM lakehouse.{namespace}."{name}$refs"
                   WHERE name = 'main'"""
            )
        discovery = query(server, " UNION ALL ".join(statements))
        pins = {row["alias"]: int(row["snapshot_id"]) for row in discovery["rows"]}
    if set(pins) != _TABLES.keys() or any(type(ref) is not int or ref <= 0 for ref in pins.values()):
        raise ValueError(f"Required snapshots missing or invalid: {sorted(_TABLES.keys() - pins.keys())}")
    ctes = "WITH " + ",\n".join(
        f"{alias} AS (SELECT * FROM lakehouse.{table} FOR VERSION AS OF {pins[alias]})"
        for alias, table in _TABLES.items()
    ) + ",\n" + assessment_cte()
    assessment = query(server, ctes + _assessment_sql())
    observed = query(server, ctes + _event_sql())
    events = [
        {**row, "review_reasons": event_readiness(row, max_event_hours=max_event_hours)}
        for row in observed["rows"]
    ]
    output = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "max_event_hours": max_event_hours,
        "snapshots": pins,
        "query_ids": {"assessment": assessment["query_id"], "events": observed["query_id"]},
        "assessment_3h_by_model": assessment["rows"],
        "events_considered": len(events),
        "events_ready_for_split_review": sum(not row["review_reasons"] for row in events),
        "events": events,
    }
    if review_cases or silver_review:
        versions = {row["basin_version"] for row in assessment["rows"] if row["run_mode"] == "retrospective"}
        if basin_version is None and len(versions) == 1:
            basin_version = next(iter(versions))
        if basin_version not in versions:
            raise ValueError("Select a retained retrospective --basin-version for the weather inventory")
        config = load_config(CONFIG_PATH)
        output["weather_review_scope"] = {
            "basin_version": basin_version,
            "minimum_weather_coverage": config.minimum_weather_coverage,
            "allow_era5_precipitation_fallback": config.allow_era5_precipitation_fallback,
            "allow_pdir_now_fallback": config.allow_pdir_now_fallback,
        }
    if review_cases:
        output["weather_review_scope"]["source_csv_sha256"] = sha256(review_cases.read_bytes()).hexdigest()
        output["review_case_weather"] = []
        for case in read_review_cases(review_cases):
            target = case["event_time_utc"]
            weather = query(server, ctes + _weather_sql(target, target, basin_version, config))
            (metrics,) = weather["rows"]
            output["review_case_weather"].append({
                **metrics, "case_id": case["case_id"], "target_utc": target.isoformat(),
                "query_id": weather["query_id"],
            })
    if silver_review:
        by_revision = {(row["flood_event_id"], row["event_revision"]): row for row in events}
        output["silver_review_manifest_sha256"] = sha256(silver_review.read_bytes()).hexdigest()
        output["silver_storm_weather"] = []
        for episode in load_silver_review(silver_review):
            reviewed = []
            for event in episode["events"]:
                key = event["flood_event_id"], event["event_revision"]
                if key not in by_revision:
                    raise ValueError(f"Review input does not refer to a current Silver revision: {key}")
                result = query(server, ctes + _weather_sql(
                    episode["first_target"], episode["last_target"], basin_version, config, event=event,
                ))
                reviewed.append({
                    **{field: event[field] for field in ("flood_event_id", "event_revision", "place")},
                    "query_id": result["query_id"], "candidate_basin_weather_by_target": result["rows"],
                })
            output["silver_storm_weather"].append({
                "storm_id": episode["storm_id"],
                "target_window_role": episode["target_window_role"],
                "events": reviewed,
            })
    return output


def main():
    from tools.smoke.flood_events_trino_review import query

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-url", default="http://127.0.0.1:8083")
    parser.add_argument("--max-event-hours", type=int, default=6)
    parser.add_argument("--snapshots-from", type=Path)
    parser.add_argument("--review-cases", type=Path)
    parser.add_argument("--silver-review", type=Path)
    parser.add_argument("--basin-version")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.max_event_hours < 1:
        parser.error("--max-event-hours must be positive")
    pins = json.loads(args.snapshots_from.read_text(encoding="utf-8"))["snapshots"] if args.snapshots_from else None
    output = run_inventory(
        args.trino_url, query, max_event_hours=args.max_event_hours, pins=pins,
        review_cases=args.review_cases, silver_review=args.silver_review, basin_version=args.basin_version,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{output['events_ready_for_split_review']}/{output['events_considered']} events ready for split review")
    print(args.output)


if __name__ == "__main__":
    main()
