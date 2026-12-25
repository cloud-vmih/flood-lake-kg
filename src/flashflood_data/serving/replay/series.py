"""Read basin signals from the assessment snapshot pinned to each replay slot."""

import json
from collections import defaultdict
from datetime import datetime

from flashflood_data.serving.trino import ServingUnavailable, sql_text

_MANIFEST = "meta.risk_release_manifest"
_ASSESSMENT = "gold.basin_flood_assessment"


def _replay_slots(repository, timeline, *, primary_only: bool = False):
    run = timeline["run"]
    slots = timeline["slots"]
    refs = {}
    for slot in slots:
        current = [ref for ref in slot["release_refs"] if ref["product_view"] == "CURRENT"]
        if len(current) > 1:
            raise ServingUnavailable("Replay has more than one CURRENT release at a slot")
        if current:
            refs[slot["slot_index"]] = current[0]
    result = {
        "replay_run_id": run["replay_run_id"],
        "slots": [
            {
                "slot_index": slot["slot_index"],
                "slot_time": slot["slot_time"],
                "data_status": slot["data_status"],
                "release_id": None,
                "windows": [],
            }
            for slot in slots
        ],
    }
    if not refs:
        return result, refs, {}
    pinned = [
        item["iceberg_snapshot_id"]
        for item in run["input_snapshot_refs"]
        if item["table_name"] == _MANIFEST
    ]
    if len(pinned) != 1 or int(pinned[0]) < 1:
        raise ServingUnavailable("Replay is missing its manifest snapshot")
    releases = repository.replay_releases(
        {ref["release_id"] for ref in refs.values()}, int(pinned[0])
    )
    grouped = defaultdict(list)
    for index, ref in refs.items():
        release = releases[ref["release_id"]]
        target = datetime.fromisoformat(slots[index]["slot_time"])
        if (
            release.scope_id != run["spatial_scope_id"]
            or release.run_mode != run["replay_kind"]
            or release.product_view != "CURRENT"
            or target not in release.target_times
            or target != datetime.fromisoformat(ref["target_time"])
            or set(release.assessment_set_ids) != set(slots[index]["assessment_set_refs"])
        ):
            raise ServingUnavailable("Replay slot assessment does not match its pinned release")
        result["slots"][index]["release_id"] = release.release_id
        windows = [3] if primary_only else release.available_assessment_windows(target)
        result["slots"][index]["available_assessment_windows"] = windows
        grouped[release.snapshot(_ASSESSMENT)].extend(
            f"({index}, from_iso8601_timestamp({sql_text(target.isoformat())}), "
            f"{sql_text(release.basin_version)}, {sql_text(set_id)}, {hours})"
            for hours in windows
            for set_id in release.assessment_sets(target, hours)
        )

    return result, refs, grouped


def replay_basin_series(repository, timeline, basin_id):
    result, refs, grouped = _replay_slots(repository, timeline)
    result["basin_id"] = basin_id
    if not grouped:
        return result
    queries = [
        f"""SELECT p.slot_index, a.window_hours, a.rainfall_mm, a.excess_rainfall_mm,
                   a.runoff_mm, a.cn_selected, a.cn_base, a.soil_moisture_at_event_start,
                   a.source_refs, a.data_status, a.priority_level
            FROM lakehouse.{_ASSESSMENT} FOR VERSION AS OF {snapshot} a
            JOIN (VALUES {", ".join(values)}) p(slot_index, target_time, basin_version, set_id, window_hours)
              ON a.target_time = p.target_time AND a.assessment_set_id = p.set_id
             AND a.basin_version = p.basin_version AND a.window_hours = p.window_hours
            WHERE a.basin_id = {sql_text(basin_id)}"""
        for snapshot, values in grouped.items()
    ]
    rows = repository.trino.query(
        " UNION ALL ".join(queries) + " ORDER BY slot_index, window_hours", max_rows=len(refs) * 3
    )
    seen = set()
    for row in rows:
        key = (row["slot_index"], row["window_hours"])
        if (key in seen or row["slot_index"] not in refs
                or row["window_hours"] not in result["slots"][row["slot_index"]]["available_assessment_windows"]):
            raise ServingUnavailable("Duplicate or unexpected assessment in replay series")
        seen.add(key)
        refs_json = row.get("source_refs")
        provenance = json.loads(refs_json) if refs_json else {}
        signals = ((provenance or {}).get("classification") or {}).get("signals") or {}
        row["thresholds_mm"] = {
            signal: ((signals.get(signal) or {}).get("threshold") or {}).get("value_mm")
            for signal in ("excess_rainfall_mm", "runoff_mm")
        }
        result["slots"][row["slot_index"]]["windows"].append(
            {
                field: value
                for field, value in row.items()
                if field not in ("slot_index", "source_refs")
            }
        )
    return result


def replay_priority_trend(repository, timeline):
    result, refs, grouped = _replay_slots(repository, timeline, primary_only=True)
    for slot in result["slots"]:
        del slot["windows"]
        slot["counts"] = None
        slot["complete_signal_count"] = None
    if not grouped:
        return result
    queries = [
        f"""SELECT p.slot_index,
                 count(*) FILTER (WHERE a.data_status='OK' AND a.priority_level='PRIORITY_REVIEW') AS priority_review,
                 count(*) FILTER (WHERE a.data_status IN ('OK','PARTIAL') AND a.priority_level='MONITOR') AS monitor,
                 count(*) FILTER (WHERE a.data_status='OK' AND a.priority_level='NOT_FLAGGED') AS not_flagged,
                 count(*) AS total, count(DISTINCT a.basin_id) AS distinct_basins,
                 count(*) FILTER (WHERE a.excess_ratio IS NOT NULL AND a.runoff_ratio IS NOT NULL) AS both_signals,
                 map_agg(a.basin_id, json_format(CAST(ARRAY[
                     a.priority_level,
                     a.threshold_version,
                     json_extract_scalar(a.source_refs, '$.classification.policy_id'),
                     array_join(transform(CAST(json_extract(a.source_refs, '$.hours') AS ARRAY(JSON)),
                         reading -> coalesce(json_extract_scalar(reading, '$.rainfall.source_id'), '?')
                             || '/' || coalesce(json_extract_scalar(reading, '$.rainfall.source_product'), '?')
                             || '/' || coalesce(json_extract_scalar(reading, '$.runoff.source_id'), '?')
                             || '/' || coalesce(json_extract_scalar(reading, '$.runoff.source_product'), '?')), ',')
                 ] AS JSON))) FILTER (WHERE a.data_status='OK' AND a.threshold_version IS NOT NULL
                     AND a.excess_ratio IS NOT NULL AND a.runoff_ratio IS NOT NULL) AS comparable
            FROM lakehouse.{_ASSESSMENT} FOR VERSION AS OF {snapshot} a
            JOIN (VALUES {", ".join(values)}) p(slot_index, target_time, basin_version, set_id, window_hours)
              ON a.target_time=p.target_time AND a.assessment_set_id=p.set_id AND a.basin_version=p.basin_version
            WHERE a.assessment_type='CURRENT' AND a.window_hours=3 GROUP BY p.slot_index"""
        for snapshot, values in grouped.items()
    ]
    rows = repository.trino.query(" UNION ALL ".join(queries), max_rows=len(refs))
    by_slot = {}
    for row in rows:
        index = row["slot_index"]
        if index in by_slot or index not in refs or row["total"] != row["distinct_basins"]:
            raise ServingUnavailable("Duplicate or unexpected assessment in replay trend")
        by_slot[index] = row
        counts = {key.upper(): row[key] for key in ("priority_review", "monitor", "not_flagged")}
        counts["UNKNOWN"] = row["total"] - sum(counts.values())
        result["slots"][index]["counts"] = counts
        result["slots"][index]["complete_signal_count"] = row["both_signals"]
    for index, row in by_slot.items():
        previous = (by_slot.get(index - 1) or {}).get("comparable") or {}
        movement = {}
        for basin, serialized in (row["comparable"] or {}).items():
            before = previous.get(basin)
            if before is None:
                continue
            level, *context = json.loads(serialized)
            previous_level, *previous_context = json.loads(before)
            if (
                all(context)
                and "?" not in context[-1]
                and context == previous_context
                and level != previous_level
            ):
                movement[basin] = previous_level
        result["slots"][index]["previous_levels"] = movement
    return result
