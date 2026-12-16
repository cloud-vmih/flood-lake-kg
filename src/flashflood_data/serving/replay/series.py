"""Read basin signals from the assessment snapshot pinned to each replay slot."""

import json
from collections import defaultdict
from datetime import datetime

from flashflood_data.serving.trino import ServingUnavailable, sql_text

_MANIFEST = "meta.risk_release_manifest"
_ASSESSMENT = "gold.basin_flood_assessment"


def replay_basin_series(repository, timeline, basin_id):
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
        "replay_run_id": run["replay_run_id"], "basin_id": basin_id,
        "slots": [{
            "slot_index": slot["slot_index"], "slot_time": slot["slot_time"],
            "data_status": slot["data_status"], "release_id": None, "windows": [],
        } for slot in slots],
    }
    if not refs:
        return result
    pinned = [item["iceberg_snapshot_id"] for item in run["input_snapshot_refs"]
              if item["table_name"] == _MANIFEST]
    if len(pinned) != 1 or int(pinned[0]) < 1:
        raise ServingUnavailable("Replay is missing its manifest snapshot")
    releases = repository.replay_releases({ref["release_id"] for ref in refs.values()}, int(pinned[0]))
    grouped = defaultdict(list)
    for index, ref in refs.items():
        release = releases[ref["release_id"]]
        target = datetime.fromisoformat(slots[index]["slot_time"])
        if (
            release.scope_id != run["spatial_scope_id"] or release.run_mode != run["replay_kind"]
            or release.product_view != "CURRENT" or target not in release.target_times
            or target != datetime.fromisoformat(ref["target_time"])
            or set(release.assessment_set_ids) != set(slots[index]["assessment_set_refs"])
        ):
            raise ServingUnavailable("Replay slot assessment does not match its pinned release")
        result["slots"][index]["release_id"] = release.release_id
        grouped[release.snapshot(_ASSESSMENT)].extend(
            f"({index}, from_iso8601_timestamp({sql_text(target.isoformat())}), "
            f"{sql_text(release.basin_version)}, {sql_text(set_id)})"
            for set_id in release.assessment_set_ids
        )

    queries = [
        f"""SELECT p.slot_index, a.window_hours, a.rainfall_mm, a.excess_rainfall_mm,
                   a.runoff_mm, a.cn_selected, a.cn_base, a.soil_moisture_at_event_start,
                   a.source_refs, a.data_status, a.priority_level
            FROM lakehouse.{_ASSESSMENT} FOR VERSION AS OF {snapshot} a
            JOIN (VALUES {', '.join(values)}) p(slot_index, target_time, basin_version, set_id)
              ON a.target_time = p.target_time AND a.assessment_set_id = p.set_id
             AND a.basin_version = p.basin_version
            WHERE a.basin_id = {sql_text(basin_id)}"""
        for snapshot, values in grouped.items()
    ]
    rows = repository.trino.query(" UNION ALL ".join(queries) + " ORDER BY slot_index, window_hours",
                                  max_rows=len(refs) * 3)
    seen = set()
    for row in rows:
        key = (row["slot_index"], row["window_hours"])
        if key in seen or row["slot_index"] not in refs:
            raise ServingUnavailable("Duplicate or unexpected assessment in replay series")
        seen.add(key)
        refs_json = row.get("source_refs")
        provenance = json.loads(refs_json) if refs_json else {}
        signals = ((provenance or {}).get("classification") or {}).get("signals") or {}
        row["thresholds_mm"] = {
            signal: ((signals.get(signal) or {}).get("threshold") or {}).get("value_mm")
            for signal in ("excess_rainfall_mm", "runoff_mm")
        }
        result["slots"][row["slot_index"]]["windows"].append({
            field: value for field, value in row.items() if field not in ("slot_index", "source_refs")
        })
    return result
