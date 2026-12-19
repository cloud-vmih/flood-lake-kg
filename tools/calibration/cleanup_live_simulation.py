"""Report one simulation by default. --confirm retires it and removes only verified rows."""

import argparse
import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In

from flashflood_data.live.simulation import PREFIX, sim_key
from flashflood_data.pipelines.gold_impact.coverage import coverage_key
from flashflood_data.shared.gold_impact_tables import IMPACT_TABLES, RELEASE

ASSESSMENT = ("gold", "basin_flood_assessment")
RUNS = ("meta", "pipeline_runs")


def validate_id(sid):
    if not re.fullmatch("sim-[a-f0-9]{32}", sid):
        raise ValueError("supply a full simulation ID")
    return sid


def rows(catalog, name, fields, where=None):
    try:
        table = catalog.load_table(name)
    except NoSuchTableError:
        return []
    # A quick-only session may predate the first Gold write and schema evolution.
    # An old table without simulation_id cannot own any simulation records.
    if "simulation_id" in fields and "simulation_id" not in table.schema().column_names:
        if name == ASSESSMENT:
            return []
        legacy = tuple(field for field in fields if field != "simulation_id")
        return [dict(row, simulation_id=None) for row in rows(catalog, name, legacy, where)]
    args = {"row_filter": where} if where is not None else {}
    return table.scan(selected_fields=fields, **args).to_arrow().to_pylist()


def inventory(catalog, sid):
    """Check ownership in both directions, including failed and unmanifested batches."""
    validate_id(sid)
    owner = EqualTo("simulation_id", sid)
    fields = ("run_mode", "simulation_id")
    selected = rows(catalog, ASSESSMENT, (*fields, "assessment_set_id"), owner)
    releases = rows(catalog, RELEASE, (*fields, "release_id", "assessment_set_ids", "published_at"))
    owned = [row for row in releases if row["simulation_id"] == sid]
    sets = {row["assessment_set_id"] for row in selected}
    ids = {row["release_id"] for row in owned}
    audit = []
    jobs = In("job_name", ["gold_basin_flood_assessment", "gold_impact_and_publish"])
    runs = rows(catalog, RUNS, ("pipeline_run_id", "status", "metrics_json", "published_at"), jobs)
    external = []
    for run in runs:
        meta = json.loads(run["metrics_json"] or "{}").get("build_metadata", {})
        if meta.get("simulation_id") != sid:
            external.append(meta)
            continue
        if meta.get("run_mode") != "simulation" or run["status"] in ("running", "queued"):
            raise ValueError("conflicting or unfinished Gold audit")
        key = meta.get("release_id") or meta.get("assessment_set_id")
        if key != run["pipeline_run_id"]:
            raise ValueError("inconsistent Gold audit")
        (ids if "release_id" in meta else sets).add(key)
        audit.append({k: run[k] for k in ("pipeline_run_id", "status", "published_at")})
    if (any(not re.fullmatch("risk-release-[0-9a-f]{64}", key) for key in ids)
            or any(not re.fullmatch("assessment-set-[0-9a-f]{64}", key) for key in sets)):
        raise ValueError("unexpected Gold identity")
    if sets:
        matching = rows(catalog, ASSESSMENT, fields, In("assessment_set_id", sets))
        if any(r["run_mode"] != "simulation" or r["simulation_id"] != sid for r in matching):
            raise ValueError("assessment belongs to another session")
    for row in releases:
        linked = set(row["assessment_set_ids"])
        if row["simulation_id"] == sid:
            if row["run_mode"] != "simulation" or not linked or not linked <= sets:
                raise ValueError("unverified simulation release")
        elif row["release_id"] in ids or sets.intersection(linked):
            raise ValueError("another release references the simulation")
    for meta in external:
        if (meta.get("release_id") in ids or meta.get("assessment_set_id") in sets
                or sets.intersection(meta.get("assessment_set_ids", []))):
            raise ValueError("another audit references the simulation")
    return {
        "simulation_id": sid, "releases": sorted(ids), "assessment_sets": sorted(sets),
        "assessment_rows": len(selected), "audit": audit,
        "published": {r["release_id"]: r["published_at"] for r in owned},
        "other_releases": sorted(r["release_id"] for r in releases if r["simulation_id"] != sid),
    }


def _artifacts(store, report):
    sid = report["simulation_id"]
    objects = []
    for path in (f"warehouse/artifacts/gold/simulation/{sid}", f"warehouse/_staging/{sid}"):
        for key in store.list_files(path):
            if re.fullmatch(re.escape(path) + r"/[a-f0-9]{64}(?:\.json|/frame\.json)", key):
                objects.append(key)
    for release in report["releases"]:
        path = f"staging/gold/impact/{release}"
        for key in store.list_files(path):
            if re.fullmatch(re.escape(path) + r"/(?:plan|computed)-[a-f0-9]{64}\.json\.gz", key):
                objects.append(key)
        coverage = "warehouse/" + coverage_key(release)
        if store.exists(coverage):
            objects.append(coverage)
    return objects


def _audit(store, report, action):
    sid = report["simulation_id"]
    key = f"warehouse/artifacts/gold/simulation-cleanup/{sid}/{uuid4().hex}.json"
    with TemporaryDirectory() as tmp:
        local = Path(tmp) / "audit.json"
        local.write_text(json.dumps({
            **report, "action": action, "at": datetime.now(UTC),
        }, default=str, sort_keys=True))
        store.upload(local, key, {})
        if store.read(key) != local.read_bytes():
            raise ValueError("cleanup audit could not be verified")


def cleanup(db, catalog, store, sid, *, confirm=False, check_idle=None):
    report = inventory(catalog, sid)
    objects = _artifacts(store, report)
    keys = list(db.scan_iter(match=sim_key(sid, "*")))
    report.update(redis_keys=len(keys), artifacts=objects)
    if not confirm:
        return report
    if not check_idle:
        raise ValueError("Airflow status required")
    with db.lock(PREFIX + "dispatcher", timeout=300, blocking_timeout=5):
        state = json.loads(db.get(sim_key(sid, "state")) or "{}")
        if state and state.get("status") not in ("stopped", "completed", "failed"):
            raise ValueError("stop the simulation before cleanup")
        if any(json.loads(v)["status"] in ("queued", "assessing", "computing")
               for v in db.hvals(sim_key(sid, "impacts"))):
            raise ValueError("impact work is pending")
        check_idle()
        if inventory(catalog, sid) != {k: v for k, v in report.items() if k not in ("redis_keys", "artifacts")}:
            raise ValueError("Gold changed during cleanup")
        _audit(store, report, "retiring")
        session = json.loads(db.get(sim_key(sid, "session")) or "{}")
        if session:
            request = PREFIX + "create:" + session["spec"]["request_id"]
            if db.get(request) == sid:
                keys.append(request)
        keys.extend(db.scan_iter(match=sim_key(sid, "*")))
        if keys:
            db.delete(*set(keys))
        owned = And(EqualTo("run_mode", "simulation"), EqualTo("simulation_id", sid))
        if report["published"]:
            catalog.load_table(RELEASE).delete(And(owned, In("release_id", report["releases"])))
        if report["releases"]:
            for name in IMPACT_TABLES:
                try:
                    table = catalog.load_table(name)
                except NoSuchTableError:
                    continue
                predicate = In("release_id", report["releases"])
                if table.scan(row_filter=predicate, selected_fields=("release_id",), limit=1).to_arrow().num_rows:
                    table.delete(predicate)
        if report["assessment_rows"]:
            catalog.load_table(ASSESSMENT).delete(And(owned, In("assessment_set_id", report["assessment_sets"])))
        for key in objects:
            store.delete(key)
        after = inventory(catalog, sid)
        if (after["published"] or after["assessment_rows"]
                or not set(report["other_releases"]) <= set(after["other_releases"])):
            raise ValueError("Gold verification failed")
        _audit(store, report, "removed")
    return report


def check_airflow_idle():
    import httpx

    from flashflood_data.live.grid_services import AirflowArchive

    with httpx.Client(base_url=os.getenv("LIVE_AIRFLOW_URL", "http://airflow-api-server:8080"), timeout=15) as client:
        airflow = AirflowArchive(
            client, os.getenv("LIVE_AIRFLOW_USER") or os.environ["AIRFLOW_ADMIN_USERNAME"],
            os.getenv("LIVE_AIRFLOW_PASSWORD") or os.environ["AIRFLOW_ADMIN_PASSWORD"],
        )
        for dag in ("gold_live_assessment", "gold_impact_and_publish"):
            for state in ("queued", "running"):
                body = airflow.request("GET", f"dags/{dag}/dagRuns", params={
                    "state": state, "limit": 1,
                }).raise_for_status().json()
                if body["dag_runs"]:
                    raise ValueError(f"{dag} is busy")


def main():
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import simulation_redis

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("simulation_id", type=validate_id)
    parser.add_argument("--confirm", action="store_true")
    args = parser.parse_args()
    runtime = build_runtime()
    with simulation_redis() as db:
        report = cleanup(db, runtime.catalog, runtime.store, args.simulation_id,
                         confirm=args.confirm, check_idle=check_airflow_idle)
        print(json.dumps({"dry_run": not args.confirm, **report}, default=str, indent=2))


if __name__ == "__main__":
    main()
