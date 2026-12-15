"""Resume the Sơn La rainy-season calibration backfill through Silver."""

import argparse
import json
import shutil
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from dotenv import dotenv_values

from tools.smoke.flood_events_trino_review import literal, query

HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
TRINO = "http://127.0.0.1:8083"
STATE_PATH = Path("dataset/qa/weather_calibration/rainy_backfill.json")
ACTIVE_STATES = ("queued", "running")


@dataclass(frozen=True)
class Batch:
    source: str
    start: datetime
    end: datetime
    campaign: str = "rainy_backfill"

    @property
    def gfs(self):
        return self.source == "gfs_surface"

    @property
    def dag(self):
        return f"{self.source}_ingest"

    @property
    def key(self):
        label = "gfs" if self.gfs else "pdir"
        return f"{self.campaign}_{label}_{self.start:%Y%m%dT%H%M}"

    def objects(self):
        step = 6 * HOUR if self.gfs else HOUR
        return [self.start + step * i for i in range((self.end - self.start) // step)]

    def slots(self):
        if self.gfs:
            return [
                (cycle, cycle + HOUR * lead) for cycle in self.objects() for lead in range(1, 13)
            ]
        return [(None, start + HOUR) for start in self.objects()]

    def conf(self):
        return {
            "mode": "backfill",
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "object_limit": len(self.objects()),
        }


def daily_batches(source, start, end):
    while start < end:
        yield Batch(source, start, min(start + DAY, end))
        start += DAY


def batches(source):
    years = (2023, 2024) if source == "gfs_surface" else (2022, 2023, 2024)
    for year in years:
        # June 1 to October 1 local time. Include PDIR warm-up for antecedent rain.
        season_start = datetime(year, 5, 31, 17, tzinfo=UTC)
        season_end = datetime(year, 9, 30, 17, tzinfo=UTC)
        if source == "gfs_surface":
            start, end = season_start - 11 * HOUR, season_end + HOUR
        else:
            start, end = season_start - 7 * DAY, season_end
        yield from daily_batches(source, start, end)


def report_batches(source):
    # July 26–27 in Sơn La. PDIR needs antecedent rain for SCS–CN.
    event_start = datetime(2025, 7, 25, 17, tzinfo=UTC)
    event_end = event_start + 2 * DAY
    if source == "gfs_surface":
        start, end = event_start - 11 * HOUR, event_end + HOUR
    else:
        start, end = event_start - 7 * DAY, event_end
    yield Batch(source, start, end, campaign="report_backfill")


def timestamp(dt):
    return f"from_iso8601_timestamp({literal(dt.isoformat())})"


def slot_counts(batch, version, basin_count, *, server=TRINO):
    slots = batch.slots()
    start, end = map(timestamp, (min(t for _, t in slots), max(t for _, t in slots)))
    variable = "surface_runoff" if batch.gfs else "precipitation"
    base = (
        f"source_id={literal(batch.source)} AND variable={literal(variable)} "
        f"AND valid_time BETWEEN {start} AND {end}"
    )
    if batch.gfs:
        base += (
            f" AND model_run_time >= {timestamp(batch.start)}"
            f" AND model_run_time < {timestamp(batch.end)}"
        )
    expected = ", ".join(
        f"({timestamp(cycle) if cycle else 'CAST(NULL AS timestamp with time zone)'}, {timestamp(end)})"
        for cycle, end in slots
    )
    result = query(
        server,
        f"""
        WITH expected(cycle, slot_end) AS (VALUES {expected}),
        bronze AS (
            SELECT DISTINCT model_run_time, valid_time
            FROM lakehouse.bronze.weather_raster_slice
            WHERE {base} AND cardinality(cell_indices) > 0
        ),
        silver AS (
            SELECT model_run_time, valid_time,
                   count(DISTINCT basin_id) AS basins,
                   count(DISTINCT IF(value IS NOT NULL, basin_id)) AS measured
            FROM lakehouse.silver.basin_weather_value
            WHERE {base} AND basin_version={literal(version)}
              AND window_end = valid_time AND window_start = date_add('hour', -1, valid_time)
            GROUP BY 1, 2
        )
        SELECT e.cycle, e.slot_end, b.valid_time IS NOT NULL AS in_bronze,
               coalesce(s.basins, 0) AS basins, coalesce(s.measured, 0) AS measured
        FROM expected e
        LEFT JOIN bronze b ON b.model_run_time IS NOT DISTINCT FROM e.cycle
                           AND b.valid_time = e.slot_end
        LEFT JOIN silver s ON s.model_run_time IS NOT DISTINCT FROM e.cycle
                           AND s.valid_time = e.slot_end
        ORDER BY e.cycle, e.slot_end
    """,
    )["rows"]
    return {
        "expected_slots": len(slots),
        "bronze_slots": sum(row["in_bronze"] for row in result),
        "silver_slots": sum(row["basins"] == basin_count for row in result),
        "silver_values": sum(row["measured"] for row in result),
        "missing": [row for row in result if not row["in_bronze"] or row["basins"] != basin_count],
    }


def airflow(client, method, path, **kwargs):
    response = client.request(method, "/api/v2/dags/" + path, **kwargs)
    if response.status_code == 401:
        env = dotenv_values(".env")
        auth = client.post(
            "/auth/token",
            json={
                "username": env["AIRFLOW_ADMIN_USERNAME"],
                "password": env["AIRFLOW_ADMIN_PASSWORD"],
            },
        )
        auth.raise_for_status()
        client.headers["Authorization"] = "Bearer " + auth.json()["access_token"]
        response = client.request(method, "/api/v2/dags/" + path, **kwargs)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.json()


def submit_if_idle(client, path, run_id, conf, minimum_free):
    dag = path.split("/", 1)[0]
    if airflow(client, "GET", dag)["is_paused"]:
        return
    busy = airflow(client, "GET", path, params={"state": ACTIVE_STATES, "limit": 1})
    if busy["dag_runs"]:
        return
    free = shutil.disk_usage(".").free
    if free < minimum_free:
        print(json.dumps({"status": "waiting_for_disk", "free_bytes": free, "run_id": run_id}))
        return
    airflow(client, "POST", path, json={"dag_run_id": run_id, "logical_date": None, "conf": conf})
    print(json.dumps({"status": "submitted", "run_id": run_id, "conf": conf}))


def step(client, batch, version, basin_count, minimum_free):
    path = batch.dag + "/dagRuns"
    silver_wait = timedelta(hours=3 if batch.campaign == "report_backfill" else 1)
    for attempt in (1, 2):
        run_id = f"{batch.key}_a{attempt}"
        run = airflow(client, "GET", f"{path}/{run_id}")
        if run and run["state"] in ACTIVE_STATES:
            return None
        counts = slot_counts(batch, version, basin_count)
        if not counts["missing"]:
            return {"status": "complete", "run_id": run_id, **counts}
        if not run:
            submit_if_idle(client, path, run_id, batch.conf(), minimum_free)
            return None
        if counts["bronze_slots"] == counts["expected_slots"]:
            if (
                run["end_date"]
                and datetime.now(UTC) - datetime.fromisoformat(run["end_date"]) < silver_wait
            ):
                return None
            break
    return {"status": "incomplete", "run_id": run_id, **counts}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--once", action="store_true", help="Run one dispatch and verification pass"
    )
    parser.add_argument(
        "--report-first", action="store_true", help="Backfill the July 2025 report case first"
    )
    parser.add_argument("--min-free-gib", type=float, default=1.5)
    args = parser.parse_args()
    target = query(
        TRINO,
        """
        SELECT basin_version, count(DISTINCT basin_id) AS basins
        FROM lakehouse.silver.dim_basin WHERE valid_to IS NULL GROUP BY 1
    """,
    )["rows"]
    if len(target) != 1 or not target[0]["basins"]:
        raise RuntimeError(f"Expected one active Sơn La basin version, got {target}")
    version, basin_count = target[0]["basin_version"], target[0]["basins"]
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    state = (
        json.loads(STATE_PATH.read_text())
        if STATE_PATH.exists()
        else {"basin_version": version, "basin_count": basin_count, "batches": {}}
    )
    if state["basin_version"] != version or state["basin_count"] != basin_count:
        raise RuntimeError(
            "The active basin dimension changed. Start a new checkpoint for this version."
        )
    sources = ("gfs_surface", "pdir_now")
    work = {source: list(batches(source)) for source in sources}
    priority = (
        {source: list(report_batches(source)) for source in sources} if args.report_first else {}
    )
    print(
        json.dumps(
            {
                "status": "started",
                "batches": {s: len(work[s]) for s in sources},
                "report_batches": {s: len(items) for s, items in priority.items()},
                "basins": basin_count,
            }
        )
    )
    with httpx.Client(base_url="http://127.0.0.1:8080", timeout=35) as client:
        while True:
            if priority and all(
                batch.key in state["batches"] for items in priority.values() for batch in items
            ):
                gaps = [
                    batch.key
                    for items in priority.values()
                    for batch in items
                    if state["batches"][batch.key]["status"] != "complete"
                ]
                status = "report_incomplete" if gaps else "report_complete"
                print(json.dumps({"status": status, "batches_with_gaps": gaps}))
                priority = {}
            queue = priority or work
            pending = False
            for source in sources:
                batch = next((b for b in queue[source] if b.key not in state["batches"]), None)
                if not batch:
                    continue
                pending = True
                try:
                    result = step(client, batch, version, basin_count, args.min_free_gib * 1024**3)
                except (OSError, RuntimeError, httpx.HTTPError) as error:
                    print(
                        json.dumps(
                            {"status": "service_error", "batch": batch.key, "error": str(error)}
                        )
                    )
                    continue
                if result:
                    state["batches"][batch.key] = result
                    temp = STATE_PATH.with_suffix(".tmp")
                    temp.write_text(json.dumps(state, indent=2) + "\n")
                    temp.replace(STATE_PATH)
                    print(json.dumps({"batch": batch.key, **result}))
            if args.once or not pending:
                break
            time.sleep(90)
    incomplete = sum(r["status"] == "incomplete" for r in state["batches"].values())
    return 1 if incomplete else 0


if __name__ == "__main__":
    raise SystemExit(main())
