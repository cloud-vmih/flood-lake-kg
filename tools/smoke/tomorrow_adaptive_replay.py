"""Replay the saved July 2025 flood through isolated Tomorrow.io pipeline logic."""

import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zoneinfo import ZoneInfo

import httpx
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from shapely.geometry import Point, shape

from flashflood_data.live import adaptive, collector, events, monitoring
from flashflood_data.live.state import cache_forecast, current_notification
from flashflood_data.live.tomorrow_normalize import normalize_receipt
from flashflood_data.pipelines.silver_tomorrow.runtime import publish_basin_forecast
from flashflood_data.pipelines.silver_weather.openweather import MonitoringPoint
from flashflood_data.pipelines.tomorrow_archive.runtime import archive_receipt
from flashflood_data.pipelines.weather_ingest import tomorrow
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectPublisher

ROOT = Path(__file__).resolve().parents[2]
SCOPE = "sonla-historical-smoke"
THRESHOLD = "historical-demo-8mm-3mm"
NS = "smoke_sonla_july_2025"
VN = ZoneInfo("Asia/Ho_Chi_Minh")


class MemoryRaw:
    def __init__(self):
        self.objects = {}

    def exists(self, key):
        return key in self.objects

    def size(self, key):
        return len(self.read(key))

    def sha256(self, key):
        return sha256(self.read(key)).hexdigest()

    def read(self, key):
        return self.objects[key]

    def upload(self, path, key, metadata):
        self.objects[key] = Path(path).read_bytes()

    def copy(self, source, destination):
        self.objects[destination] = self.read(source)

    def delete(self, key):
        del self.objects[key]

def stamp(hour, minute=0):
    return datetime(2025, 7, 27, hour, minute, tzinfo=VN).astimezone(UTC)

def emit(data):
    print(json.dumps(data, ensure_ascii=False, default=str), flush=True)

def main():
    bundle = json.loads((ROOT / "dataset/replay_demo/replay.json").read_text())
    mapping = ROOT / "config/pipelines/weather/tomorrow_sonla_pilot_points.json"
    configured_point = MonitoringPoint.model_validate(json.loads(mapping.read_text())[0])
    feature = next(row for row in bundle["basins"]["features"]
                   if str(row["properties"]["basin_id"]) == configured_point.basin_id)
    historical = configured_point.model_copy(update={
        "basin_version": feature["properties"]["basin_version"],
        "sampling_version": "sonla-july-2025-replay-only",
    })
    assert shape(feature["geometry"]).covers(Point(configured_point.longitude, configured_point.latitude))

    slots = {datetime.fromisoformat(slot["time"]): next(
        a for a in slot["assessments"] if str(a["basin_id"]) == configured_point.basin_id
    ) for slot in bundle["slots"]}
    targets = [stamp(h) for h in (1, 2, 3, 7, 8, 9)]
    emit({"event_revisions": bundle["event_revisions"], "replay_id": bundle["run_id"],
          "point": configured_point.location_id, "basin": configured_point.basin_id,
          "direct_event_link": feature["properties"]["event_linked"],
          "current_version": configured_point.basin_version, "historical_version": historical.basin_version})

    with TemporaryDirectory() as folder:
        root = Path(folder)
        catalog = load_catalog("local_sonla_replay", type="sql", uri=f"sqlite:///{root / 'catalog.db'}",
                               warehouse=(root / "warehouse").as_uri())
        catalog.create_namespace("gold")
        catalog.create_namespace("meta")
        catalog.create_namespace(NS)
        ledger = root / "control.sqlite"
        monitoring.initialize(ledger)
        assessments, manifests = [], []
        for target in targets:
            row = slots[target]
            assessment = {
                "basin_id": configured_point.basin_id, "basin_version": historical.basin_version,
                "assessment_set_id": f"replay-{target.isoformat()}", "spatial_scope_id": SCOPE,
                "run_mode": "operational", "target_time": target, "as_of_time": target,
                "assessment_type": "CURRENT", "window_hours": bundle["window_hours"],
                "threshold_version": THRESHOLD, "priority_level": row["level"],
                "data_status": row["status"],
            }
            assessments.append(assessment)
        data = pa.Table.from_pylist(assessments)
        table = catalog.create_table("gold.basin_flood_assessment", data.schema)
        table.append(data)
        pin = table.current_snapshot().snapshot_id
        for generation, assessment in enumerate(assessments, 1):
            target = assessment["target_time"]
            manifests.append({
                "release_id": f"replay-test-{generation}", "generation": generation, "scope_id": SCOPE,
                "status": "PUBLISHED", "run_mode": "operational", "product_view": "CURRENT",
                "basin_version": historical.basin_version, "target_times": [target],
                "published_at": target, "as_of_time": target, "freshness_deadline": target + timedelta(hours=2),
                "assessment_set_ids": [assessment["assessment_set_id"]],
                "input_snapshot_refs": json.dumps([{
                    "table_name": "gold.basin_flood_assessment", "iceberg_snapshot_id": pin,
                }]),
            })
        # Also prove a higher generation draft at 02:00 cannot open a different release.
        manifests.append({**manifests[1], "release_id": "replay-draft", "status": "DRAFT", "generation": 99})
        data = pa.Table.from_pylist(manifests)
        catalog.create_table("meta.risk_release_manifest", data.schema).append(data)

        def decide(when, point=historical):
            return adaptive.reconcile_latest(
                catalog, ledger, [point], scope_id=SCOPE, threshold_version=THRESHOLD, now=when,
            )

        def log(when, decision):
            slot = slots[when]
            emit({"time_vn": when.astimezone(VN).isoformat(), "replay_level": slot["level"],
                  "rain_3h": slot["rain_3h_mm"], "excess_3h": slot["excess_3h_mm"],
                  "runoff_3h": slot["runoff_3h_mm"], "decision": decision})

        low = decide(stamp(1))
        log(stamp(1), low)
        assert low["opened"] == 0 and monitoring.sessions(ledger, stamp(1)) == []
        rejected = decide(stamp(2), configured_point)
        log(stamp(2), rejected)
        assert rejected["status"] == "NO_MAPPING"
        opened = decide(stamp(2))
        repeat = decide(stamp(2))
        log(stamp(2), opened)
        assert opened["opened"] == 1 and opened["release_id"] == "replay-test-2"
        assert repeat["opened"] == 0 and repeat["unchanged"] == 1

        class Clock:
            @staticmethod
            def now(tz):
                return stamp(2).astimezone(tz)

        def mock_provider(request):
            assert json.loads(request.content)["location"] == [configured_point.latitude, configured_point.longitude]
            intervals = [
                {"startTime": (stamp(2) + timedelta(minutes=minute)).isoformat(),
                 "values": {"rainIntensity": 12}}
                for minute in range(1, 61)
            ]
            return httpx.Response(200, json={"data": {"timelines": [
                {"timestep": "1m", "intervals": intervals},
            ]}})

        raw = MemoryRaw()
        with (
            httpx.Client(transport=httpx.MockTransport(mock_provider)) as client,
            patch.object(collector, "datetime", Clock),
            patch.object(tomorrow, "datetime", Clock),
        ):
            polled = collector.poll_once(ledger, root, client, api_key="fixture-only", recover=False)
        assert polled["status"] == "SAVED", polled
        assert len(events.archive_pending_captures(ledger, ObjectPublisher(raw, "raw"), scope_id=SCOPE)) == 1
        sent = []
        assert events.deliver_pending_events(ledger, lambda *args: sent.append(args)) == 1
        receipt = json.loads(sent[0][2])
        normalized = normalize_receipt(receipt, bucket="raw", read_raw=lambda uri: raw.read(uri[5:]))
        forecast = normalized["forecast"]
        assert len(forecast) == 60
        assert all(row["rain_rate_mm_h"] == 12 and row["rainfall_mm"] == 0.2 for row in forecast)

        cache = {}
        def write_cache(_script, keys, args):
            cache[keys[0]], cache[keys[1]] = args[2], args[3]
            return "CACHED"

        assert cache_forecast(normalized, run_script=write_cache, now=stamp(2), max_age_seconds=1200) == "CACHED"
        assert current_notification(normalized, get_value=cache.get, now=stamp(2))
        assert cache_forecast(normalized, run_script=write_cache, now=stamp(2, 21),
                              max_age_seconds=1200) == "EXPIRED"
        store = IcebergTableStore(catalog)
        archived = archive_receipt(receipt, store=store, raw_store=raw, bucket="raw",
                                   orchestrator_run_id="sonla-replay", smoke_namespace=NS)
        again = archive_receipt(receipt, store=store, raw_store=raw, bucket="raw",
                                orchestrator_run_id="sonla-replay-repeat", smoke_namespace=NS)
        assert archived["rows"] == 60 and archived["bronze_snapshot_id"] == again["bronze_snapshot_id"]
        silver = publish_basin_forecast(
            store, [historical], namespace=NS, as_of=stamp(2), valid_start=stamp(2, 1),
            valid_end=stamp(2, 1) + timedelta(hours=1), min_coverage=1,
        )
        assert silver["rows"] == 60 and silver["quality"] == {"PASS": 60}
        emit({"mock_forecast_rows": len(forecast), "mock_rate_mm_h": forecast[0]["rain_rate_mm_h"],
              "mock_minute_rain_mm": forecast[0]["rainfall_mm"], "archive_rows": archived["rows"],
              "same_bronze_snapshot_after_replay": True, "silver_rows": silver["rows"]})

        assert len([s for s in monitoring.sessions(ledger, stamp(2, 29)) if s["status"] != "CLOSED"]) == 1
        assert not [s for s in monitoring.sessions(ledger, stamp(2, 30)) if s["status"] != "CLOSED"]
        assert monitoring.reserve_due_poll(ledger, stamp(2, 30)) is None
        for h in (3, 7, 8, 9):
            decision = decide(stamp(h))
            log(stamp(h), decision)
            assert decision["opened"] == (1 if h in (3, 7) else 0)
        assert not [s for s in monitoring.sessions(ledger, stamp(9)) if s["status"] != "CLOSED"]
        emit({"same_release_replayed": repeat, "session_expired_without_new_release": "02:30",
              "no_active_session_at": "09:00", "real_tomorrow_requests": 0, "result": "PASS"})


if __name__ == "__main__":
    main()
