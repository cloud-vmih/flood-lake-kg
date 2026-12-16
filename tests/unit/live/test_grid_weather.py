import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from flashflood_data.live.grid_services import AirflowArchive
from flashflood_data.live.grid_values import basin_values, hourly_cells

START = datetime(2026, 12, 15, 6, tzinfo=UTC)


def gfs(lead, values, *, origin=0):
    return {
        "source_id": "gfs_surface", "source_product": "noaa_gfs_surface_flux",
        "window_start": START + timedelta(hours=origin),
        "window_end": START + timedelta(hours=lead),
        "valid_time": START + timedelta(hours=lead),
        "model_run_time": START, "cell_indices": [1, 2], "values": values,
        "variable": "surface_runoff", "unit": "kg/m2", "value_kind": "forecast_accumulation",
    }


def test_runoff_uses_preceding_lead_in_same_accumulation_block():
    rows = hourly_cells([gfs(2, [5, 1]), gfs(1, [3, 2]), gfs(7, [1, 4], origin=6)])
    assert [row["values"] for row in rows] == [[3, 2], [2, None], [1, 4]]
    assert rows[-1]["window_start"] == START + timedelta(hours=6)
    assert rows[1]["model_run_time"] == START
    assert hourly_cells([gfs(2, [5, 1])])[0]["values"] == [None, None]


@pytest.mark.parametrize(("source", "product", "unit", "kind"), [
    ("gsmap", "gauge_now_v8", "mm/h", "rate"),
    ("pdir_now", "pdir_now_hourly", "mm", "interval_sum"),
])
def test_rain_keeps_exact_hour_window_and_difference_between_missing_and_zero(source, product, unit, kind):
    start = START + timedelta(minutes=30 if source == "gsmap" else 0)
    row = {
        "source_id": source, "source_product": product, "window_start": start,
        "window_end": start + timedelta(hours=1), "valid_time": start + timedelta(hours=1),
        "unit": unit, "value_kind": kind, "cell_indices": [1, 2], "values": [0, None],
        "variable": "precipitation",
    }
    (result,) = hourly_cells([row])
    assert (result["window_start"], result["window_end"], result["values"]) == (
        start, start + timedelta(hours=1), [0, None],
    )
    assert basin_values(result, {"A": {1: 0.9, 2: 0.1}, "B": {2: 1}, "C": {}}, 0.8) == {
        "A": {"value_mm": 0.0, "coverage": 0.9},
        "B": {"value_mm": None, "coverage": 0.0},
        "C": {"value_mm": None, "coverage": 0.0},
    }


def test_archive_uses_original_run_on_duplicate_delivery():
    event = {"event_id": "e" * 64, "source_key": "pdir_now", "receipt_uri": "fixture"}
    requests = []

    def transport(request):
        requests.append((request.method, request.url.path))
        if request.method == "POST":
            document = json.loads(request.content)
            assert document["conf"] == {"mode": "ingest_manifest", "grid_receipt_uri": "fixture"}
            return httpx.Response(200, json={"state": "success"})
        if len(requests) == 1:
            return httpx.Response(404)
        return httpx.Response(200, json={"state": "success"})

    with httpx.Client(base_url="http://airflow.test", transport=httpx.MockTransport(transport)) as client:
        archive = AirflowArchive(client, "user", "password")
        archive.archive(event)
        archive.archive(event)
    assert [method for method, _ in requests] == ["GET", "POST", "GET"]
    assert requests[0][1] == requests[2][1]


def test_archive_retries_ambiguous_airflow_post_with_same_run_id(monkeypatch):
    event = {"event_id": "a" * 64, "source_key": "gsmap_now", "receipt_uri": "fixture"}
    gets = []
    posts = []
    monkeypatch.setattr("flashflood_data.live.grid_services.time.sleep", lambda _seconds: None)

    def transport(request):
        if request.method == "GET":
            gets.append(request.url.path)
            return httpx.Response(404 if len(gets) == 1 else 200, json={"state": "success"})
        posts.append(json.loads(request.content)["dag_run_id"])
        if len(posts) == 1:
            raise httpx.ReadTimeout("reply lost after creation", request=request)
        if len(posts) == 2:
            return httpx.Response(503)
        return httpx.Response(409)

    with httpx.Client(base_url="http://airflow.test", transport=httpx.MockTransport(transport)) as client:
        AirflowArchive(client, "user", "password").archive(event)
    assert len(posts) == 3 and len(set(posts)) == 1
    assert gets[0] == gets[1] and gets[0].endswith(posts[0])
