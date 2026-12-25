import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("redis")

from fastapi import Response

from flashflood_data.serving.live import grid
from flashflood_data.serving.rain import rain_map
from flashflood_data.serving.trino import ServingUnavailable


class Reader:
    def __init__(self):
        self.calls = 0
        self.trino = self

    def basin_scope(self, scope):
        return {"basin_version": "v1", "rows": [{"basin_id": basin} for basin in ["A", "B", "C"]]}

    def query(self, sql, max_rows):
        if "table_snapshot_ref" in sql:
            return [{"iceberg_snapshot_id": 51}]
        self.calls += 1
        assert "FOR VERSION AS OF 51" in sql
        assert max_rows >= 26 * 3
        return [
            {
                "basin_id": basin,
                "source_id": "pdir_now",
                "source_product": "pdir_now_hourly",
                "variable": "precipitation",
                "source_slice_id": "slice",
                "value": value,
                "valid_coverage_fraction": 1,
                "window_start": "2026-12-15T10:00:00Z",
                "window_end": "2026-12-15T11:00:00Z",
                "model_run_time": None,
                "available_at": "2026-12-15T12:00:00Z",
            }
            for basin, value in (("A", 0), ("B", 3.2))
        ]


def request(reader):
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(repository=reader)))


def test_all_basins_share_one_silver_read_but_keep_their_own_rain(monkeypatch):
    reader = Reader()
    req = request(reader)
    now = 0
    monkeypatch.setattr(grid, "monotonic", lambda: now)

    async def read():
        nonlocal now
        a, b, c = await asyncio.gather(
            *(grid.grid_latest(req, Response(), "scope", bid) for bid in "ABC")
        )
        assert reader.calls == 1
        assert a["basin_ids"] == ["A", "B", "C"]
        assert a["sources"][0]["windows"][0]["value_mm"] == 0
        assert b["sources"][0]["windows"][0]["value_mm"] == 3.2
        assert not c["sources"]
        now = 31
        await grid.grid_latest(req, Response(), "scope", "A")
        assert reader.calls == 2

    asyncio.run(read())


def test_trino_failure_is_distinct_from_no_data(monkeypatch):
    def unavailable(*args):
        raise ServingUnavailable("timeout")

    monkeypatch.setattr(grid, "_silver", unavailable)
    with pytest.raises(ServingUnavailable):
        asyncio.run(grid.grid_latest(request(Reader()), Response(), "scope", "A"))


def test_redis_without_selected_basin_falls_back_to_silver(monkeypatch):
    async def partial(redis, scope):
        return {
            "pdir_now": {
                "status": "PROVISIONAL",
                "source": "pdir_now",
                "event_id": "test",
                "object_id": "raw",
                "available_at": None,
                "generated_at": None,
                "expires_at": "2099-01-01T00:00:00Z",
                "model_run_time": None,
                "basin_version": "v1",
                "windows": [
                    {
                        "window_start": "2026-12-15T11:00:00Z",
                        "window_end": "2026-12-15T12:00:00Z",
                        "variable": "precipitation",
                        "basins": {"A": {"value_mm": 5, "coverage": 1}},
                    }
                ],
            }
        }

    monkeypatch.setattr(grid, "snapshots", partial)
    req = request(Reader())
    result = asyncio.run(grid.grid_latest(req, Response(), "scope", "B"))
    assert result["sources"][0]["status"] == "SILVER"
    assert result["sources"][0]["windows"][0]["value_mm"] == 3.2


def test_six_hour_history_reads_one_snapshot_and_preserves_zero():
    end = datetime(2026, 12, 15, 11, tzinfo=UTC)
    start = end - timedelta(hours=6)

    class HistoryReader(Reader):
        def authorize_scope(self, scope):
            assert scope == "scope"

        def query(self, sql, max_rows):
            if "table_snapshot_ref" in sql:
                return [{"iceberg_snapshot_id": 51}]
            self.calls += 1
            assert "FOR VERSION AS OF 51" in sql
            assert start.isoformat() in sql and end.isoformat() in sql
            assert "model_run_time IS NULL" in sql
            return [
                {
                    "basin_id": basin, "source_id": "era5_land",
                    "source_product": "reanalysis-era5-land", "variable": "precipitation",
                    "source_slice_id": "slice", "value": value,
                    "valid_coverage_fraction": 1, "model_run_time": None,
                    "window_start": (start + timedelta(hours=slot - 1)).isoformat(),
                    "window_end": (start + timedelta(hours=slot)).isoformat(),
                    "available_at": end.isoformat(),
                }
                for basin, value, slots in (("A", 0, 6), ("B", 2.5, 6), ("C", 1, 5))
                for slot in range(1, slots + 1)
            ]

    reader = HistoryReader()
    req = request(reader)

    async def read():
        async def rain():
            return await rain_map(
                req, Response(), reader, "scope", target_time=end, window_hours=6, historical=True,
            )

        a, b = await asyncio.gather(rain(), rain())
        assert a == b
        assert reader.calls == 1
        assert a["silver_snapshot_id"] == "51"
        assert a["values"] == {"A": 0, "B": 15}
        assert a["quality"] == "PARTIAL"

    asyncio.run(read())


def test_release_polling_shares_query_and_refreshes_after_ttl(monkeypatch):
    now = 0
    calls = []
    monkeypatch.setattr(grid, "monotonic", lambda: now)
    repo = SimpleNamespace(latest=lambda *args: calls.append(args) or len(calls))
    state = SimpleNamespace(repository=repo)

    async def read():
        nonlocal now
        first = await asyncio.gather(*(grid._latest_operational_release(state, "scope") for _ in range(8)))
        assert first == [1] * 8
        now = 6
        assert await grid._latest_operational_release(state, "scope") == 2

    asyncio.run(read())
