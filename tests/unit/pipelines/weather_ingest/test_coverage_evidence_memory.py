"""Coverage audit streams Arrow and shares repeated grid arrays without changing evidence."""

from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest

from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime


def runtime_for(table):
    return WeatherRuntime(
        root=Path("."),
        config=SimpleNamespace(),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
        table_store=SimpleNamespace(catalog=SimpleNamespace(load_table=lambda _: table)),
    )


def batch(rows):
    return pa.RecordBatch.from_pylist(rows)


def test_coverage_uses_stream_and_shares_exact_cell_arrays_across_batches():
    scans = []
    time = datetime(2020, 1, 1, tzinfo=UTC)

    def row(object_id, indices):
        return {
            "object_id": object_id,
            "cell_indices": indices,
            "variable": "surface_runoff",
            "valid_time": time,
            "source_grid_version": "grid",
        }

    blocks = [batch([row("a", [1, 2]), row("b", [1, 3])]), batch([row("c", [1, 2])])]

    class Scan:
        def to_arrow(self):
            pytest.fail("Coverage evidence materialized the entire Arrow table")

        def to_arrow_batch_reader(self):
            return iter(blocks)

    class Table:
        def refresh(self):
            pass

        def current_snapshot(self):
            return SimpleNamespace(snapshot_id=123)

        def scan(self, **kwargs):
            scans.append(kwargs)
            return Scan()

    rows, snapshots = runtime_for(Table())._coverage_evidence(("a", "b", "c"))
    assert len(rows) == 3
    assert tuple(rows[0]["cell_indices"]) == (1, 2)
    assert rows[0]["cell_indices"] is rows[2]["cell_indices"]
    assert rows[0]["cell_indices"] is not rows[1]["cell_indices"]
    assert rows[0]["valid_time"] == time
    assert rows[0]["variable"] is rows[2]["variable"]
    assert snapshots == {"bronze.weather_raster_slice": 123}
    assert all(
        call["snapshot_id"] == 123 and "values" not in call["selected_fields"] for call in scans
    )


def test_arrow_python_conversion_is_bounded_to_small_chunks():
    sizes = []

    class Block:
        num_rows = 2050

        def to_pylist(self):
            pytest.fail("Whole Arrow record batch converted to Python at once")

        def slice(self, offset, length):
            sizes.append(length)
            return SimpleNamespace(
                to_pylist=lambda: (
                    [{"object_id": "a", "cell_indices": [1, 2]}]
                    * min(length, self.num_rows - offset)
                )
            )

    class Table:
        def refresh(self):
            pass

        def current_snapshot(self):
            return SimpleNamespace(snapshot_id=99)

        def scan(self, **kwargs):
            return SimpleNamespace(to_arrow_batch_reader=lambda: iter([Block()]))

    rows, _ = runtime_for(Table())._coverage_evidence(("a",))
    assert len(rows) == 2050
    assert max(sizes) <= 512
    assert rows[0]["cell_indices"] is rows[-1]["cell_indices"]


def test_empty_object_selection_does_not_open_catalog():
    runtime = runtime_for(None)

    def forbidden(_):
        pytest.fail("No object IDs must not scan all data")

    runtime.table_store.catalog.load_table = forbidden
    assert runtime._coverage_evidence(()) == ([], {"bronze.weather_raster_slice": None})
