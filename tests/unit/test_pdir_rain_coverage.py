from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from tools.calibration.pdir_rain_coverage import scan_season


def test_pdir_window_requires_consecutive_covered_hours_from_one_grid():
    start = datetime(2024, 5, 31, 17, tzinfo=UTC)
    end = start + timedelta(hours=5)
    rows = [
        {
            "basin_id": "100",
            "source_grid_version": "grid-a" if offset < 2 else "grid-b",
            "window_start": start + timedelta(hours=offset - 1),
            "window_end": start + timedelta(hours=offset),
            "value": 1.0,
            "valid_coverage_fraction": 0.79 if offset == 3 else 0.8,
            "source_id": "pdir_now",
            "source_product": "pdir_now_hourly",
            "variable": "precipitation",
            "vertical_level": "surface",
            "unit": "mm",
            "value_kind": "interval_sum",
        }
        for offset in range(-5, 5)
    ]
    result = scan_season(pd.DataFrame(rows), start, end, ["100", "200"], 0.8)
    counts = {
        (r["basin_id"], r["source_grid_version"], r["window_hours"]): r["valid_windows"]
        for r in result["basin_results"]
    }
    assert result["expected_hours_per_basin"] == 5
    assert [counts["100", "grid-a", width] for width in (1, 3, 6)] == [2, 2, 2]
    assert [counts["100", "grid-b", width] for width in (1, 3, 6)] == [2, 0, 0]
    assert counts["200", "grid-a", 1] == 0
    with pytest.raises(ValueError, match="multiple records"):
        scan_season(pd.DataFrame([*rows, rows[0]]), start, end, ["100"], 0.8)
