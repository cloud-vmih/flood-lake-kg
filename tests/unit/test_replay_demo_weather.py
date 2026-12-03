from datetime import UTC, datetime
from pathlib import Path
from runpy import run_path

_weather = run_path(str(Path(__file__).resolve().parents[2] / "tools/replay_demo/weather.py"))
normalize_slice = _weather["normalize_slice"]
weighted_value = _weather["weighted_value"]


def test_era5_reset_and_contiguous_difference():
    midnight = datetime(2025, 7, 25, 0, tzinfo=UTC)
    reset = midnight.replace(hour=1)
    second = midnight.replace(hour=2)
    assert normalize_slice(reset, [0.004], "m", None) == [4.0]
    assert normalize_slice(second, [0.010], "m", [0.004]) == [6.0]
    assert normalize_slice(midnight, [0.010], "m", None) == [None]
    assert normalize_slice(second, [0.003], "m", [0.004]) == [None]


def test_soil_bounds_and_coverage_without_zero_fill():
    hour = datetime(2025, 7, 25, 2, tzinfo=UTC)
    assert normalize_slice(hour, [0.3, 1.2, None], "m3/m3", None) == [0.3, None, None]
    assert normalize_slice(hour, [0.3, "NaN"], "m**3 m**-3", None) == [0.3, None]
    assert weighted_value({10: None, 11: 4.0}, [(10, 0.5), (11, 0.5)]) == (None, 0.5)
    assert weighted_value({10: 0.0, 11: 4.0}, [(10, 0.5), (11, 0.5)]) == (2.0, 1.0)
