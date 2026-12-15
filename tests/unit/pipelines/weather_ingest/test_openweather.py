import json

import pytest
from typer.testing import CliRunner

from flashflood_data.cli.app import app


def write_capture(path, request_id, records, *,
                  location="sonla-pilot-01", retrieved="2026-12-13T00:00:00Z"):
    path.mkdir()
    (path / "metadata.txt").write_text(
        f"request_id={request_id}\nlocation_id={location}\nretrieved_at={retrieved}\n"
    )
    (path / "response.json").write_text(json.dumps({"data": records}))
    return path


def capture(path, request_id, records):
    write_capture(path, request_id, records)
    return CliRunner().invoke(app, ["bronze", "preview-openweather", str(path)])


def test_same_forecast_keeps_revision_across_raw_captures(tmp_path):
    records = [
        {"dt": 1777451940, "precipitation": 0},
        {"dt": 1777452060, "precipitation": 3.0},
    ]
    first = capture(tmp_path / "first", "request-1", records)
    second = capture(tmp_path / "second", "request-2", records[::-1])
    assert first.exit_code == second.exit_code == 0
    first_rows = [json.loads(line) for line in first.stdout.splitlines()]
    second_rows = [json.loads(line) for line in second.stdout.splitlines()]
    assert [row["rain_rate_mm_h"] for row in first_rows] == [0, 3.0]
    assert first_rows[0]["valid_end"] < first_rows[1]["valid_start"]
    assert first_rows[0]["forecast_revision_id"] == second_rows[0]["forecast_revision_id"]
    assert first_rows[0]["object_id"] != second_rows[0]["object_id"]


@pytest.mark.parametrize("precipitation", [None, -1, True, "0"])
def test_invalid_precipitation_does_not_emit_rows(tmp_path, precipitation):
    result = capture(
        tmp_path / "bad", "request-1", [{"dt": 1777451940, "precipitation": precipitation}]
    )
    assert result.exit_code == 1
    assert result.stdout == ""
    assert "precipitation" in result.stderr


def test_silver_selects_revision_and_reports_missing_minutes(tmp_path):
    timestamp = 1797120000  # 2026-12-13 00:00 UTC
    a_rows = [{"dt": timestamp, "precipitation": 6},
              {"dt": timestamp + 60, "precipitation": 8}]
    b_rows = [{"dt": timestamp, "precipitation": 2}]
    captures = [
        write_capture(tmp_path / "old", "old", [{"dt": timestamp, "precipitation": 20}],
                      location="a", retrieved="2026-12-12T23:57:00Z"),
        write_capture(tmp_path / "a", "a", a_rows,
                      location="a", retrieved="2026-12-12T23:58:00Z"),
        write_capture(tmp_path / "b", "b", b_rows, location="b"),
        write_capture(tmp_path / "future", "future", [{"dt": timestamp, "precipitation": 100}],
                      location="a", retrieved="2026-12-13T00:01:00Z"),
        write_capture(tmp_path / "repeat-old", "repeat-old",
                      [{"dt": timestamp, "precipitation": 20}], location="a",
                      retrieved="2026-12-12T23:59:00Z"),
    ]
    mapping = tmp_path / "mapping.json"
    mapping.write_text(json.dumps([
        {"basin_id": "4120068000", "basin_version": "test", "sampling_version": "test",
         "location_id": location, "latitude": latitude, "longitude": 103.60, "weight": 0.5}
        for location, latitude in [("a", 21.56), ("b", 21.57)]
    ]))
    result = CliRunner().invoke(app, [
        "preview-openweather-silver", *map(str, reversed(captures)), "--mapping", str(mapping),
        "--as-of", "2026-12-13T00:00:00Z", "--start", "2026-12-13T00:00:00Z",
        "--end", "2026-12-13T00:03:00Z", "--min-coverage", "0.75",
    ])
    assert result.exit_code == 0, result.output
    full, partial, missing = (json.loads(line) for line in result.stdout.splitlines())
    assert full["rain_rate_mm_h"] == 4
    assert full["rainfall_mm"] == pytest.approx(4 / 60)
    assert full["point_coverage_fraction"] == 1
    assert [ref["location_id"] for ref in full["forecast_revision_refs"]] == ["a", "b"]
    assert partial["quality_status"] == "PARTIAL"
    assert partial["point_coverage_fraction"] == 0.5
    assert partial["rainfall_mm"] is None
    assert missing["quality_status"] == "NO_DATA"
    assert missing["point_coverage_fraction"] == 0
    assert full["forecast_set_id"] == partial["forecast_set_id"] == missing["forecast_set_id"]


def test_15min_capture_preserves_probability_and_missing_rain(tmp_path):
    raw = write_capture(tmp_path / "quarter-hour", "quarter-hour", [
        {"dt": 1797120000, "pop": 0.25},
        {"dt": 1797120900, "pop": 0.5, "rain": {"1h": 2.0}},
    ])
    with (raw / "metadata.txt").open("a") as stream:
        stream.write("product=one_call_15min\n")

    result = CliRunner().invoke(app, ["bronze", "preview-openweather", str(raw)])
    assert result.exit_code == 0, result.output
    dry, rain = (json.loads(line) for line in result.stdout.splitlines())
    assert dry["pop"] == 0.25
    assert dry["rain_raw"] is None
    assert rain["rain_raw"] == 2.0
    assert rain["rain_rate_mm_h"] is None
    assert dry["valid_end"] == rain["valid_start"] == "2026-12-13T00:15:00+00:00"
