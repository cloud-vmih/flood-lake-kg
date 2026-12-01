"""Bronze flood-event files preserve source text before Silver cleanup."""

import json
from pathlib import Path

import pandas as pd
import pytest

from flashflood_data.pipelines.flood_events.bronze import parse_events


def test_event_parser_preserves_original_columns_and_time_text(tmp_path: Path) -> None:
    path = tmp_path / "events.xlsx"
    pd.DataFrame(
        [{"STT": 3, "Năm": 2024, "Ngày xảy ra": "10/8/2024", "Mô tả ngắn": "Lũ quét"}]
    ).to_excel(path, index=False)

    rows = parse_events(path, object_id="raw-event", run_id="parse-1", parser_version="v1")

    assert rows[0]["source_record_id"] == "3"
    assert rows[0]["source_valid_time"] == "10/8/2024"
    assert json.loads(rows[0]["original_fields_json"])["Mô tả ngắn"] == "Lũ quét"


def test_csv_source_ids_survive_reordering_and_keep_original_values(tmp_path):
    path = tmp_path / "events.csv"
    pd.DataFrame(
        [{"STT": "A-7", "Mô tả ngắn": "Lũ xảy ra."}, {"STT": "12", "Mô tả ngắn": "Lũ quét."}]
    ).to_csv(path, index=False)
    rows = parse_events(path, object_id="raw", run_id="run", parser_version="v2")
    assert [r["source_record_id"] for r in rows] == ["A-7", "12"]
    assert json.loads(rows[1]["original_fields_json"])["STT"] == "12"


def test_csv_duplicate_source_ids_fail_instead_of_becoming_row_numbers(tmp_path):
    path = tmp_path / "events.csv"
    pd.DataFrame([{"STT": "7", "Mô tả ngắn": "Lũ xảy ra."}] * 2).to_csv(path, index=False)
    with pytest.raises(ValueError, match="duplicate"):
        parse_events(path, object_id="raw", run_id="run", parser_version="v2")
