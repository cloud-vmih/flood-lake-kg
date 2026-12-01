"""Acceptance must reject late Trino errors and broken data relationships."""

import io
import json
import runpy
from pathlib import Path

import pytest

tool = runpy.run_path(str(Path(__file__).parents[4] / "tools/smoke/flood_events_trino_review.py"))


def test_trino_collects_pages_even_when_initial_page_has_no_rows():
    pages = iter(
        [
            {"id": "q1", "nextUri": "http://trino:8080/next"},
            {
                "id": "q1",
                "columns": [{"name": "count"}],
                "data": [[3]],
                "nextUri": "http://trino:8080/last",
            },
            {"id": "q1", "data": [[4]]},
        ]
    )
    requests = []

    def opener(request, **kwargs):
        requests.append(request.get_method())
        return io.StringIO(json.dumps(next(pages)))

    assert tool["query"]("http://trino:8080", "SELECT 3", opener=opener) == {
        "query_id": "q1",
        "rows": [{"count": 3}, {"count": 4}],
    }
    assert requests == ["POST", "GET", "GET"]


def test_late_page_error_fails_instead_of_accepting_partial_rows():
    pages = iter(
        [
            {
                "id": "q2",
                "columns": [{"name": "count"}],
                "data": [[3]],
                "nextUri": "http://trino:8080/last",
            },
            {"error": {"errorName": "QUERY_FAILED", "message": "cannot read snapshot"}},
        ]
    )
    with pytest.raises(RuntimeError, match="QUERY_FAILED"):
        tool["query"](
            "http://trino:8080",
            "SELECT 3",
            opener=lambda *a, **k: io.StringIO(json.dumps(next(pages))),
        )


def acceptance_rows():
    counts = {
        "documents": 32,
        "mentions": 31,
        "accepted_mentions": 3,
        "needs_review": 28,
        "events": 3,
        "active_evidence_rows": 3,
        "total_historical_evidence_rows": 4,
        "basin_links": 25,
    }
    zeroes = (
        "orphan_mentions",
        "orphan_evidence",
        "orphan_basin_links",
        "events_without_evidence",
        "events_without_basins",
        "unverified_affected_areas",
        "invalid_current_document_count",
        "invalid_current_event_count",
        "invalid_evidence_spans",
        "invalid_document_checksums",
        *("duplicate_" + name for name in tool["EVENT_TABLE_KEYS"]),
    )
    return counts, [
        {"metric": k, "value": v} for k, v in {**counts, **dict.fromkeys(zeroes, 0)}.items()
    ]


def test_acceptance_keeps_historical_evidence_separate_from_active_evidence():
    baseline, rows = acceptance_rows()
    assert tool["verify_metrics"](rows, baseline)["total_historical_evidence_rows"] == 4


@pytest.mark.parametrize("mutation", ["orphan", "missing", "duplicate", "wrong_count"])
def test_acceptance_rejects_corruption_and_incomplete_results(mutation):
    baseline, rows = acceptance_rows()
    if mutation == "orphan":
        next(r for r in rows if r["metric"] == "orphan_basin_links")["value"] = 1
    elif mutation == "missing":
        rows.pop()
    elif mutation == "duplicate":
        rows.append(dict(rows[0]))
    else:
        rows[0]["value"] = 33
    with pytest.raises(ValueError, match="metrics"):
        tool["verify_metrics"](rows, baseline)
