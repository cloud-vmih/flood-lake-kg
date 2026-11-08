"""Exploratory endpoint choices cannot silently become validated references."""

import json
import runpy
from pathlib import Path

import pytest
from shapely.geometry import LineString

ROOT = Path(__file__).resolve().parents[4]
endpoint_hypotheses = runpy.run_path(str(ROOT / 'tools/smoke/static_sink_hypotheses_review.py'))['endpoint_hypotheses']


def row(identifier, coords):
    return {'source_fields_json': json.dumps({'HYRIV_ID': identifier}),
            'geometry_wkb': LineString(coords).wkb, 'crs': 'EPSG:4326'}


def test_reversing_line_does_not_select_a_different_endpoint_hypothesis():
    reference = {'sinks': [{'reach_id': '1', 'point': None}]}
    coords = [(104, 21), (104.01, 21.01)]
    first = endpoint_hypotheses(reference, [row(1, coords)])
    second = endpoint_hypotheses(reference, [row(1, list(reversed(coords)))])
    assert first == second
    assert len(first) == 2
    assert all(case[0]['is_hypothesis'] for case in first)
    assert reference['sinks'][0]['point'] is None


def test_only_unresolved_references_expand_and_case_count_is_bounded():
    validated = {'reach_id': '1', 'point': [104, 21], 'selection_method': 'incoming-junction'}
    reference = {'sinks': [validated, {'reach_id': '2', 'point': None}, {'reach_id': '3', 'point': None}]}
    rows = [row(i, [(104, 21), (104.01, 21.01)]) for i in (2, 3)]
    cases = endpoint_hypotheses(reference, rows)
    assert len(cases) == 4
    assert all(case[0] == validated and 'is_hypothesis' not in case[0] for case in cases)
    with pytest.raises(ValueError, match='limit'):
        endpoint_hypotheses(reference, rows, max_cases=3)
