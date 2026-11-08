"""Outlet hints use directed river topology, independent of coordinate order."""

import json

import pytest
from shapely.geometry import LineString, box

from flashflood_data.pipelines.silver_static_features.outlet import derive_outlet_hint


def row(identifier, basin, following, coordinates, area=100):
    return {
        "object_id": "river-raw", "quality_status": "passed", "crs": "EPSG:4326",
        "geometry_wkb": LineString(coordinates).wkb,
        "source_fields_json": json.dumps({"HYRIV_ID": identifier, "HYBAS_L12": basin,
                                         "NEXT_DOWN": following, "UPLAND_SKM": area}),
    }


@pytest.mark.parametrize("reverse", [False, True])
def test_outlet_reference_is_independent_of_line_coordinate_order(reverse):
    coordinates = [(104.005, 21.005), (104.02, 21.005)]
    if reverse:
        coordinates.reverse()
    rows = [row(1, 10, 2, coordinates), row(2, 20, 0, [(104.02, 21.005), (104.03, 21.005)])]
    hint = derive_outlet_hint("10", box(104, 21, 104.01, 21.01), rows,
                              processing_crs="EPSG:32648", tolerance_m=500)
    assert hint["point"][0] == pytest.approx(104.01, abs=1e-6)
    assert hint["point"][1] == pytest.approx(21.005, abs=1e-6)
    assert hint["source_reach_id"] == "1"
    assert hint["object_ids"] == ["river-raw"]


def test_no_hint_is_invented_when_downstream_target_is_missing():
    assert derive_outlet_hint(
        "10", box(104, 21, 104.01, 21.01), [row(1, 10, 2, [(104, 21), (104.01, 21.01)])],
        processing_crs="EPSG:32648", tolerance_m=500,
    ) is None



def test_endorheic_terminal_network_is_classified_without_inventing_outlet():
    sink = row(1, 10, 0, [(104, 21), (104.005, 21.005)])
    fields = json.loads(sink["source_fields_json"])
    fields["ENDORHEIC"] = 1
    sink["source_fields_json"] = json.dumps(fields)
    reference = derive_outlet_hint("10", box(104, 21, 104.01, 21.01), [sink],
                                   processing_crs="EPSG:32648", tolerance_m=500)
    assert reference["kind"] == "endorheic"
    assert reference["point"] is None
    assert reference["sink_reach_ids"] == ["1"]


@pytest.mark.parametrize("reverse", [False, True])
def test_terminal_sink_orientation_is_resolved_from_incoming_reach(reverse):
    coordinates = [(104.005, 21.005), (104.007, 21.006)]
    if reverse:
        coordinates.reverse()
    sink = row(2, 10, 0, coordinates)
    fields = json.loads(sink["source_fields_json"])
    fields["ENDORHEIC"] = 1
    sink["source_fields_json"] = json.dumps(fields)
    incoming = row(1, 10, 2, [(104.001, 21.001), (104.005, 21.005)])
    reference = derive_outlet_hint("10", box(104, 21, 104.01, 21.01), [incoming, sink],
                                   processing_crs="EPSG:32648", tolerance_m=500)
    assert reference["sinks"][0]["point"] == pytest.approx([104.007, 21.006])
    assert reference["sinks"][0]["selection_method"] == "terminal-opposite-incoming-junction-v1"


@pytest.mark.parametrize('reverse', [False, True])
def test_terminal_headwater_sharing_an_oriented_sink_uses_the_same_receptor(reverse):
    sink_point = (104.007, 21.006)
    main = [(104.005, 21.005), sink_point]
    head = [(104.002, 21.008), sink_point]
    if reverse:
        main.reverse()
        head.reverse()
    rows = [row(2, 10, 0, main), row(3, 10, 0, head),
            row(1, 10, 2, [(104.001, 21.001), (104.005, 21.005)])]
    for item in rows[:2]:
        fields = json.loads(item['source_fields_json'])
        fields['ENDORHEIC'] = 1
        item['source_fields_json'] = json.dumps(fields)
    result = derive_outlet_hint('10', box(104, 21, 104.01, 21.01), rows,
                                processing_crs='EPSG:32648', tolerance_m=500)
    by_id = {item['reach_id']: item for item in result['sinks']}
    assert by_id['2']['point'] == pytest.approx(sink_point)
    assert by_id['3']['point'] == pytest.approx(sink_point)
    assert by_id['3']['selection_method'] == 'terminal-shared-validated-sink-junction-v1'
    assert by_id['3']['shared_sink_reference_reach_id'] == '2'


def test_coincident_unoriented_terminals_do_not_validate_each_other():
    rows = [row(i, 10, 0, [(104.001 + i * .001, 21.001), (104.007, 21.006)]) for i in (1, 2)]
    for item in rows:
        fields = json.loads(item['source_fields_json'])
        fields['ENDORHEIC'] = 1
        item['source_fields_json'] = json.dumps(fields)
    result = derive_outlet_hint('10', box(104, 21, 104.01, 21.01), rows,
                                processing_crs='EPSG:32648', tolerance_m=500)
    assert all(item['point'] is None for item in result['sinks'])
