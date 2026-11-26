def test_numeric_identifier_normalizes_zero_and_float_without_identity_loss():
    from flashflood_data.pipelines.silver_river.topology import provider_identifier

    for value in (42, 42.0, "0042", "42.0"):
        assert provider_identifier(value) == "42"
    assert provider_identifier(0) == "0"
    for value in (None, True, -1, 42.5, "nan", "abc"):
        assert provider_identifier(value) is None


def test_topology_distinguishes_provider_terminal_external_and_missing_links():
    from flashflood_data.pipelines.silver_river.topology import analyze_river_topology

    report = analyze_river_topology(
        [
            ("hydrorivers_v10:0", "1"),
            ("hydrorivers_v10:1", "90"),
            ("hydrorivers_v10:2", "0"),
            ("hydrorivers_v10:3", None),
        ]
    )
    assert report.internal_edge_count == 1
    assert report.external_reach_ids == ("hydrorivers_v10:1",)
    assert report.terminal_reach_ids == ("hydrorivers_v10:2", "hydrorivers_v10:3")
    assert report.missing_link_reach_ids == ("hydrorivers_v10:3",)
    assert report.cycle_reach_ids == ()


def test_cycle_self_loop_and_duplicate_ids_are_reported():
    from flashflood_data.pipelines.silver_river.topology import analyze_river_topology

    report = analyze_river_topology(
        [
            ("hydrorivers_v10:1", "2"),
            ("hydrorivers_v10:2", "1"),
            ("hydrorivers_v10:3", "3"),
            ("hydrorivers_v10:4", "0"),
            ("hydrorivers_v10:4", "0"),
        ]
    )
    assert report.cycle_reach_ids == ("hydrorivers_v10:1", "hydrorivers_v10:2", "hydrorivers_v10:3")
    assert report.duplicate_reach_ids == ("hydrorivers_v10:4",)
    assert report.topological_order == ("hydrorivers_v10:4",)


def test_long_chain_does_not_use_recursive_graph_walk():
    from flashflood_data.pipelines.silver_river.topology import analyze_river_topology

    report = analyze_river_topology((f"hydrorivers_v10:{i}", str(i + 1)) for i in range(10000))
    assert report.reach_count == 10000
    assert report.internal_edge_count == 9999
    assert not report.cycle_reach_ids
