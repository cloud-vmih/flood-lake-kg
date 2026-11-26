from dataclasses import replace
from pathlib import Path

import pytest

from flashflood_data.pipelines.silver_river.models import RiverTopologyReport
from flashflood_data.shared.quality.policy import load_quality_policy

ROOT = Path(__file__).parents[4]


def test_policy_compilation_enforces_fatal_cycle_and_rejected_internal_target():
    from flashflood_data.pipelines.silver_river.quality import compile_river_quality_plans

    policy = load_quality_policy(ROOT / "config/quality/silver_river_network.yaml")
    plans = compile_river_quality_plans(
        policy, RiverTopologyReport(cycle_reach_ids=("r1",), rejected_target_ids=("r2",))
    )
    fatal = {r.rule_id: r for r in plans.edge.fatal_rules}
    assert fatal["river_topology_acyclic"].predicate_sql == "FALSE"
    assert fatal["river_internal_target_exists"].predicate_sql == "FALSE"
    assert {r.rule_id for r in plans.reach.reject_rules} == {
        "river_source_id_present",
        "river_geometry_usable",
    }
    assert {r.rule_id for r in plans.basin.warning_rules} == {"river_basin_zero_length_touch"}
    with pytest.raises(ValueError):
        compile_river_quality_plans(replace(policy, rules=policy.rules[:-1]), RiverTopologyReport())
    downgraded = tuple(
        replace(r, severity="warning") if r.rule_id == "river_topology_acyclic" else r
        for r in policy.rules
    )
    with pytest.raises(ValueError):
        compile_river_quality_plans(replace(policy, rules=downgraded), RiverTopologyReport())


def test_empty_local_overlay_has_named_fatal_finding():
    from flashflood_data.pipelines.silver_river.quality import (
        basin_nonempty_finding,
        compile_river_quality_plans,
    )

    policy = load_quality_policy(ROOT / "config/quality/silver_river_network.yaml")
    plans = compile_river_quality_plans(policy, RiverTopologyReport())
    assert "river_basin_nonempty" in {rule.rule_id for rule in plans.basin.fatal_rules}
    finding = basin_nonempty_finding(0)
    assert finding.rule_id == "river_basin_nonempty"
    assert finding.severity == "fatal"
    assert finding.status == "failed"
    assert finding.observed_value == {"local_overlay_count": 0}
    assert basin_nonempty_finding(1).status == "passed"


def test_fatal_reach_gate_keeps_independently_rejected_rows_and_findings():
    from flashflood_data.pipelines.silver_river.quality import combine_reach_quality
    from flashflood_data.shared.quality.models import QualityFinding
    from flashflood_data.shared.spark.quality import SparkQualityOutcome

    rejection = QualityFinding(
        rule_id="river_source_id_present",
        rule_version="v1",
        severity="reject",
        status="failed",
        observed_value=1,
    )
    duplicate = QualityFinding(
        rule_id="river_business_key_unique",
        rule_version="v1",
        severity="fatal",
        status="failed",
        observed_value=2,
    )
    rejected = ({"_source_feature_id": "bad-id"},)
    partition = SparkQualityOutcome(
        accepted=({"river_reach_id": "hydrorivers_v10:1"},),
        rejected=rejected,
        findings=(rejection,),
        blocked=False,
        quality_status="passed",
    )
    fatal = SparkQualityOutcome(
        accepted=(), rejected=(), findings=(duplicate,), blocked=True, quality_status="failed"
    )
    result = combine_reach_quality(partition, fatal)
    assert result.blocked
    assert result.accepted == ()
    assert result.rejected == ({"_source_feature_id": "bad-id"},)
    assert result.findings == (rejection, duplicate)
    assert result.quality_status == "failed"


def test_routing_metric_policy_uses_traced_length_and_guards_method():
    from flashflood_data.pipelines.silver_river.quality import compile_river_quality_plans

    policy = load_quality_policy(ROOT / "config/quality/silver_river_network.yaml")
    plans = compile_river_quality_plans(policy, RiverTopologyReport())
    sql = next(
        r.predicate_sql
        for r in plans.edge.fatal_rules
        if r.rule_id == "river_dem_metrics_consistent"
    )
    assert "dem_path_length_m" in sql
    assert "dem_d8_topology_snap_v1" in sql
