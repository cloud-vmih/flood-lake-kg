"""Facilities quality-policy compilation contract."""

from pathlib import Path

import pytest

from flashflood_data.pipelines.silver_facilities.quality import compile_facilities_quality_plans
from flashflood_data.shared.quality.policy import load_quality_policy

ROOT = Path(__file__).resolve().parents[4]
POLICY_PATH = ROOT / "config/quality/silver_facilities.yaml"


def test_policy_compiles_complete_facility_and_relation_quality_gates() -> None:
    policy = load_quality_policy(POLICY_PATH)
    plans = compile_facilities_quality_plans(
        policy,
        (
            "healthcare", "emergency_response", "shelter", "education",
            "civic_support", "power_infrastructure", "water_infrastructure",
            "communications_infrastructure",
        ),
    )

    facility_rules = {rule.rule_id: rule for rule in plans.facilities.rules}
    relation_rules = {rule.rule_id: rule for rule in plans.relations.rules}
    assert facility_rules["facility_geometry_valid"].severity == "reject"
    assert facility_rules["facility_capacity_available"].severity == "warning"
    assert facility_rules["facility_capacity_nonnegative"].severity == "reject"
    assert facility_rules["facility_possible_duplicate"].severity == "warning"
    assert relation_rules["facility_basin_foreign_keys_exist"].severity == "fatal"
    assert relation_rules["facility_basin_distance_available"].severity == "warning"


def test_quality_compiler_rejects_incomplete_policy(tmp_path: Path) -> None:
    import yaml

    document = yaml.safe_load(POLICY_PATH.read_text(encoding="utf-8"))
    document["rules"] = document["rules"][:-1]
    path = tmp_path / "policy.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    policy = load_quality_policy(path)

    with pytest.raises(ValueError, match="exactly the approved domain rules"):
        compile_facilities_quality_plans(policy, ("healthcare",))
