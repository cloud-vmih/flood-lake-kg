"""Execute factory task bodies without requiring Airflow in the unit environment."""

import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration
from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaignActive

SOURCE = Path(__file__).parents[3] / "src/flashflood_data/pipelines/weather_ingest/airflow.py"


@pytest.fixture
def grid_document():
    definition = GridDefinition.create(
        source_id="gsmap", resolution_x=1, resolution_y=1, north=1, west=0, width=1, height=1,
    )
    return GridRegistration(
        definition.source_grid_version, "grid", {"row=0,col=0": 0}, definition,
    ).to_document()


class Skip(Exception):
    pass


def task_body(name, runtime, provider="gsmap"):
    tree = ast.parse(SOURCE.read_text())
    node = next(
        node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == name
    )
    node.decorator_list = []
    namespace = {
        "build_weather_runtime": lambda _: runtime,
        "config": SimpleNamespace(provider=provider),
        "config_path": Path("weather.yaml"),
        "AirflowSkipException": Skip,
        "_boolean": lambda value: value is True or str(value).lower() == "true",
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), namespace)  # noqa: S102 - trusted repository task AST
    return namespace[name]


def test_campaign_plan_routes_full_identity_without_standalone_fetch(grid_document):
    runtime = SimpleNamespace(repair_campaign_plan=lambda **kwargs: kwargs)
    result = task_body("plan_expected_windows", runtime)(
        {}, {}, "coverage_repair", "", "", "1", grid_document, "", "true", "campaign", "2", "parent"
    )
    assert result["campaign_id"] == "campaign"
    assert result["batch_sequence"] == 2
    assert result["run_id"] == "parent"
    assert result["grid"].scope_id == "grid"


@pytest.mark.parametrize("mode", ["catchup", "backfill", "coverage_repair"])
def test_active_campaign_skips_non_campaign_plan(mode, grid_document):
    def guard():
        raise RepairCampaignActive("campaign active")

    runtime = SimpleNamespace(assert_no_active_repair_campaign=guard)
    with pytest.raises(Skip, match="campaign active"):
        task_body("plan_expected_windows", runtime)(
            {}, {}, mode, "", "", "1", grid_document, "", "false", "", "", "parent"
        )


def test_continuation_uses_full_plan_after_finalization():
    plan = {"campaign_id": "campaign", "batch_sequence": 2, "missing": [], "other": "kept"}
    runtime = SimpleNamespace(
        continue_repair_campaign=lambda value, **kwargs: {"plan": value, **kwargs}
    )
    result = task_body("continue_weather_repair", runtime)(plan, {"bronze": {}}, "parent")
    assert result == {"plan": plan, "run_id": "parent"}


def test_standalone_run_has_no_child():
    result = task_body("continue_weather_repair", SimpleNamespace())({}, {}, "parent")
    assert result["trigger"] is False


def test_trigger_operator_skips_no_child_and_uses_durable_identity():
    tree = ast.parse(SOURCE.read_text())
    node = next(
        (
            node
            for node in tree.body
            if isinstance(node, ast.ClassDef) and node.name == "RepairCampaignTriggerOperator"
        ),
        None,
    )
    assert node is not None, "campaign trigger operator is missing"

    class Trigger:
        template_fields = ("conf",)

        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

        def execute(self, context):
            return self.trigger_run_id, self.conf

    namespace = {"TriggerDagRunOperator": Trigger, "AirflowSkipException": Skip}
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), namespace)  # noqa: S102 - trusted repository task AST
    operator = namespace["RepairCampaignTriggerOperator"](
        continuation_spec={"trigger": False}, task_id="trigger", trigger_dag_id="weather"
    )
    with pytest.raises(Skip):
        operator.execute({})
    operator.continuation_spec = {
        "trigger": True,
        "trigger_run_id": "campaign__000003",
        "conf": {"batch_sequence": 3},
    }
    assert operator.execute({}) == ("campaign__000003", {"batch_sequence": 3})
    assert operator.reset_dag_run is False
    assert operator.skip_when_already_exists is True
    assert operator.wait_for_completion is False


def test_ordinary_plan_keeps_existing_manual_arguments(grid_document):
    runtime = SimpleNamespace(
        assert_no_active_repair_campaign=lambda: None,
        plan_document=lambda cursors, safe_ends, **kwargs: kwargs,
    )
    result = task_body("plan_expected_windows", runtime)(
        {}, {}, "coverage_repair", "start", "end", "4", grid_document, "plan.json",
        "false", "", "", "parent",
    )
    assert result["mode"] == "coverage_repair"
    assert result["requested_start"] == "start"
    assert result["requested_end"] == "end"
    assert result["requested_limit"] == "4"
    assert result["repair_plan_uri"] == "plan.json"
    assert "recheck_revisions" not in result


def test_pdir_backfill_plan_forwards_revision_check(grid_document):
    runtime = SimpleNamespace(
        assert_no_active_repair_campaign=lambda: None,
        plan_document=lambda cursors, safe_ends, **kwargs: kwargs,
    )
    result = task_body("plan_expected_windows", runtime, provider="pdir_now")(
        {}, {}, "backfill", "start", "end", "1", grid_document, "", "false", "", "", "parent",
        recheck_revisions="true",
    )
    assert result["recheck_revisions"] is True


@pytest.mark.parametrize("mode,campaign_id", [("catchup", "campaign"), ("coverage_repair", "")])
def test_malformed_campaign_conf_cannot_fall_back_to_fetch(mode, campaign_id, grid_document):
    with pytest.raises(ValueError, match="requires a coverage repair campaign"):
        task_body("plan_expected_windows", SimpleNamespace())(
            {}, {}, mode, "", "", "1", grid_document, "", "true", campaign_id, "0", "parent"
        )


def test_empty_bronze_batch_still_publishes_successful_completion():
    tree = ast.parse(SOURCE.read_text())
    node = next(
        item
        for item in ast.walk(tree)
        if isinstance(item, ast.FunctionDef) and item.name == "publish_bronze_update"
    )
    decorators = [ast.unparse(item) for item in node.decorator_list]
    assert any("none_failed_min_one_success" in item for item in decorators)
    node.decorator_list = []
    namespace = {
        "config": SimpleNamespace(source_id="gsmap"),
        "WEATHER_BRONZE_ASSET": SimpleNamespace(uri="unused"),
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), namespace)  # noqa: S102 - trusted repository task AST
    result = namespace["publish_bronze_update"]([], {"mode": "coverage_repair"})
    assert result["published_objects"] == 0
    assert result["source_id"] == "gsmap"
    assert "publish_bronze_update(parsed, landing_result)" in SOURCE.read_text()
