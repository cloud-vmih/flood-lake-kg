"""One-shot campaign bootstrap precedes DAG activation and survives CLI retries."""

import importlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from flashflood_data.cli import app


def prepared():
    return {
        "campaign_id": "campaign-a",
        "status": "active",
        "dag_id": "gsmap_standard_ingest",
        "trigger_run_id": "coverage_repair__campaign-a__000000",
        "conf": {
            "mode": "coverage_repair",
            "auto_continue": True,
            "campaign_id": "campaign-a",
            "batch_sequence": 0,
            "object_limit": 24,
        },
    }


def install_runtime(monkeypatch, tmp_path, events, *, result=None):
    from flashflood_data.pipelines.weather_ingest import runtime

    def start(**kwargs):
        events.append(("prepare", kwargs))
        return prepared() if result is None else result

    def build(config, root=None, *, read_only=False):
        assert read_only
        assert config == tmp_path / "config/pipelines/weather/gsmap_standard.yaml"
        return SimpleNamespace(start_repair_campaign=start)

    monkeypatch.setattr(runtime, "build_weather_runtime", build)


def arguments(tmp_path, *extra):
    return [
        "start-weather-coverage-repair",
        "--root",
        str(tmp_path),
        "--source",
        "gsmap_standard",
        "--start",
        "2020-01-01T00:00:00Z",
        "--end",
        "2020-02-01T00:00:00Z",
        *extra,
    ]


def test_prepare_only_saves_campaign_without_airflow(monkeypatch, tmp_path):
    events = []
    install_runtime(monkeypatch, tmp_path, events)
    result = CliRunner().invoke(app, arguments(tmp_path, "--prepare-only"))
    assert result.exit_code == 0, result.output
    assert events == [
        (
            "prepare",
            {
                "start": datetime(2020, 1, 1, tzinfo=UTC),
                "end": datetime(2020, 2, 1, tzinfo=UTC),
                "limit": 24,
            },
        )
    ]
    assert json.loads(result.stdout)["campaign_id"] == "campaign-a"


@pytest.mark.parametrize(
    "extra, expected",
    [
        (["--start", "2020-01-01"], "UTC"),
        (["--source", "gsmap"], "gsmap_standard"),
        (["--limit", "169"], "168"),
        (["--next-batch-limit", "169"], "168"),
        (["--prepare-only", "--unpause"], "prepare"),
    ],
)
def test_invalid_start_does_not_prepare(tmp_path, extra, expected):
    result = CliRunner().invoke(app, arguments(tmp_path, *extra))
    assert result.exit_code == 2, result.output
    assert expected in result.output
    assert not (tmp_path / "dataset").exists()


def test_trigger_and_unpause_happen_after_control(monkeypatch, tmp_path):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    events = []
    install_runtime(monkeypatch, tmp_path, events)

    def command(args):
        events.append(("airflow", list(args)))
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    monkeypatch.setattr(commands, "_run_airflow", command)
    result = CliRunner().invoke(app, arguments(tmp_path, "--unpause"))
    assert result.exit_code == 0, result.output
    assert events[0][0] == "airflow"  # Read-only safety preflight before reserving control.
    prepare_index = next(i for i, event in enumerate(events) if event[0] == "prepare")
    assert all(
        i > prepare_index
        for i, event in enumerate(events)
        if event[0] == "airflow" and event[1][:2] in (["dags", "trigger"], ["dags", "unpause"])
    )
    calls = [value for kind, value in events if kind == "airflow"]
    assert calls[0][:2] == ["dags", "list-runs"]
    assert calls[2][:2] == ["dags", "trigger"]
    assert "coverage_repair__campaign-a__000000" in calls[2]
    assert calls[-1] == ["dags", "unpause", "gsmap_standard_ingest"]
    assert not any("reset" in token for call in calls for token in call)


def test_existing_run_is_reused(monkeypatch, tmp_path):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    events = []
    install_runtime(monkeypatch, tmp_path, events)
    calls = []

    def command(args):
        calls.append(args)
        return SimpleNamespace(
            returncode=0, stdout=json.dumps([{"run_id": prepared()["trigger_run_id"]}]), stderr=""
        )

    monkeypatch.setattr(commands, "_run_airflow", command)
    result = CliRunner().invoke(app, arguments(tmp_path))
    assert result.exit_code == 0, result.output
    assert len(calls) == 2
    assert json.loads(result.stdout)["run_reused"] is True


def test_trigger_failure_leaves_prepared_campaign_for_resume(monkeypatch, tmp_path):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    events = []
    install_runtime(monkeypatch, tmp_path, events)

    replies = iter(
        [
            SimpleNamespace(returncode=0, stdout="[]", stderr=""),
            SimpleNamespace(returncode=1, stdout="", stderr="credential-must-not-leak"),
        ]
    )

    def command(args):
        return next(replies)

    monkeypatch.setattr(commands, "_run_airflow", command)
    result = CliRunner().invoke(app, arguments(tmp_path, "--unpause"))
    assert result.exit_code == 1
    assert len(events) == 1 and events[0][0] == "prepare"
    assert "campaign-a" in result.output
    assert "credential-must-not-leak" not in result.output


def test_completed_empty_campaign_never_activates_dag(monkeypatch, tmp_path):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    events = []
    result = prepared() | {"status": "completed", "conf": None, "trigger_run_id": None}
    install_runtime(monkeypatch, tmp_path, events, result=result)

    def read_only_lookup(args):
        assert args[:2] == ["dags", "list-runs"]
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    monkeypatch.setattr(commands, "_run_airflow", read_only_lookup)
    response = CliRunner().invoke(app, arguments(tmp_path, "--unpause"))
    assert response.exit_code == 0, response.output
    assert json.loads(response.stdout)["status"] == "completed"


def test_trigger_race_reuses_run_created_by_other_client(monkeypatch, tmp_path):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    events = []
    install_runtime(monkeypatch, tmp_path, events)
    replies = iter(
        [
            SimpleNamespace(returncode=0, stdout="[]", stderr=""),
            SimpleNamespace(returncode=0, stdout="[]", stderr=""),
            SimpleNamespace(returncode=1, stdout="", stderr="already exists"),
            SimpleNamespace(
                returncode=0,
                stdout=json.dumps([{"run_id": prepared()["trigger_run_id"], "state": "queued"}]),
                stderr="",
            ),
        ]
    )
    monkeypatch.setattr(commands, "_run_airflow", lambda args: next(replies))
    result = CliRunner().invoke(app, arguments(tmp_path))
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["run_reused"] is True


def test_failed_existing_run_is_not_reset_or_unpaused(monkeypatch, tmp_path):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    install_runtime(monkeypatch, tmp_path, [])
    calls = []

    def command(args):
        calls.append(args)
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps([{"run_id": prepared()["trigger_run_id"], "state": "failed"}]),
            stderr="",
        )

    monkeypatch.setattr(commands, "_run_airflow", command)
    result = CliRunner().invoke(app, arguments(tmp_path, "--unpause"))
    assert result.exit_code == 1
    assert len(calls) == 2
    assert "campaign-a" in result.output


def test_era5_defaults_to_one_object(monkeypatch, tmp_path):
    from flashflood_data.pipelines.weather_ingest import runtime

    calls = []

    def build(config, root=None, *, read_only=False):
        assert config.name == "era5_land.yaml"
        assert read_only

        def start(**kwargs):
            calls.append(kwargs)
            return prepared() | {"status": "completed", "conf": None, "trigger_run_id": None}

        return SimpleNamespace(start_repair_campaign=start)

    monkeypatch.setattr(runtime, "build_weather_runtime", build)
    response = CliRunner().invoke(
        app, arguments(tmp_path, "--source", "era5_land", "--prepare-only")
    )
    assert response.exit_code == 0, response.output
    assert calls[0]["limit"] == 1


def test_gsmap_accepts_week_batch_without_changing_default(monkeypatch, tmp_path):
    events = []
    install_runtime(monkeypatch, tmp_path, events)
    result = CliRunner().invoke(app, arguments(tmp_path, "--limit", "168", "--prepare-only"))
    assert result.exit_code == 0, result.output
    assert events[0][1]["limit"] == 168


def test_tune_next_batch_preserves_original_campaign_request_and_current_plan(
    monkeypatch, tmp_path
):
    from flashflood_data.pipelines.weather_ingest import repair_campaign

    events = []
    install_runtime(monkeypatch, tmp_path, events)

    def configure(*, limit, campaign_id):
        events.append(("tune", {"limit": limit, "campaign_id": campaign_id}))
        return {"next_object_limit": limit}

    monkeypatch.setattr(
        repair_campaign,
        "RepairCampaign",
        lambda runtime: SimpleNamespace(configure_next_batch=configure),
    )
    result = CliRunner().invoke(
        app,
        arguments(tmp_path, "--limit", "24", "--next-batch-limit", "168", "--prepare-only"),
    )
    assert result.exit_code == 0, result.output
    assert events[0][1]["limit"] == 24
    assert events[1] == ("tune", {"limit": 168, "campaign_id": "campaign-a"})
    payload = json.loads(result.stdout)
    assert payload["conf"]["object_limit"] == 24
    assert payload["next_batch_limit"] == 168


def test_completed_campaign_does_not_try_tuning_nonexistent_future_batches(monkeypatch, tmp_path):
    events = []
    install_runtime(
        monkeypatch,
        tmp_path,
        events,
        result=prepared() | {"status": "completed", "conf": None, "trigger_run_id": None},
    )
    result = CliRunner().invoke(
        app, arguments(tmp_path, "--next-batch-limit", "168", "--prepare-only")
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["status"] == "completed"


def test_unfinished_normal_run_blocks_before_control_or_unpause(monkeypatch, tmp_path):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    events = []
    install_runtime(monkeypatch, tmp_path, events)
    calls = []

    def command(args):
        calls.append(args)
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps(
                [{"run_id": "scheduled__2026-11-08T06:27:00+00:00", "state": "running"}]
            ),
            stderr="",
        )

    monkeypatch.setattr(commands, "_run_airflow", command)
    result = CliRunner().invoke(app, arguments(tmp_path, "--unpause"))
    assert result.exit_code == 1
    assert events == []
    assert len(calls) == 1 and calls[0][:2] == ["dags", "list-runs"]
    assert "scheduled__2026-11-08T06:27:00+00:00" in result.output


@pytest.mark.parametrize("state", ["running", "queued"])
def test_unrelated_campaign_run_is_not_exempt_from_unpause_guard(monkeypatch, tmp_path, state):
    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    events = []
    install_runtime(monkeypatch, tmp_path, events)
    calls = []

    def command(args):
        calls.append(args)
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps(
                [{"run_id": "coverage_repair__foreign-campaign__000000", "state": state}]
            ),
            stderr="",
        )

    monkeypatch.setattr(commands, "_run_airflow", command)
    result = CliRunner().invoke(app, arguments(tmp_path, "--unpause"))
    assert result.exit_code == 1
    assert len(events) == 1
    assert all(call[:2] == ["dags", "list-runs"] for call in calls)
    assert "coverage_repair__foreign-campaign__000000" in result.output


def test_conflicting_campaign_reports_existing_bounds_and_resume_hint(monkeypatch, tmp_path):
    from flashflood_data.pipelines.weather_ingest import runtime
    from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaignActive

    commands = importlib.import_module("flashflood_data.cli.commands.weather_repair")
    monkeypatch.setattr(
        commands, "_run_airflow", lambda args: SimpleNamespace(returncode=0, stdout="[]", stderr="")
    )
    state = {
        "campaign_id": "pilot-campaign",
        "status": "active",
        "sequence": 0,
        "start": "2020-01-01T00:00:00+00:00",
        "end": "2020-01-01T03:00:00+00:00",
        "limit": 1,
        "config_digest": "do-not-expose",
        "windows": [["private-detail"]],
    }

    def start(**kwargs):
        raise RepairCampaignActive("another campaign is active", campaign=state)

    monkeypatch.setattr(
        runtime,
        "build_weather_runtime",
        lambda *a, **k: SimpleNamespace(start_repair_campaign=start),
    )
    result = CliRunner().invoke(app, arguments(tmp_path))
    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert payload["error_code"] == "weather_campaign_active"
    assert payload["active_campaign"] == {
        key: state[key] for key in ("campaign_id", "status", "sequence", "start", "end", "limit")
    }
    assert "hint" in payload
    assert "do-not-expose" not in result.output


def test_new_worklist_strategy_is_forwarded_without_changing_legacy_default(monkeypatch, tmp_path):
    events = []
    install_runtime(monkeypatch, tmp_path, events)
    result = CliRunner().invoke(
        app, arguments(tmp_path, "--repair-strategy", "worklist-v1", "--prepare-only")
    )
    assert result.exit_code == 0, result.output
    assert events[0][1]["strategy"] == "worklist-v1"


@pytest.mark.parametrize(
    "extra",
    [
        ["--repair-strategy", "unknown"],
        ["--source", "era5_land", "--repair-strategy", "worklist-v1"],
        ["--source", "ifs", "--migrate-to-worklist"],
        ["--repair-strategy", "worklist-v1", "--migrate-to-worklist"],
    ],
)
def test_invalid_worklist_options_do_not_prepare(tmp_path, extra):
    result = CliRunner().invoke(app, arguments(tmp_path, *extra, "--prepare-only"))
    assert result.exit_code == 2, result.output
    assert not (tmp_path / "dataset").exists()


def test_migration_requested_for_exact_prepared_campaign(monkeypatch, tmp_path):
    from flashflood_data.pipelines.weather_ingest import repair_campaign

    events = []
    install_runtime(monkeypatch, tmp_path, events)

    def request(*, campaign_id):
        events.append(("migration", campaign_id))
        return {"migration_pending": True}

    monkeypatch.setattr(
        repair_campaign,
        "RepairCampaign",
        lambda runtime: SimpleNamespace(request_worklist_migration=request),
    )
    result = CliRunner().invoke(app, arguments(tmp_path, "--migrate-to-worklist", "--prepare-only"))
    assert result.exit_code == 0, result.output
    assert events[1] == ("migration", "campaign-a")
    assert json.loads(result.stdout)["migration_pending"] is True


def test_completed_campaign_has_no_pending_migration(monkeypatch, tmp_path):
    events = []
    install_runtime(
        monkeypatch,
        tmp_path,
        events,
        result=prepared()
        | {
            "status": "completed",
            "conf": None,
            "trigger_run_id": None,
        },
    )
    result = CliRunner().invoke(app, arguments(tmp_path, "--migrate-to-worklist", "--prepare-only"))
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["status"] == "completed"
