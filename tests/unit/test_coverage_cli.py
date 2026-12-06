"""CLI routing and artifact safety for the AOI/Weather repair workflow."""

from __future__ import annotations

import importlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace

from typer.testing import CliRunner

from flashflood_data.cli import app

CLI = importlib.import_module("flashflood_data.cli.app")


def test_aoi_audit_writes_requested_report_without_building(monkeypatch, tmp_path):
    report = {"status": "coverage_gap", "uncovered_area_m2": 10.0}
    roots = []

    def audit(root):
        roots.append(root)
        return report

    monkeypatch.setattr(CLI, "_audit_aoi_report", audit, raising=False)
    target = tmp_path / "reports" / "baseline.json"
    result = CliRunner().invoke(app, [
        "audit-aoi-coverage", "--root", str(tmp_path), "--output", str(target),
    ])
    assert result.exit_code == 0, result.output
    assert json.loads(target.read_text()) == report
    assert json.loads(result.stdout) == report
    assert roots == [tmp_path]
    assert not (tmp_path / "dataset").exists()


def test_aoi_audit_does_not_overwrite_baseline(monkeypatch, tmp_path):
    monkeypatch.setattr(CLI, "_audit_aoi_report", lambda root: {"status": "new"}, raising=False)
    target = tmp_path / "baseline.json"
    target.write_text('{"status":"old"}\n')
    result = CliRunner().invoke(app, ["audit-aoi-coverage", "--output", str(target)])
    assert result.exit_code != 0
    assert json.loads(target.read_text()) == {"status": "old"}


def test_weather_repair_requires_explicit_source_and_utc_bounds():
    result = CliRunner().invoke(app, [
        "plan-weather-coverage-repair", "--source", "gsmap_standard",
        "--start", "2020-01-01", "--end", "2020-01-02", "--limit", "24",
        "--output", "/tmp/should-not-create-weather-plan.json",
    ])
    assert result.exit_code == 2
    assert "UTC" in result.output


def test_weather_repair_rejects_ambiguous_gsmap_source(tmp_path):
    result = CliRunner().invoke(app, [
        "plan-weather-coverage-repair", "--source", "gsmap",
        "--start", "2020-01-01T00:00:00Z", "--end", "2020-01-02T00:00:00Z",
        "--limit", "24", "--output", str(tmp_path / "plan.json"),
    ])
    assert result.exit_code == 2
    assert "gsmap_standard" in result.output
    assert not (tmp_path / "plan.json").exists()


def test_coverage_commands_have_help():
    for command in ("audit-aoi-coverage", "plan-weather-coverage-repair"):
        result = CliRunner().invoke(app, [command, "--help"])
        assert result.exit_code == 0, result.output
        assert "--root" in result.stdout


def test_weather_plan_uses_read_only_runtime_and_writes_verified_artifact(monkeypatch, tmp_path):
    from flashflood_data.pipelines.weather_ingest import runtime as weather_runtime
    from flashflood_data.pipelines.weather_ingest.coverage_repair import (
        read_repair_plan,
        repair_plan_document,
    )
    from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration

    definition = GridDefinition.create(
        source_id="gsmap", resolution_x=1.0, resolution_y=1.0,
        north=1.0, west=0.0, width=2, height=1,
    )
    grid = GridRegistration(definition.source_grid_version, "scope", {"row=0,col=0": 0}, definition)
    document = repair_plan_document((), grid, source_id="gsmap")
    calls = []

    def report(**kwargs):
        calls.append(kwargs)
        return document

    def build(config_path, root=None, *, read_only=False):
        assert read_only is True
        assert config_path == tmp_path / "config/pipelines/weather/gsmap_standard.yaml"
        assert root == tmp_path
        return SimpleNamespace(coverage_repair_report=report)

    monkeypatch.setattr(weather_runtime, "build_weather_runtime", build)
    output = tmp_path / "plan.json"
    result = CliRunner().invoke(app, [
        "plan-weather-coverage-repair", "--root", str(tmp_path),
        "--source", "gsmap_standard", "--start", "2020-01-01T00:00:00Z",
        "--end", "2020-01-02T00:00:00Z", "--limit", "24", "--output", str(output),
    ])
    assert result.exit_code == 0, result.output
    assert read_repair_plan(output) == document
    assert calls == [{"start": datetime(2020, 1, 1, tzinfo=UTC),
                      "end": datetime(2020, 1, 2, tzinfo=UTC), "limit": 24}]
    assert not (tmp_path / "dataset").exists()
