import subprocess
from pathlib import Path


def test_makefile_exposes_reproducible_pipeline_commands() -> None:
    makefile = Path("Makefile").read_text(encoding="utf-8")

    assert "$(PYTHON) -m venv .venv" in makefile
    assert "$(VENV_PYTHON) -m pip install -r requirements.lock" in makefile
    assert "$(VENV_PYTHON) -m pytest -q" in makefile
    assert "-r requirements/test.txt" in makefile
    assert ".venv/bin/ruff check src tests" in makefile
    assert ".venv/bin/flashflood-data build-aoi --root . --json-summary" in makefile
    assert "run-static" not in makefile
    assert "--resolve-only" not in makefile


def test_makefile_bootstrap_is_machine_independent() -> None:
    makefile = Path("Makefile").read_text(encoding="utf-8")

    assert "PYTHON ?= python3.11" in makefile
    assert "VENV_PYTHON := .venv/bin/python" in makefile
    assert "/home/cloud/" not in makefile
    assert "doctor:" in makefile
    assert "bootstrap:" in makefile
    assert "tools/bootstrap/check_prerequisites.sh" in makefile
    assert "$(MAKE) setup" in makefile
    assert "$(MAKE) lakehouse-python-setup" in makefile
    assert "$(MAKE) lakehouse-build" in makefile
    assert "$(MAKE) lakehouse-up" in makefile
    assert "$(MAKE) lakehouse-smoke" in makefile
    assert "$(MAKE) lakehouse-python-smoke" in makefile


def test_readme_documents_linux_and_wsl_bootstrap() -> None:
    readme = Path("README.md").read_text(encoding="utf-8")

    assert "make bootstrap" in readme
    assert "Windows + WSL2" in readme
    assert "make setup PYTHON=" in readme
    assert "không đặt repository dưới `/mnt/c/`" in readme


def test_readme_documents_national_hydro_subset_and_explicit_reset() -> None:
    readme = Path("README.md").read_text(encoding="utf-8")

    assert "vietnam_hydrological_aoi.geoparquet" in readme
    assert "hydrobasins_l12_vietnam_h1.zip" in readme
    assert "hydrorivers_vietnam_h1.zip" in readme
    assert "docker compose down -v --remove-orphans" in readme
    assert "make lakehouse-aoi" in readme


def test_all_down_matches_all_up_profiles_without_removing_data() -> None:
    import re

    def command(target):
        return subprocess.check_output(["make", "--dry-run", target], text=True)

    down = command("lakehouse-all-down")
    up = command("lakehouse-all-up")
    assert set(re.findall(r"--profile (\S+)", down)) == set(re.findall(r"--profile (\S+)", up))
    assert " down" in down
    assert "down -v" not in down
    assert "--rmi" not in down


def test_simulation_checks_the_service_before_dashboard_authorization() -> None:
    command = subprocess.check_output(["make", "--dry-run", "simulation-up"], text=True)
    assert "kafka redis simulation-api simulation-worker" in command
    assert "exec -T simulation-api" in command
    assert "http://127.0.0.1:8080/api/v1/simulations/capabilities" in command
