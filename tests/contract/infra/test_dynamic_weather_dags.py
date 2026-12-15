import ast
from pathlib import Path

ROOT = Path(__file__).parents[3]
DAGS = {
    "gsmap_now_ingest.py": ("gsmap_now_ingest", "gsmap_now.yaml"),
    "gsmap_standard_ingest.py": ("gsmap_standard_ingest", "gsmap_standard.yaml"),
    "era5_land_ingest.py": ("era5_land_ingest", "era5_land.yaml"),
    "ifs_ingest.py": ("ifs_ingest", "ifs.yaml"),
    "pdir_now_ingest.py": ("pdir_now_ingest", "pdir_now.yaml"),
    "gfs_surface_ingest.py": ("gfs_surface_ingest", "gfs_surface.yaml"),
}


def test_each_dynamic_source_has_one_thin_restart_safe_dag() -> None:
    for filename, (dag_id, config_name) in DAGS.items():
        source = (ROOT / "airflow/dags" / filename).read_text(encoding="utf-8")
        ast.parse(source)
        assert dag_id in source
        assert config_name in source
        assert "build_project_weather_dag" in source
        assert "static_source" not in source


def test_shared_factory_exposes_landing_raw_and_bronze_boundaries() -> None:
    source = (ROOT / "src/flashflood_data/pipelines/weather_ingest/airflow.py").read_text(
        encoding="utf-8"
    )
    tree = ast.parse(source)
    for task_name in (
        "load_cursor",
        "determine_available_end",
        "plan_expected_windows",
        "extract_missing_batches",
        "ensure_source_grid",
        "fetch_missing_or_revised",
        "commit_fetch_attempts",
        "scope_fetched_payload",
        "register_raw_and_meta",
        "verify_contiguous_coverage",
        "advance_cursor",
        "discover_unparsed_batches",
        "parse_bronze",
        "finalize_weather_run",
        "expire_transient_raw",
        "cleanup_weather_staging",
    ):
        assert task_name in source
    assert "landing_raw" in source
    assert "bronze" in source
    assert "catchup=False" in source
    assert "max_active_runs=1" in source
    assert "is_paused_upon_creation=True" in source
    assert ".expand(" in source
    assert "bronze_task_batch_size" in source
    assert '.expand(planned_document=plan["missing"])' not in source
    assert (
        '@task(retries=0, trigger_rule="none_failed_min_one_success")\n    def verify_contiguous_coverage'
        in source
    )
    assert "outlets=[WEATHER_BRONZE_ASSET]" in source
    assert "weather_bronze_updated" in source
    assert "outlets=" in source
    assert 'pool="weather_fetch"' in source
    assert 'pool="weather_raw_writer"' in source
    assert 'trigger_rule="all_done"' in source
    assert "finalize_weather_run(bronze_result, raw_cleanup, staging_cleanup)" in source
    assert "retry_exponential_backoff=True" in source
    assert source.index("ensure_source_grid") < source.index("scope_fetched_payload")
    assert source.index("scope_fetched_payload") < source.index("register_raw_and_meta")
    assert 'trigger_rule="all_done"' in source
    imports = {
        node.module.split(".", 1)[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    }
    assert not {"xarray", "geopandas", "pyiceberg", "pyarrow"} & imports


def test_dynamic_writers_have_dedicated_serial_pools() -> None:
    compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
    assert "airflow pools set weather_raw_writer 1" in compose
    assert "airflow pools set weather_bronze_writer 1" in compose
    assert "airflow pools set source_grid_writer 1" in compose
    assert "airflow pools set weather_fetch 4" in compose


def test_cleanup_waits_for_every_mapped_raw_registration() -> None:
    source = (ROOT / "src/flashflood_data/pipelines/weather_ingest/airflow.py").read_text(
        encoding="utf-8"
    )
    tree = ast.parse(source)
    dependencies = {
        ast.unparse(node)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.BinOp)
    }

    assert "registered >> [raw_cleanup, staging_cleanup]" in dependencies


def test_repair_uses_existing_factory_and_actual_grid_writer_pool():
    source = (ROOT / "src/flashflood_data/pipelines/weather_ingest/airflow.py").read_text()
    tree = ast.parse(source)
    writer = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "register_source_grid"
    )
    assert any(
        isinstance(decorator, ast.Call)
        and any(
            keyword.arg == "pool"
            and isinstance(keyword.value, ast.Constant)
            and keyword.value.value == "source_grid_writer"
            for keyword in decorator.keywords
        )
        for decorator in writer.decorator_list
    )
    assert "repair_plan_uri" in source
    assert "object_limit" in source
    assert "coverage_repair" in source


def test_existing_grid_uses_no_writer_pool_and_population_shares_grid_writer():
    pipeline_root = ROOT / "src/flashflood_data/pipelines"
    weather = ast.parse((pipeline_root / "weather_ingest/airflow.py").read_text())
    tasks = {
        node.name: node for node in ast.walk(weather) if isinstance(node, ast.FunctionDef)
    }
    for name in ("check_source_grid", "choose_source_grid", "ensure_source_grid"):
        assert all(
            keyword.arg != "pool"
            for decorator in tasks[name].decorator_list
            if isinstance(decorator, ast.Call)
            for keyword in decorator.keywords
        )
    assert "grid = ensure_source_grid(existing_grid, registered_grid)" in ast.unparse(
        tasks["landing_raw_group"]
    )
    population = (pipeline_root / "silver_population/airflow.py").read_text()
    assert 'pool="source_grid_writer"' in population


def test_campaign_continuation_preserves_success_dependencies_and_source_identity():
    source = (ROOT / "src/flashflood_data/pipelines/weather_ingest/airflow.py").read_text()
    tree = ast.parse(source)
    functions = {node.name: node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
    for name in ("finalize_weather_run", "continue_weather_repair"):
        decorators = [ast.unparse(item) for item in functions[name].decorator_list]
        assert not any("all_done" in item or "none_failed" in item for item in decorators)
    assert "finalized = finalize_weather_run(bronze_result, raw_cleanup, staging_cleanup)" in source
    assert "continue_weather_repair(plan, finalized, weather_run_id)" in source
    assert "continuation_spec=continuation" in source
    assert "trigger_dag_id=dag_id" in source
    assert "batch_sequence" in source
    assert "auto_continue" in source
