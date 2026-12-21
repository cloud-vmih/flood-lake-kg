from pathlib import Path

import yaml

ROOT = Path(__file__).parents[2]
COMPOSE = ROOT / "compose.yaml"


def services() -> dict:
    return yaml.safe_load(COMPOSE.read_text())["services"]


def test_storage_services_are_pinned_private_and_persistent() -> None:
    items = services()
    assert items["postgres"]["image"] == "postgres:17.11-bookworm"
    assert items["minio"]["image"] == "flood-lakehouse-minio:RELEASE.2025-09-07T16-13-09Z"
    assert items["minio-bootstrap"]["image"] == items["minio"]["image"]
    assert items["minio"]["pull_policy"] == "never"
    assert items["minio-bootstrap"]["pull_policy"] == "never"
    assert "ports" not in items["postgres"]
    assert items["minio"]["ports"] == ["127.0.0.1:9000:9000", "127.0.0.1:9001:9001"]
    assert "${LAKEHOUSE_DATA_ROOT:-./dataset/lakehouse}/postgres:/var/lib/postgresql/data:Z" in items["postgres"]["volumes"]
    assert "${LAKEHOUSE_DATA_ROOT:-./dataset/lakehouse}/minio:/data:Z" in items["minio"]["volumes"]
    command = " ".join(items["minio-bootstrap"]["entrypoint"])
    assert "mb --ignore-existing local/raw" in command
    assert "mb --ignore-existing local/warehouse" in command
    assert "anonymous" not in command
    assert "rm " not in command


def test_minio_image_is_built_from_pinned_upstream_source() -> None:
    service = services()["minio"]
    dockerfile = ROOT / "infra/docker/minio/Dockerfile"

    assert service["build"]["dockerfile"] == "infra/docker/minio/Dockerfile"
    assert service["build"]["args"] == {
        "MINIO_VERSION": "RELEASE.2025-09-07T16-13-09Z",
        "MC_VERSION": "RELEASE.2025-08-13T08-35-41Z",
    }
    assert dockerfile.is_file()
    text = dockerfile.read_text()
    assert "github.com/minio/minio@${MINIO_VERSION}" in text
    assert "github.com/minio/mc@${MC_VERSION}" in text
    assert "quay.io/minio" not in text
    makefile = (ROOT / "Makefile").read_text()
    assert "docker compose build minio" in makefile
    assert (
        "lakehouse-up: lakehouse-init\n"
        "\ttools/bootstrap/check_docker_access.sh\n"
        "\tdocker compose build minio airflow-api-server\n"
    ) in makefile


def test_storage_services_have_health_and_memory_bounds() -> None:
    items = services()
    assert items["postgres"]["healthcheck"]
    assert items["minio"]["healthcheck"]
    assert items["postgres"]["mem_limit"] == "512m"
    assert items["minio"]["mem_limit"] == "512m"
    assert items["minio-bootstrap"]["depends_on"]["minio"]["condition"] == "service_healthy"


def test_optional_heavy_services_are_profile_gated() -> None:
    items = services()
    assert not ({"spark", "flink", "airflow-worker"} & items.keys())
    for name in ("redis", "kafka"):
        assert "live" in items[name]["profiles"]


def test_simulation_api_healthcheck_waits_for_the_http_server() -> None:
    check = services()["simulation-api"]["healthcheck"]["test"]
    assert "127.0.0.1:8080/api/v1/simulations/capabilities" in " ".join(check)


def test_polaris_is_rest_persistent_and_resource_bounded() -> None:
    items = services()
    polaris = items["polaris"]
    database_bootstrap = items["polaris-db-bootstrap"]
    assert database_bootstrap["image"] == "apache/polaris-admin-tool:1.7.0"
    assert database_bootstrap["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert polaris["image"] == "apache/polaris:1.7.0"
    assert polaris["mem_limit"] == "1g"
    assert polaris["ports"] == ["127.0.0.1:8181:8181", "127.0.0.1:8182:8182"]
    assert polaris["environment"]["POLARIS_PERSISTENCE_TYPE"] == "relational-jdbc"
    assert "jdbc:postgresql://postgres:5432/polaris" in polaris["environment"]["QUARKUS_DATASOURCE_JDBC_URL"]
    assert polaris["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert polaris["depends_on"]["polaris-db-bootstrap"]["condition"] == "service_completed_successfully"
    assert polaris["depends_on"]["minio-bootstrap"]["condition"] == "service_completed_successfully"
    assert polaris["healthcheck"]
    assert polaris["environment"]['polaris.readiness.ignore-severe-issues'] == "true"
    assert polaris["environment"]['polaris.features."DROP_WITH_PURGE_ENABLED"'] == "true"


def test_polaris_bootstrap_is_idempotent_and_private() -> None:
    text = (ROOT / "infra/services/polaris/bootstrap.sh").read_text()
    assert "flood_lakehouse" in text
    assert "s3://warehouse/" in text
    assert '"pathStyleAccess": true' in text
    assert '"endpoint": "http://minio:9000"' in text
    assert "GET" in text and "POST" in text
    assert "CATALOG_MANAGE_CONTENT" in text
    assert "/catalog-roles/catalog_admin/grants" in text
    assert "CLIENT_SECRET" not in "\n".join(line for line in text.splitlines() if line.startswith("echo"))


def test_polaris_bootstrap_does_not_install_packages_at_runtime() -> None:
    service = services()["polaris-bootstrap"]
    dockerfile = ROOT / "infra/docker/polaris-bootstrap/Dockerfile"

    assert service["image"] == "flood-lakehouse-polaris-bootstrap:8.21.0"
    assert service["build"]["dockerfile"] == "infra/docker/polaris-bootstrap/Dockerfile"
    assert service["entrypoint"] == ["/bootstrap.sh"]
    assert "apk add" not in " ".join(service["entrypoint"])
    assert dockerfile.is_file()
    assert "FROM alpine/curl:8.21.0" in dockerfile.read_text()


def test_airflow_uses_basic_v3_local_executor_topology() -> None:
    items = services()
    assert {"airflow-init", "airflow-api-server", "airflow-scheduler", "airflow-dag-processor"} <= items.keys()
    for name in ("airflow-api-server", "airflow-scheduler", "airflow-dag-processor"):
        assert items[name]["image"] == "flood-lakehouse-airflow:3.3.1-python3.11"
        assert items[name]["depends_on"]["airflow-init"]["condition"] == "service_completed_successfully"
        assert items[name]["healthcheck"]
    env = items["airflow-scheduler"]["environment"]
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
    assert env["AIRFLOW__CORE__PARALLELISM"] == "4"
    assert env["AIRFLOW__CORE__LOAD_EXAMPLES"] == "false"
    assert items["airflow-api-server"]["ports"] == ["127.0.0.1:8080:8080"]
    assert items["airflow-scheduler"]["mem_limit"] == "${AIRFLOW_SCHEDULER_MEMORY:-2g}"
    assert "entrypoint" not in items["airflow-init"]
    assert items["airflow-init"]["command"][:2] == ["bash", "-c"]


def test_airflow_mounts_code_read_only_and_state_under_dataset() -> None:
    for name in ("airflow-api-server", "airflow-scheduler", "airflow-dag-processor"):
        volumes = services()[name]["volumes"]
        assert "./airflow/dags:/opt/airflow/dags:ro,Z" in volumes
        assert "./airflow/plugins:/opt/airflow/plugins:ro,Z" in volumes
        assert "${LAKEHOUSE_DATA_ROOT:-./dataset/lakehouse}/airflow/logs:/opt/airflow/logs:Z" in volumes


def test_airflow_has_project_data_config_and_staging_mounts() -> None:
    for name in ("airflow-api-server", "airflow-scheduler", "airflow-dag-processor"):
        volumes = services()[name]["volumes"]
        assert "./src:/opt/flashflood/src:ro,z" in volumes
        assert "./dataset:/opt/flashflood/dataset:z" in volumes
        assert "./config:/opt/flashflood/config:ro,z" in volumes
        assert (
            "${LAKEHOUSE_DATA_ROOT:-./dataset/lakehouse}/staging:/opt/airflow/staging:z"
            in volumes
        )


def test_airflow_receives_landing_endpoints_credentials_and_writer_pool() -> None:
    items = services()
    env = items["airflow-scheduler"]["environment"]
    assert env["FLASHFLOOD_PROJECT_ROOT"] == "/opt/flashflood"
    assert env["FLASHFLOOD_STAGING_ROOT"] == "/opt/airflow/staging"
    assert env["MINIO_ENDPOINT"] == "http://minio:9000"
    assert "MINIO_ROOT_USER" in env and "MINIO_ROOT_PASSWORD" in env
    assert env["AWS_REGION"] == "us-east-1"
    init_command = " ".join(items["airflow-init"]["command"])
    assert "airflow pools set source_landing_writer 1" in init_command


def test_airflow_image_installs_local_application_with_existing_constraints() -> None:
    dockerfile = (ROOT / "infra/docker/airflow/Dockerfile").read_text()
    assert "COPY --chown=airflow:root pyproject.toml" in dockerfile
    assert "COPY --chown=airflow:root src/" in dockerfile
    assert "/opt/flashflood-build" in dockerfile
    assert '${HOME}/constraints.txt' in dockerfile
    for module in ("flashflood_data", "geopandas", "pyarrow", "pyiceberg", "rasterio"):
        assert module in dockerfile


def test_long_running_services_fit_memory_budget() -> None:
    items = services()
    names = {
        "postgres",
        "minio",
        "polaris",
        "airflow-api-server",
        "airflow-scheduler",
        "airflow-dag-processor",
    }

    def mib(value: str) -> int:
        value = value.split(":-", 1)[-1].removesuffix("}")
        return int(value[:-1]) * (1024 if value.endswith("g") else 1)

    assert sum(mib(items[name]["mem_limit"]) for name in names) <= 5632
