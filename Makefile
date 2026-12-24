.PHONY: doctor bootstrap setup test lint lakehouse-aoi lakehouse-python-setup lakehouse-build lakehouse-airflow-build lakehouse-python-smoke lakehouse-source-landing-smoke lakehouse-meta-bronze-smoke lakehouse-dq-smoke lakehouse-init lakehouse-up lakehouse-all-up lakehouse-all-down lakehouse-status lakehouse-smoke lakehouse-down query-up query-status query-smoke query-down query-ui-up query-ui-status query-ui-down spark-build spark-up spark-status spark-down spark-smoke dq-audit-plan
MAKEFLAGS += --no-print-directory
PYTHON ?= python3.11
VENV_PYTHON := .venv/bin/python


doctor:
	PYTHON="$(PYTHON)" tools/bootstrap/check_prerequisites.sh


bootstrap:
	$(MAKE) doctor
	$(MAKE) setup
	$(MAKE) lakehouse-python-setup
	$(MAKE) lakehouse-build
	$(MAKE) lakehouse-up
	$(MAKE) lakehouse-smoke
	$(MAKE) lakehouse-python-smoke


setup:
	$(PYTHON) -c 'import sys; assert sys.version_info[:2] == (3, 11), f"Python 3.11 required, got {sys.version.split()[0]}"'
	$(PYTHON) -m venv .venv
	$(VENV_PYTHON) -m pip install -r requirements.lock -r requirements/test.txt

test:
	env -u MAKEFLAGS -u MAKELEVEL $(VENV_PYTHON) -m pytest -q


lint:
	.venv/bin/ruff check src tests

lakehouse-aoi:
	.venv/bin/flashflood-data build-aoi --root . --json-summary


.PHONY: lakehouse-routing-aoi
lakehouse-routing-aoi:
	.venv/bin/flashflood-data build-routing-aoi --root .


lakehouse-python-setup:
	tools/bootstrap/setup_python_runtime.sh

lakehouse-build: lakehouse-init
	docker compose build minio airflow-api-server polaris-bootstrap


lakehouse-airflow-build: lakehouse-init
	docker compose build airflow-api-server

lakehouse-init:
	tools/bootstrap/init_lakehouse_env.sh
	docker compose config --quiet

lakehouse-up: lakehouse-init
	tools/bootstrap/check_docker_access.sh
	docker compose build minio airflow-api-server
	docker compose up -d --wait postgres minio polaris airflow-api-server airflow-scheduler airflow-dag-processor
	docker compose run --no-deps --rm polaris-bootstrap

lakehouse-all-up: lakehouse-init
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query --profile query-ui --profile spark --profile kg up -d --wait postgres minio polaris airflow-api-server airflow-scheduler airflow-dag-processor trino spark-master spark-worker spark-submit-gateway neo4j gold-impact-worker
	docker compose --profile query --profile query-ui up -d --no-deps --force-recreate --wait cloudbeaver
	docker compose run --no-deps --rm polaris-bootstrap

.PHONY: stack-up dashboard-up simulation-up
stack-up: lakehouse-init
	tools/bootstrap/check_docker_access.sh
	docker compose up -d --wait postgres minio polaris
	docker compose run --no-deps --rm polaris-bootstrap
	@services="$$(docker compose --profile '*' config --services)" && \
	services="$$(printf '%s\n' "$$services" | awk '$$0 != "spark-submit" && $$0 != "polaris-bootstrap"')" && \
	test -n "$$services" && \
	LIVE_SIMULATION_ENABLED=true docker compose --profile '*' up -d --wait $$services

dashboard-up: lakehouse-init
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query --profile kg --profile live up -d --wait \
		neo4j redis dashboard-routing dashboard-api dashboard-web
	@printf '%s\n' 'http://127.0.0.1:8097/'

simulation-up: lakehouse-init
	tools/bootstrap/check_docker_access.sh
	docker compose --profile '*' up -d --wait \
		trino neo4j kafka redis simulation-api simulation-worker dashboard-routing dashboard-api dashboard-web \
		airflow-api-server airflow-scheduler airflow-dag-processor gold-impact-worker simulation-dispatch
	@docker compose --profile '*' exec -T simulation-api python -c 'import json,sys,urllib.request; flags=json.load(urllib.request.urlopen("http://127.0.0.1:8080/api/v1/simulations/capabilities", timeout=10)); flags.get("enabled") or sys.exit("Simulation unavailable. Check LIVE_SIMULATION_ENABLED and simulation-api."); print("http://127.0.0.1:8097/?mode=simulation", "Gold:", flags.get("gold_enabled"))'

lakehouse-status:
	tools/bootstrap/check_docker_access.sh
	docker compose ps

lakehouse-smoke:
	tools/bootstrap/check_docker_access.sh
	tools/smoke/lakehouse.sh

lakehouse-python-smoke:
	tools/bootstrap/check_docker_access.sh
	tools/smoke/python_runtime.sh

lakehouse-source-landing-smoke:
	tools/bootstrap/check_docker_access.sh
	tools/smoke/source_landing.sh

lakehouse-meta-bronze-smoke:
	tools/bootstrap/check_docker_access.sh
	tools/smoke/meta_bronze.sh

lakehouse-dq-smoke:
	tools/bootstrap/check_docker_access.sh
	tools/smoke/dq_quarantine.sh


lakehouse-down:
	tools/bootstrap/check_docker_access.sh
	docker compose down

lakehouse-all-down:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query --profile query-ui --profile spark --profile kg down

.PHONY: lakehouse-kg-up
lakehouse-kg-up: lakehouse-init
	tools/bootstrap/check_docker_access.sh
	docker compose --profile kg up -d --wait neo4j gold-impact-worker

query-up: lakehouse-up
	docker compose --profile query up -d --wait trino

query-status:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query ps trino

query-smoke:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query exec -T -e 'JAVA_TOOL_OPTIONS=-Xms16m -Xmx96m' trino trino --catalog lakehouse --execute 'SHOW TABLES FROM lakehouse.meta'
	docker compose --profile query exec -T -e 'JAVA_TOOL_OPTIONS=-Xms16m -Xmx96m' trino trino --catalog lakehouse --execute 'SELECT object_id FROM lakehouse.meta.source_objects LIMIT 1'

query-down:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query stop trino
	docker compose --profile query rm -f trino

query-ui-up: lakehouse-init
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query up -d --wait trino
	docker compose --profile query --profile query-ui up -d --no-deps --force-recreate --wait cloudbeaver

query-ui-status:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query --profile query-ui ps trino cloudbeaver

query-ui-down:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile query --profile query-ui stop cloudbeaver

spark-build: lakehouse-init
	docker compose --profile spark build spark-master

spark-up: lakehouse-up
	tools/bootstrap/check_docker_access.sh
	docker compose --profile spark up -d --wait spark-master spark-worker spark-submit-gateway

spark-status:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile spark ps spark-master spark-worker spark-submit-gateway

spark-smoke: spark-up
	tools/bootstrap/check_docker_access.sh
	tools/smoke/spark_iceberg.sh

spark-down:
	tools/bootstrap/check_docker_access.sh
	docker compose --profile spark stop spark-submit-gateway spark-worker spark-master
	docker compose --profile spark rm -f spark-submit-gateway spark-worker spark-master

dq-audit-plan:
	test -n "$(DATASET)" || (echo "DATASET is required, for example DATASET=bronze.weather_raster_slice" >&2; exit 2)
	docker compose exec -T airflow-scheduler python -m flashflood_data.pipelines.quality_migration.runtime --dataset "$(DATASET)" --mode audit --object-limit "$(or $(LIMIT),100)"
