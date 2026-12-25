#!/bin/sh
set -eu

[ -n "${DASHBOARD_AIRFLOW_PASSWORD:-}" ] || exit 0

reader=dashboard_dataops_reader
role=DashboardDataOpsReader
python - "$role" <<'PY'
import sys

from airflow.providers.fab.auth_manager.cli_commands.utils import get_application_builder
from flashflood_data.serving.dataops_airflow import DAGS

# Seed DAG resources at database initialization, before the DAG processor first parses them.
with get_application_builder() as appbuilder:
    manager = appbuilder.sm
    role = manager.add_role(sys.argv[1])
    for resource in ("DAG Runs", "Task Instances", *(f"DAG:{dag}" for dag in DAGS)):
        permission = manager.create_permission("can_read", resource)
        if permission is None:
            raise RuntimeError(f"Airflow could not initialize read access to {resource}")
        manager.add_permission_to_role(role, permission)
PY

if ! airflow users list --output json | python -c 'import json, sys; sys.exit(not any(u["username"] == sys.argv[1] and sys.argv[2] in u["roles"] for u in json.load(sys.stdin)))' "$reader" "$role"; then
    airflow users create --username "$reader" --firstname Dashboard --lastname "DataOps Reader" \
        --password "$DASHBOARD_AIRFLOW_PASSWORD" --role "$role" --email dashboard-dataops@localhost
fi
