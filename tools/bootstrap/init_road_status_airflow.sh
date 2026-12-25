#!/bin/sh
# Service account restricted to publishing verified road status evidence.
set -eu
if [ -z "${ROAD_STATUS_AIRFLOW_PASSWORD:-}" ]; then
    exit 0
fi
user=dashboard_road_publisher
role=DashboardRoadPublisher
python - "$role" <<'PY'
import sys

from airflow.providers.fab.auth_manager.cli_commands.utils import get_application_builder

with get_application_builder() as appbuilder:
    manager = appbuilder.sm
    role = manager.add_role(sys.argv[1])
    for resource, actions in (
        ("DAG:road_status_ingest", ("can_read", "can_edit")),
        ("DAG Runs", ("can_read", "can_create")),
    ):
        for action in actions:
            permission = manager.create_permission(action, resource)
            if permission is None:
                raise RuntimeError(f"Airflow could not initialize {action} for {resource}")
            manager.add_permission_to_role(role, permission)
PY
if airflow users list --output json | python -c 'import json, sys; sys.exit(not any(u["username"] == sys.argv[1] and sys.argv[2] in u["roles"] for u in json.load(sys.stdin)))' "$user" "$role"; then
    exit 0
fi
airflow users create --username "$user" --firstname Dashboard --lastname "Road Publisher" \
    --password "$ROAD_STATUS_AIRFLOW_PASSWORD" --role "$role" --email dashboard-road@localhost
