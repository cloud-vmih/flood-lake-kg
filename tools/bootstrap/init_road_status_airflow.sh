#!/bin/sh
# Service account restricted to publishing verified road status evidence.
set -eu
if [ -z "${ROAD_STATUS_AIRFLOW_PASSWORD:-}" ]; then
    exit 0
fi
user=dashboard_road_publisher
role=DashboardRoadPublisher
if airflow users list --output json | python -c 'import json, sys; sys.exit(not any(u["username"] == sys.argv[1] and sys.argv[2] in u["roles"] for u in json.load(sys.stdin)))' "$user" "$role"; then
    exit 0
fi
airflow roles create "$role"
airflow roles add-perms "$role" -a can_read can_edit -r DAG:road_status_ingest
airflow roles add-perms "$role" -a can_read can_create -r "DAG Runs"
airflow users create --username "$user" --firstname Dashboard --lastname "Road Publisher" \
    --password "$ROAD_STATUS_AIRFLOW_PASSWORD" --role "$role" --email dashboard-road@localhost
