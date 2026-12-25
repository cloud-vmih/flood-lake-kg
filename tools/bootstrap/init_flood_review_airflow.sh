#!/bin/sh
# Airflow FAB identity for review-only publication via the dashboard.
set -eu
if [ -z "${FLOOD_REVIEW_AIRFLOW_PASSWORD:-}" ]; then
    exit 0
fi
user=flood_review_publisher
role=FloodReviewPublisher
python - "$role" <<'PY'
import sys

from airflow.providers.fab.auth_manager.cli_commands.utils import get_application_builder

with get_application_builder() as appbuilder:
    manager = appbuilder.sm
    role = manager.add_role(sys.argv[1])
    for resource, actions in (
        ("DAG:flood_news_collection", ("can_read", "can_edit")),
        ("DAG Runs", ("can_read", "can_create")),
        ("Task Instances", ("can_read",)),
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
airflow users create --username "$user" --firstname Flood --lastname Review \
    --password "$FLOOD_REVIEW_AIRFLOW_PASSWORD" --role "$role" --email flood-review@localhost
