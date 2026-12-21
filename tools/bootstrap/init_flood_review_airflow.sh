#!/bin/sh
# Airflow FAB identity for review-only publication via the dashboard.
set -eu
if [ -z "${FLOOD_REVIEW_AIRFLOW_PASSWORD:-}" ]; then
    exit 0
fi
user=flood_review_publisher
role=FloodReviewPublisher
if airflow users list --output json | python -c 'import json, sys; sys.exit(not any(u["username"] == sys.argv[1] and sys.argv[2] in u["roles"] for u in json.load(sys.stdin)))' "$user" "$role"; then
    exit 0
fi
airflow roles create "$role"
airflow roles add-perms "$role" -a can_read can_edit -r DAG:flood_news_collection
airflow roles add-perms "$role" -a can_read can_create -r "DAG Runs"
airflow users create --username "$user" --firstname Flood --lastname Review \
    --password "$FLOOD_REVIEW_AIRFLOW_PASSWORD" --role "$role" --email flood-review@localhost
