FROM python:3.11-slim

WORKDIR /opt/dashboard
COPY requirements/dashboard.txt /tmp/dashboard-requirements.txt
RUN pip install --no-cache-dir -r /tmp/dashboard-requirements.txt
COPY src/flashflood_data/serving/ /opt/dashboard/flashflood_data/serving/
COPY src/flashflood_data/shared/replay_contract.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/assessment_windows.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/dashboard_operations.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/flood_review.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/release_routing.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/simulation_preview.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/basin_scope.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/graph_identity.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/live/grid_cache.py src/flashflood_data/live/threshold_policy.py /opt/dashboard/flashflood_data/live/
COPY src/flashflood_data/news/screening.py /opt/dashboard/flashflood_data/news/
COPY src/flashflood_data/pipelines/flood_events/document_revision.py /opt/dashboard/flashflood_data/pipelines/flood_events/
COPY src/flashflood_data/pipelines/flood_events/extractors/rules.py /opt/dashboard/flashflood_data/pipelines/flood_events/extractors/
COPY src/flashflood_data/pipelines/gold_basin_flood_assessment/config.py \
     src/flashflood_data/pipelines/gold_basin_flood_assessment/inputs.py \
     src/flashflood_data/pipelines/gold_basin_flood_assessment/models.py \
     src/flashflood_data/pipelines/gold_basin_flood_assessment/policy_a.py \
     src/flashflood_data/pipelines/gold_basin_flood_assessment/runoff.py \
     src/flashflood_data/pipelines/gold_basin_flood_assessment/scoring.py \
     src/flashflood_data/pipelines/gold_basin_flood_assessment/storm.py \
     /opt/dashboard/flashflood_data/pipelines/gold_basin_flood_assessment/
COPY src/flashflood_data/pipelines/gold_scs_cn_reference/models.py /opt/dashboard/flashflood_data/pipelines/gold_scs_cn_reference/
COPY config/pipelines/gold/live_pdir_gfs_trial.json /opt/dashboard/config/pipelines/gold/
RUN python -c 'from flashflood_data.serving.app import app; from flashflood_data.serving.flood_review import _article_dates; assert _article_dates({"content_text": "Ngày 27/7, lũ đã cuốn trôi nhà.", "published_at": "2025-07-28T00:00:00Z"}, [])'

CMD ["python", "-m", "uvicorn", "flashflood_data.serving.app:app", "--host", "0.0.0.0", "--port", "8080"]
