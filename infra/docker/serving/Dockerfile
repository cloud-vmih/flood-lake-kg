FROM python:3.11-slim

WORKDIR /opt/dashboard
COPY requirements/dashboard.txt /tmp/dashboard-requirements.txt
RUN pip install --no-cache-dir -r /tmp/dashboard-requirements.txt
COPY src/flashflood_data/serving/ /opt/dashboard/flashflood_data/serving/
COPY src/flashflood_data/shared/replay_contract.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/release_routing.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/shared/basin_scope.py /opt/dashboard/flashflood_data/shared/
COPY src/flashflood_data/live/grid_cache.py /opt/dashboard/flashflood_data/live/

CMD ["python", "-m", "uvicorn", "flashflood_data.serving.app:app", "--host", "0.0.0.0", "--port", "8080"]
