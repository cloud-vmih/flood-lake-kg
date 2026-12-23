FROM python:3.11-slim

COPY requirements/live-api.txt /tmp/live-api.txt
RUN pip install --no-cache-dir -r /tmp/live-api.txt

ENV PYTHONPATH=/opt/flashflood/src
WORKDIR /opt/flashflood
USER 65534:65534
CMD ["uvicorn", "flashflood_data.serving.live.api:app", "--host", "0.0.0.0", "--port", "8080"]
