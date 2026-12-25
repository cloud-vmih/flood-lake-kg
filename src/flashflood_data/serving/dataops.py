"""Read-only operational checks and audit history for the internal dashboard."""

import asyncio
from datetime import UTC, datetime
from enum import IntEnum
from typing import Annotated, Literal

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi import Query as Param
from neo4j import Query
from neo4j.exceptions import DriverError, Neo4jError
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool

from flashflood_data.serving.dataops_airflow import airflow_health, airflow_run, airflow_runs
from flashflood_data.serving.dataops_lineage import lineage_report
from flashflood_data.serving.dataops_quality import quality_report
from flashflood_data.serving.impact.api import Identifier, Repository
from flashflood_data.serving.replay.api import list_replays
from flashflood_data.serving.trino import ServingUnavailable, TrinoTableMissing, sql_text

router = APIRouter(prefix="/api/v1/dataops")

# Fixed audit names keep the monitoring contract independent of Airflow scheduling.
_JOBS = (
    ("weather_bronze:gsmap", "weather", "Nạp mưa GSMaP"),
    ("weather_bronze:era5_land", "weather", "Nạp ERA5-Land"),
    ("weather_bronze:ifs_openmeteo", "weather", "Nạp dự báo IFS"),
    ("weather_bronze:gfs_surface", "weather", "Nạp GFS"),
    ("weather_bronze:pdir_now", "weather", "Nạp PDIR-Now"),
    ("tomorrow_forecast_archive", "weather", "Lưu dự báo Tomorrow.io"),
    ("silver_weather_incremental", "weather", "Chuẩn hóa thời tiết theo lưu vực"),
    ("flood_news_to_bronze", "events", "Nạp bài báo lũ"),
    ("flood_event_mentions", "events", "Trích xuất bằng chứng lũ"),
    ("silver_flood_events", "events", "Tổng hợp sự kiện lũ"),
    ("gold_basin_flood_assessment", "assessment", "Đánh giá theo lưu vực"),
    ("gold_impact_and_publish", "assessment", "Tác động và công bố release"),
    ("gold_forecast_rainfall_outlook", "assessment", "Lưu dự phóng mưa"),
    ("gold_flood_replay", "replay", "Công bố Historical Replay"),
    ("kg_graph_sync", "replay", "Đồng bộ KG"),
)
_HEALTH = (httpx.HTTPError, KeyError, TypeError, ValueError)


def state(status, **details):
    return {"status": status, **details}


def pipeline_audit(repository):
    jobs = ", ".join(sql_text(name) for name, _, _ in _JOBS)
    try:
        rows = repository.trino.query(
            f"""
            WITH recent AS (
              SELECT job_name, status, started_at, finished_at, published_at, output_row_count,
                row_number() OVER (
                  PARTITION BY job_name ORDER BY started_at DESC, pipeline_run_id DESC
                ) AS latest,
                max(CASE WHEN status IN ('succeeded', 'succeeded_with_warning') THEN finished_at END)
                  OVER (PARTITION BY job_name) AS last_success_at
              FROM lakehouse.meta.pipeline_runs
              WHERE job_name IN ({jobs})
            )
            SELECT job_name, status, output_row_count,
              to_iso8601(started_at) AS started_at, to_iso8601(finished_at) AS finished_at,
              to_iso8601(published_at) AS published_at, to_iso8601(last_success_at) AS last_success_at
            FROM recent WHERE latest = 1
            """,
            max_rows=len(_JOBS),
        )
    except TrinoTableMissing:
        return state("NO_DATA"), []
    except ServingUnavailable:
        return state("UNAVAILABLE"), []
    latest = {row["job_name"]: row for row in rows}
    return state("OK" if rows else "NO_DATA"), [
        dict(latest.get(name, {"job_name": name, "status": "no_data"}), group=group, label=label)
        for name, group, label in _JOBS
    ]


async def redis_health(cache):
    if cache is None:
        return state("NOT_CONFIGURED", id="redis")
    try:
        healthy = await cache.ping()
    except (OSError, RedisError):
        healthy = False
    return state("OK" if healthy else "UNAVAILABLE", id="redis")


def routing_health(client):
    try:
        response = client.get("/health", timeout=3).raise_for_status()
        healthy = response.json()["status"] == "OK"
    except _HEALTH:
        healthy = False
    return state("OK" if healthy else "UNAVAILABLE", id="routing")


def graph_health(driver, scope):
    if driver is None:
        return state("NOT_CONFIGURED", id="neo4j")
    try:
        records, _, _ = driver.execute_query(
            Query(
                """
                MATCH (g:KG_GRAPH_VERSION {scope_id: $scope, status: 'READY'})
                RETURN count(g) AS versions
                """,
                timeout=3,
            ),
            scope=scope,
            routing_="r",
        )
        versions = int(records[0]["versions"])
    except (DriverError, Neo4jError, OSError, IndexError, KeyError, TypeError, ValueError):
        return state("UNAVAILABLE", id="neo4j")
    return state("OK" if versions else "NO_DATA", id="neo4j", ready_versions=versions)


def live_publication(repository, scope, product, now):
    try:
        release = repository.latest(scope, "operational", product)
    except TrinoTableMissing:
        release = None
    except (ServingUnavailable, ValueError):
        return state("UNAVAILABLE", id=product)
    if not release:
        return state("NO_DATA", id=product)
    return state(
        release.status_at(now),
        id=product,
        published_at=release.published_at,
        target_time=max(release.target_times),
        record_id=release.release_id,
        graph_version=release.graph_version,
    )


def replay_publication(repository, scope):
    try:
        runs = list_replays(repository, scope)["runs"]
    except ServingUnavailable:
        return state("UNAVAILABLE", id="REPLAY")
    if not runs:
        return state("NO_DATA", id="REPLAY")
    latest = runs[0]
    return state(
        "READY",
        id="REPLAY",
        record_id=latest["replay_run_id"],
        published_at=latest["published_at"],
        target_time=latest["timeline_start"],
    )


@router.get("")
async def dataops(request: Request, repository: Repository, scope_id: Identifier):
    now = datetime.now(UTC)
    dependencies = request.app.state
    audit, airflow, redis, routing, graph, current, projected, replay = await asyncio.gather(
        run_in_threadpool(pipeline_audit, repository),
        airflow_health(),
        redis_health(dependencies.grid_redis),
        run_in_threadpool(routing_health, dependencies.routing),
        run_in_threadpool(graph_health, dependencies.kg_driver, scope_id),
        run_in_threadpool(live_publication, repository, scope_id, "CURRENT", now),
        run_in_threadpool(live_publication, repository, scope_id, "PROJECTED", now),
        run_in_threadpool(replay_publication, repository, scope_id),
    )
    audit_state, pipelines = audit
    return {
        "checked_at": now,
        "scope_id": scope_id,
        "dependencies": [dict(audit_state, id="trino"), *airflow, redis, routing, graph],
        "audit_status": audit_state["status"],
        "pipelines": pipelines,
        "publications": [current, projected, replay],
    }


# Operational audit tables do not carry a tenant key. Only the stack's scope may query them.
def _audit_scope(request, scope_id):
    if scope_id != request.app.state.access.public_scope:
        raise HTTPException(403, "Audit chỉ có trong địa bàn của stack này.")


class QualityWindow(IntEnum):
    WEEK = 7
    MONTH = 30


PageOffset = Annotated[int, Param(ge=0, le=5000)]
AuditFilter = Annotated[str | None, Param(min_length=1, max_length=256)]
PipelineGroup = Literal["weather", "events", "assessment", "replay"]
LineageKind = Literal["release", "replay", "event", "snapshot"]
TableName = Annotated[str | None, Param(pattern=r"^[A-Za-z_][A-Za-z0-9_]*(?:[.][A-Za-z_][A-Za-z0-9_]*){1,2}$",
                                        max_length=256)]


@router.get("/runs")
async def runs(
    request: Request, scope_id: Identifier, group: PipelineGroup | None = None,
    hours: Annotated[int, Param(ge=1, le=168)] = 24, offset: PageOffset = 0,
):
    _audit_scope(request, scope_id)
    return await airflow_runs(group, hours, offset)


@router.get("/run")
async def run_details(
    request: Request, scope_id: Identifier, dag_id: Identifier,
    run_id: Annotated[str, Param(min_length=1, max_length=250)], offset: PageOffset = 0,
):
    _audit_scope(request, scope_id)
    return await airflow_run(dag_id, run_id, offset)


@router.get("/quality")
def quality(
    request: Request, repository: Repository, scope_id: Identifier, days: QualityWindow = QualityWindow.WEEK,
    dataset: AuditFilter = None, source: AuditFilter = None, pipeline: AuditFilter = None, offset: PageOffset = 0,
):
    _audit_scope(request, scope_id)
    return quality_report(repository.trino, days=days, dataset=dataset, source=source, pipeline=pipeline, offset=offset)


@router.get("/lineage")
def lineage(
    request: Request, repository: Repository, scope_id: Identifier, kind: LineageKind,
    id: Identifier | None = None, table: TableName = None,
    snapshot: Annotated[int | None, Param(gt=0, le=2**63 - 1)] = None, offset: PageOffset = 0,
):
    _audit_scope(request, scope_id)
    if kind == "snapshot":
        valid = id is None and table is not None and snapshot is not None
    else:
        valid = id is not None and table is None and snapshot is None
    if not valid:
        raise HTTPException(422, "Cần mã công bố, mã sự kiện hoặc cặp bảng và snapshot.")
    return lineage_report(repository, scope=scope_id, kind=kind, identifier=id,
                          table=table, snapshot=snapshot, offset=offset)
