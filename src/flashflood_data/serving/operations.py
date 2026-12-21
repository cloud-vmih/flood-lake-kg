"""Scoped route scenarios and human verification of road evidence."""

import csv
import io
import os
from datetime import UTC, datetime
from hashlib import sha256
from typing import Annotated, Literal

import httpx
from fastapi import APIRouter, HTTPException, Request
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    StringConstraints,
    model_validator,
)

from flashflood_data.serving.access import check_scope
from flashflood_data.serving.impact.api import Identifier, Repository
from flashflood_data.serving.routing.dashboard import release_compare
from flashflood_data.serving.trino import sql_text
from flashflood_data.shared.dashboard_operations import (
    HASH,
    canonical,
    directory,
    put_once,
    read,
    record_id,
)
from flashflood_data.shared.release_routing import ReleaseRouteRequest

router = APIRouter(prefix="/api/v1/operations")
RecordId = Annotated[str, StringConstraints(pattern=HASH)]
_DAG = "/api/v2/dags/road_status_ingest"
_RUNS = _DAG + "/dagRuns"


class Scenario(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    title: str = Field(min_length=3, max_length=120)
    route: ReleaseRouteRequest


class RoadReport(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    release_id: Identifier
    edge_id: Identifier
    status: Literal["OPEN", "RESTRICTED", "CLOSED"]
    direction: Literal["both", "forward", "reverse"] = "both"
    valid_from: AwareDatetime
    valid_to: AwareDatetime
    evidence_url: HttpUrl
    note: str = Field(min_length=3, max_length=800)

    @model_validator(mode="after")
    def validate_period(self):
        if self.valid_to <= self.valid_from:
            raise ValueError("Thời hạn kết thúc phải sau thời điểm bắt đầu.")
        if self.evidence_url.username or self.evidence_url.password:
            raise ValueError("Liên kết bằng chứng không được chứa thông tin đăng nhập.")
        return self


class RoadDecision(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    action: Literal["approve", "reject"]
    note: str = Field(min_length=3, max_length=800)


def _actor(request: Request):
    actor = request.state.principal
    if actor is None:
        raise HTTPException(401, "Cần phiên đăng nhập để sử dụng hồ sơ tác nghiệp.")
    return actor.subject


def _timestamp() -> str:
    return datetime.now(UTC).isoformat()


def _file(kind, scope, key):
    # Filesystem scope is a hash. Only a validated record ID is used as a filename.
    return directory() / kind / record_id({"scope": scope}) / (key + ".json")


def _save(kind, scope, key, row, *, allow_existing=False):
    path = _file(kind, scope, key)
    previous = read(path)
    if previous is None:
        if put_once(path, canonical(row)):
            return row
        previous = read(path)
    if not allow_existing and {k: v for k, v in previous.items() if k != "created_at"} != {
        k: v for k, v in row.items() if k != "created_at"
    }:
        raise HTTPException(409, "Hồ sơ đã có một quyết định khác.")
    return previous


def _list(kind, scope):
    paths = _file(kind, scope, "placeholder").parent.glob("*.json")
    return sorted((row for path in paths if (row := read(path))), key=lambda row: row["created_at"], reverse=True)


def _route_summary(result):
    paths = {}
    for name in ("baseline", "risk_aware", "alternative", "detour"):
        route = result.get(name)
        if route:
            paths[name] = {key: route.get(key) for key in ("length_m", "travel_time_s", "warning_distance_m", "priority_review_distance_m")}
    return {"status": result.get("status"), "paths": paths}


@router.get("/scenarios")
def scenarios(request: Request, scope_id: Identifier):
    _actor(request)
    check_scope(request, scope_id)
    return {"items": _list("scenarios", scope_id)[:100]}


@router.get("/scenarios/{key}")
def scenario(key: RecordId, scope_id: Identifier, request: Request):
    _actor(request)
    check_scope(request, scope_id)
    item = read(_file("scenarios", scope_id, key))
    if item is None:
        raise HTTPException(404, "Không tìm thấy kịch bản trong địa bàn.")
    return item


@router.post("/scenarios")
def save_scenario(request: Request, payload: Scenario, repository: Repository):
    actor = _actor(request)
    release = repository.get(payload.route.release_id)
    release.target(payload.route.target_time)
    if release.run_mode == "simulation" or request.headers.get("X-Simulation-ID"):
        raise HTTPException(409, "Kịch bản lưu lâu dài cần một release Live hoặc Replay đã công bố.")
    scope = release.scope_id
    data = {**payload.model_dump(mode="json"), "scope_id": scope, "actor": actor,
            "graph_version": release.graph_version, "road_version": release.road_version}
    key = record_id(data)
    previous = read(_file("scenarios", scope, key))
    if previous:
        return previous
    summary = _route_summary(release_compare(request, payload.route, repository))
    if not summary["paths"]:
        raise HTTPException(409, "Cần tính được ít nhất một phương án trước khi lưu.")
    return _save("scenarios", scope, key, dict(data, id=key, created_at=_timestamp(), result=summary),
                 allow_existing=True)


def _report(key, scope):
    report = read(_file("reports", scope, key))
    if report is None:
        raise HTTPException(404, "Không tìm thấy báo cáo đường trong địa bàn.")
    return report


def _report_view(report):
    key, scope = report["id"], report["scope_id"]
    decision = read(_file("decisions", scope, key))
    publication = read(_file("publications", scope, key))
    state = publication["state"] if publication else (
        ("verified" if decision["action"] == "approve" else "rejected") if decision else "pending"
    )
    return dict(report, decision=decision, publication=publication, state=state)


@router.get("/road-reports")
def road_reports(request: Request, scope_id: Identifier):
    _actor(request)
    check_scope(request, scope_id)
    return {"items": [_report_view(row) for row in _list("reports", scope_id)[:100]]}


@router.post("/road-reports")
def create_report(request: Request, payload: RoadReport, repository: Repository):
    actor = _actor(request)
    release = repository.get(payload.release_id)
    scope = release.scope_id
    data = {**payload.model_dump(mode="json"), "scope_id": scope, "reporter": actor,
            "road_version": release.road_version}
    key = record_id(data)
    previous = read(_file("reports", scope, key))
    if previous:
        return _report_view(previous)
    now = datetime.now(UTC)
    if release.run_mode != "operational" or release.status_at(now) != "PUBLISHED":
        raise HTTPException(409, "Cần chọn một release Live còn hiệu lực để gửi báo cáo đường.")
    if payload.valid_to <= now:
        raise HTTPException(409, "Thời hạn báo cáo đã kết thúc.")
    membership = repository.basin_scope(scope, release)["rows"]
    ids = ", ".join(sql_text(str(basin["basin_id"])) for basin in membership)
    pin = release.snapshot("silver.road_basin")
    if not ids or not repository.trino.query(f"""
        SELECT 1 FROM lakehouse.silver.road_basin FOR VERSION AS OF {pin}
        WHERE road_edge_id = {sql_text(payload.edge_id)}
          AND road_version = {sql_text(release.road_version)}
          AND basin_version = {sql_text(release.basin_version)}
          AND basin_id IN ({ids})
        LIMIT 1
    """, max_rows=1):
        raise HTTPException(404, "Cạnh đường không thuộc mạng và địa bàn của release.")
    return _report_view(_save("reports", scope, key, dict(data, id=key, created_at=_timestamp())))


@router.post("/road-reports/{key}/decision")
def decide_report(request: Request, key: RecordId, scope_id: Identifier, payload: RoadDecision):
    actor = _actor(request)
    check_scope(request, scope_id)
    report = _report(key, scope_id)
    if actor == report["reporter"]:
        raise HTTPException(403, "Người gửi báo cáo và người xác minh phải là hai tài khoản.")
    data = dict(payload.model_dump(), reviewer=actor, created_at=_timestamp())
    _save("decisions", scope_id, key, data)
    return _report_view(report)


def _approved_csv(report: dict, decision: dict) -> bytes:
    output = io.StringIO(newline="")
    fields = {
        "report_id": report["id"], "road_edge_id": report["edge_id"],
        **{key: report[key] for key in (
            "road_version", "direction", "status", "valid_from", "valid_to",
            "evidence_url", "reporter", "note", "release_id",
        )},
        "verified_by": decision["reviewer"], "verified_at": decision["created_at"],
        "verification_note": decision["note"],
    }
    writer = csv.DictWriter(output, fieldnames=fields.keys())
    writer.writeheader()
    writer.writerow(fields)
    return output.getvalue().encode()


def _airflow_run(report, *, actor, decision):
    password = os.getenv("ROAD_STATUS_AIRFLOW_PASSWORD")
    if not password:
        raise HTTPException(503, "Chưa cấu hình tài khoản Airflow dành cho công bố đường.")
    run_id = "dashboard_road__" + report["id"]
    base_url = os.getenv("FLOOD_REVIEW_AIRFLOW_URL", "http://airflow-api-server:8080")
    try:
        with httpx.Client(base_url=base_url, timeout=8, trust_env=False) as client:
            token = client.post("/auth/token", json={
                "username": "dashboard_road_publisher", "password": password,
            }).raise_for_status().json()["access_token"]
            client.headers["Authorization"] = "Bearer " + token
            response = client.get(f"{_RUNS}/{run_id}")
            if response.status_code == 404 and actor:
                if client.get(_DAG).raise_for_status().json()["is_paused"]:
                    return {"state": "paused", "run_id": None}
                payload = _approved_csv(report, decision)
                outbox = directory() / "road-outbox" / (report["id"] + ".csv")
                if not put_once(outbox, payload, shared=True) and outbox.read_bytes() != payload:
                    raise HTTPException(409, "Nội dung outbox không khớp báo cáo đã xác minh.")
                response = client.post(_RUNS, json={
                    "dag_run_id": run_id, "logical_date": None,
                    "conf": {"dashboard_report_id": report["id"], "sha256": sha256(payload).hexdigest(),
                             "road_version": report["road_version"]},
                })
                if response.status_code == 409:
                    response = client.get(f"{_RUNS}/{run_id}")
            if response.status_code == 404 and not actor:
                return {"state": "ready", "run_id": None}
            return {"state": response.raise_for_status().json()["state"], "run_id": run_id}
    except (httpx.HTTPError, KeyError, ValueError):
        raise HTTPException(503, "Chưa xác nhận được lượt công bố trên Airflow. Có thể kiểm tra hoặc gửi lại.") from None


@router.post("/road-reports/{key}/publish")
def publish_report(request: Request, key: RecordId, scope_id: Identifier):
    actor = _actor(request)
    check_scope(request, scope_id)
    report = _report(key, scope_id)
    view = _report_view(report)
    decision = view["decision"]
    if not decision or decision["action"] != "approve":
        raise HTTPException(409, "Báo cáo cần được xác minh trước khi công bố.")
    if not view["publication"] and datetime.fromisoformat(report["valid_to"]) <= datetime.now(UTC):
        raise HTTPException(409, "Báo cáo đã hết hiệu lực.")
    # Persist intent before submitting. Repeated submissions share one deterministic Airflow ID.
    _save("publication-intents", scope_id, key, {
        "publisher": actor, "created_at": _timestamp(),
    }, allow_existing=True)
    run = _airflow_run(report, actor=actor, decision=decision)
    if run["run_id"]:
        _save("publications", scope_id, key, dict(run, state="submitted", created_at=_timestamp()),
              allow_existing=True)
    return dict(_report_view(report), publication=run, state=run["state"])


@router.get("/road-reports/{key}/publication")
def publication_status(request: Request, key: RecordId, scope_id: Identifier):
    _actor(request)
    check_scope(request, scope_id)
    report = _report(key, scope_id)
    if not read(_file("publication-intents", scope_id, key)):
        return {"state": "ready", "run_id": None}
    return _airflow_run(report, actor=None, decision=None)
