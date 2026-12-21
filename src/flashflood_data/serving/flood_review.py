"""Operator-only queue. Silver remains the only publisher of reviewed evidence."""

import json
import os
import re
import secrets
import unicodedata
from datetime import datetime

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from flashflood_data.serving.events import _DOCUMENT, _MENTION, _pins, safe_source_url
from flashflood_data.serving.impact.api import Repository
from flashflood_data.serving.trino import sql_text
from flashflood_data.shared.flood_review import (
    BATCH_PATTERN,
    Decision,
    load_reviews,
    review_batch,
    review_directory,
    save_decision,
    times_overlap,
)


def operator(request: Request, response: Response, authorization: str | None = Header(None)):
    response.headers["Cache-Control"] = "no-store"
    if not request.app.state.access.preview:
        principal = request.state.principal
        if principal is None or "event.review" not in principal.permissions:
            raise HTTPException(403, "Tài khoản chưa được cấp quyền duyệt bằng chứng.")
        return
    expected = os.environ.get("FLOOD_REVIEW_TOKEN", "")
    if not expected or not secrets.compare_digest(
        (authorization or "").encode(), ("Bearer " + expected).encode()
    ):
        raise HTTPException(403, "Mã duyệt không hợp lệ hoặc chưa được cấu hình.")


router = APIRouter(prefix="/api/v1/flood-reviews", dependencies=[Depends(operator)])


def pending(repository, *, identity=None, offset=0, hidden=()):
    pins = _pins(repository, "flood_event_mentions", (_MENTION, _DOCUMENT))
    clause = ""
    if identity:
        clause = "AND m.mention_id=" + sql_text(identity)
    elif hidden:
        clause = "AND m.mention_id NOT IN (" + ",".join(map(sql_text, hidden)) + ")"
    result = repository.trino.query(
        f"""
        SELECT m.mention_id,m.document_id,m.document_version,m.evidence_text_hash,
          m.evidence_text,m.time_precision,m.event_type,m.admin_id,m.place_text,
          m.casualties,m.affected_population,m.damage_value,m.quality_rule_ids,
          to_iso8601(m.start_time) AS start_time,to_iso8601(m.end_time) AS end_time,
          d.title,d.source_url,d.document_type,d.source_fields_json,to_iso8601(d.published_at) AS published_at,
          substr(d.content_text,1,60000) AS content_text
        FROM lakehouse.{_MENTION} FOR VERSION AS OF {pins[_MENTION]} m
        JOIN lakehouse.{_DOCUMENT} FOR VERSION AS OF {pins[_DOCUMENT]} d
        ON m.document_id=d.document_id AND m.document_version=d.document_version
        WHERE d.is_current AND m.review_status='needs_review' AND m.extractor_version='rules-v9'
        AND m.admin_snapshot_id=(SELECT s.iceberg_snapshot_id FROM lakehouse.meta.table_snapshot_ref s
          JOIN lakehouse.meta.pipeline_runs p ON s.pipeline_run_id=p.pipeline_run_id
          WHERE s.table_name='bronze.admin_boundary_raw' AND s.role='input'
          AND p.status IN ('succeeded','succeeded_with_warning') AND p.job_name='flood_event_mentions'
          AND s.pipeline_run_id IN (SELECT pipeline_run_id FROM lakehouse.meta.table_snapshot_ref
             WHERE table_name='{_MENTION}' AND role='output' AND iceberg_snapshot_id={pins[_MENTION]})
          ORDER BY p.published_at DESC NULLS LAST LIMIT 1)
        {clause}
        ORDER BY d.published_at DESC NULLS LAST, m.mention_id OFFSET {int(offset)} LIMIT 21
    """,
        max_rows=21,
    )
    for row in result:
        fields = row.pop("source_fields_json", None)
        if row["document_type"] == "historical":
            original = json.loads(fields or "{}").get("original_fields", {})
            row["source_url"] = row["source_url"] or original.get("Link minh chứng")
            row["title"] = row["title"] or original.get("Nguồn tin")
        row["source_url"] = safe_source_url(row["source_url"])
    return result


def communes(repository, item=None):
    where = ""
    if item:
        where = "AND source_feature_id=" + sql_text(item.admin_id.split(":", 1)[1])
        if item.longitude is not None:
            where += f""" AND crs='EPSG:4326' AND ST_Intersects(
               ST_GeomFromBinary(geometry_wkb), ST_Point({item.longitude},{item.latitude}))"""
    return repository.trino.query(
        f"""
        SELECT DISTINCT source_id||':'||source_feature_id AS id,
            json_extract_scalar(source_fields_json,'$.a03_ten') AS name
        FROM lakehouse.bronze.admin_boundary_raw
        WHERE source_id='sonla_admin_2025' AND quality_status IN ('passed','warning') {where}
        ORDER BY name
    """,
        max_rows=120,
    )


def _words(text):
    return " ".join(re.findall(r"\w+", unicodedata.normalize("NFC", text or "").casefold()))


def _suggest_place(row, places):
    """Only suggest a current commune. Never rewrite the extracted location."""
    if row.get("admin_id"):
        return {}
    place = _words(row.get("place_text"))
    evidence = _words(row.get("evidence_text"))
    contexts = [("evidence", f"{place} {evidence}")]
    if not place and row.get("document_type") == "news":
        contexts.append(("article", _words(row.get("content_text"))))
    for source, text in contexts:
        hits, explicit = set(), set()
        for identity, name, bare in places:
            if not bare or f" {bare} " not in f" {text} ":
                continue
            hits.add(identity)
            if (source == "evidence" and place == bare) or (
                name != bare and f" {name} " in f" {text} "
            ):
                explicit.add(identity)
        if hits:
            if len(hits) == 1 and explicit:
                return {"suggested_admin_id": next(iter(explicit)), "suggestion_source": source}
            break
    return {}


@router.get("")
def queue(repository: Repository, offset: int = Query(default=0, ge=0, le=100000)):
    decisions = load_reviews(review_directory())
    rows = pending(repository, offset=offset, hidden=decisions.keys())
    catalog = communes(repository)
    places = []
    for entry in catalog:
        name = _words(entry["name"])
        places.append((entry["id"], name, re.sub(r"^(xã|phường) ", "", name)))
    return {
        "items": [dict(row, **_suggest_place(row, places)) for row in rows[:20]],
        "more": len(rows) > 20,
        "communes": catalog,
        "history": sorted(decisions.values(), key=lambda row: row["reviewed_at"], reverse=True)[
            :50
        ],
    }


@router.post("")
def decide(item: Decision, repository: Repository, request: Request):
    principal = request.state.principal
    if principal is not None:
        item = item.model_copy(update={"reviewer": principal.subject[:80]})
    root = review_directory()
    if not (root / (item.mention_id + ".json")).exists():
        rows = pending(repository, identity=item.mention_id)
        if len(rows) != 1 or any(
            rows[0][key] != getattr(item, key)
            for key in ("mention_id", "document_id", "document_version", "evidence_text_hash")
        ):
            raise HTTPException(409, "Đoạn trích đã thay đổi. Hãy tải lại hàng đợi.")
        if item.action == "approve":
            if not communes(repository, item):
                raise HTTPException(422, "Xã không hợp lệ hoặc tọa độ nằm ngoài xã.")
            if item.merge_into:
                found = repository.trino.query(
                    f"""
                    SELECT to_iso8601(start_time) AS start_time, to_iso8601(end_time) AS end_time
                    FROM lakehouse.silver.observed_flood_event
                    WHERE is_current AND review_status='accepted'
                      AND flood_event_id={sql_text(item.merge_into)}
                      AND admin_id={sql_text(item.admin_id)} AND event_type={sql_text(item.event_type)}
                """,
                    max_rows=1,
                )
                if not found or not times_overlap(
                    item.start_time,
                    item.end_time,
                    *(
                        datetime.fromisoformat(found[0][key]) if found[0][key] else None
                        for key in ("start_time", "end_time")
                    ),
                ):
                    raise HTTPException(422, "Sự kiện không cùng xã, loại và khoảng thời gian.")
    try:
        return save_decision(root, item)
    except ValueError as exc:
        raise HTTPException(409, "Đoạn trích đã có quyết định khác.") from exc


_DAG = "/api/v2/dags/flood_news_collection"
_RUNS = _DAG + "/dagRuns"


class Publication(BaseModel):
    model_config = ConfigDict(extra="forbid")
    batch: str = Field(pattern=BATCH_PATTERN)
    retry_of: str | None = Field(None, pattern=r"^review__[0-9a-f]{64}__[0-9]+$")


def airflow_client():
    return httpx.Client(
        base_url=os.getenv("FLOOD_REVIEW_AIRFLOW_URL", "http://airflow-api-server:8080"),
        timeout=httpx.Timeout(12, connect=4),
        trust_env=False,
    )


def _dispatch(client, batch, request):
    password = os.environ.get("FLOOD_REVIEW_AIRFLOW_PASSWORD")
    if not password:
        raise HTTPException(503, "Chưa cấu hình tài khoản công bố cho Airflow.")
    token = (
        client.post(
            "/auth/token", json={"username": "flood_review_publisher", "password": password}
        )
        .raise_for_status()
        .json()["access_token"]
    )
    client.headers["Authorization"] = "Bearer " + token
    dag = client.get(_DAG).raise_for_status().json()
    prefix = "review__" + batch.split("-")[1] + "__"
    runs = (
        client.get(
            _RUNS,
            params={"run_id_prefix_pattern": prefix, "order_by": "-run_after", "limit": 1},
        )
        .raise_for_status()
        .json()["dag_runs"]
    )
    run = runs[0] if runs else None
    run_id = run["dag_run_id"] if run else None
    if run and not run_id.startswith(prefix):
        raise HTTPException(502, "Airflow trả về một lượt chạy khác lô đang chọn.")
    state = run["state"] if run else "ready"
    if dag["is_paused"] and state != "success":
        return {"state": "paused", "run_id": run_id}
    if request and (
        (state == "ready" and not request.retry_of)
        or (state == "failed" and request.retry_of == run_id)
    ):
        attempt = int(run_id.rsplit("__", 1)[1]) + 1 if run_id else 1
        run_id = prefix + str(attempt)
        response = client.post(
            _RUNS,
            json={
                "dag_run_id": run_id,
                "logical_date": None,
                "conf": {"review_only": True, "review_batch": batch},
            },
        )
        # Two reviewers can submit the same set concurrently. Airflow enforces unique run IDs.
        if response.status_code == 409:
            response = client.get(f"{_RUNS}/{run_id}")
        state = response.raise_for_status().json()["state"]
    return {"state": state, "run_id": run_id}


def _publication(request=None):
    decisions = load_reviews(review_directory())
    if not decisions:
        return {"state": "empty"}
    batch = review_batch(decisions)
    if request and request.batch != batch:
        raise HTTPException(409, "Danh sách quyết định đã thay đổi. Hãy làm mới rồi công bố lại.")
    try:
        with airflow_client() as client:
            return {"batch": batch, **_dispatch(client, batch, request)}
    except (httpx.HTTPError, KeyError, ValueError) as exc:
        raise HTTPException(
            503, "Chưa xác nhận được trạng thái Airflow. Hãy kiểm tra lại."
        ) from exc


@router.get("/publication")
def publication_status():
    return _publication()


@router.post("/publication")
def publish_reviews(request: Publication):
    return _publication(request)
