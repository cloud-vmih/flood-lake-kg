"""Operator-only queue. Silver remains the only publisher of reviewed evidence."""

import json
import os
import re
import secrets
import unicodedata
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from flashflood_data.pipelines.flood_events.extractors.rules import (
    is_observed_news_excerpt,
    news_spans,
    news_time,
)
from flashflood_data.serving.events import (
    _DOCUMENT,
    _EVENT,
    _EVIDENCE,
    _MENTION,
    _event_pins,
    _pins,
    _source_evidence,
    safe_source_url,
)
from flashflood_data.serving.impact.api import Repository
from flashflood_data.serving.trino import ServingUnavailable, sql_text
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

_RESPONSE_TIME = re.compile(
    r"\b(?:tiếp nhận tin báo|nhận được tin báo|tìm thấy thi thể|"
    r"báo cáo cập nhật|cập nhật đến|ban hành công điện|khắc phục hậu quả)\b",
    re.IGNORECASE,
)
_TIME_REFERENCE = re.compile(
    r"\d{1,4}[/.-]\d{1,2}|\b(?:ngày|tháng|năm)\s+\d|"
    r"\b(?:hôm nay|hôm qua|hôm trước|đêm qua|năm ngoái)\b",
    re.IGNORECASE,
)
_OVERNIGHT = re.compile(
    r"\b(?:đêm|tối)\s+(?:ngày\s+|mùng\s+)?(\d{1,2})(?:/(\d{1,2}))?"
    r"\s*,?\s*(?:(?:đến|tới)\s+)?rạng\s+sáng\s+(?:ngày\s+|mùng\s+)?"
    r"(\d{1,2})/(\d{1,2})(?![\d/]|[.-]\d)",
    re.IGNORECASE,
)
QueueView = Literal["priority", "easy", "check", "missing", "all"]


def pending(repository, *, identity=None, offset=0, hidden=(), view: QueueView = "all"):
    pins = _pins(repository, "flood_event_mentions", (_MENTION, _DOCUMENT))
    selection = "AND m.mention_id=" + sql_text(identity) if identity else ""
    if view == "priority":
        selection += " AND m.is_priority"
    elif view != "all":
        selection += " AND m.article_group=" + sql_text(view)
    decision_saved = (
        "m.mention_id IN (" + ",".join(map(sql_text, hidden)) + ")" if hidden else "false"
    )
    result = repository.trino.query(
        f"""
        WITH candidates AS (
          SELECT m.*,
            ({decision_saved}) AS decision_saved,
            (m.observed AND starts_with(m.admin_id,'sonla_admin_2025:')
              AND m.start_time IS NOT NULL AND m.time_precision IN ('day','exact','range')
              AND NOT coalesce(contains(m.quality_rule_ids,'mention_units_ambiguous'),false)
            ) AS is_priority
          FROM lakehouse.{_MENTION} FOR VERSION AS OF {pins[_MENTION]} m
          WHERE m.extractor_version='rules-v9'
          AND m.admin_snapshot_id=(SELECT s.iceberg_snapshot_id FROM lakehouse.meta.table_snapshot_ref s
            JOIN lakehouse.meta.pipeline_runs p ON s.pipeline_run_id=p.pipeline_run_id
            WHERE s.table_name='bronze.admin_boundary_raw' AND s.role='input'
            AND p.status IN ('succeeded','succeeded_with_warning') AND p.job_name='flood_event_mentions'
            AND s.pipeline_run_id IN (SELECT pipeline_run_id FROM lakehouse.meta.table_snapshot_ref
               WHERE table_name='{_MENTION}' AND role='output' AND iceberg_snapshot_id={pins[_MENTION]})
            ORDER BY p.published_at DESC NULLS LAST LIMIT 1)
        ), ranked AS (
          SELECT candidates.*,
            count(*) OVER (PARTITION BY document_id,document_version,evidence_text_hash) AS evidence_count,
            row_number() OVER (PARTITION BY document_id,document_version,evidence_text_hash
              ORDER BY CASE WHEN decision_saved OR review_status IN ('accepted','rejected')
                            THEN 0 ELSE 1 END, mention_id
            ) AS evidence_rank
          FROM candidates
        ), open_evidence AS (
          SELECT ranked.*,
            coalesce(starts_with(admin_id,'sonla_admin_2025:'),false) AS has_commune,
            coalesce(event_type IN ('flash_flood','flood','river_flood','inundation'),false) AS has_type,
            coalesce(start_time IS NOT NULL AND time_precision IN ('day','exact','range')
              AND (time_precision<>'range' OR end_time>start_time),false) AS has_date
          FROM ranked
          WHERE evidence_rank=1 AND review_status='needs_review' AND NOT decision_saved
        ), assessed AS (
          SELECT open_evidence.*,
            (has_date AND has_commune AND has_type AND observed
              AND start_time>=from_iso8601_timestamp('2025-07-01T00:00:00+07:00')
              AND (end_time IS NULL OR end_time>start_time)
              AND coalesce(cardinality(quality_rule_ids),0)
                = CASE WHEN contains(quality_rule_ids,'news_independent_review_pending') THEN 1 ELSE 0 END
                + CASE WHEN contains(quality_rule_ids,'mention_place_ambiguous') THEN 1 ELSE 0 END
            ) AS is_easy,
            (CASE WHEN has_date THEN 0 ELSE 1 END
              + CASE WHEN has_commune THEN 0 ELSE 1 END
              + CASE WHEN has_type THEN 0 ELSE 1 END >= 2) AS lacks_fields
          FROM open_evidence
        ), counted AS (
          SELECT assessed.*,
            count(*) OVER article AS article_pending,
            sum(CASE WHEN is_easy THEN 1 ELSE 0 END) OVER article AS article_easy,
            sum(CASE WHEN lacks_fields THEN 1 ELSE 0 END) OVER article AS article_missing
          FROM assessed
          WINDOW article AS (PARTITION BY document_id,document_version)
        ), articles AS (
          SELECT counted.*,
            CASE WHEN article_easy>0 THEN 'easy'
                 WHEN article_missing=article_pending THEN 'missing' ELSE 'check'
            END AS article_group
          FROM counted
        )
        SELECT m.mention_id,m.document_id,m.document_version,m.evidence_text_hash,
          m.evidence_text,m.time_precision,m.event_type,m.admin_id,m.place_text,
          m.casualties,m.affected_population,m.damage_value,m.quality_rule_ids,m.evidence_count,
          m.has_commune,m.has_date,m.has_type,m.observed,m.is_easy,m.lacks_fields,
          m.article_group,m.article_pending,m.article_easy,m.article_missing,
          to_iso8601(m.start_time) AS start_time,to_iso8601(m.end_time) AS end_time,
          d.title,d.source_url,d.document_type,d.source_fields_json,to_iso8601(d.published_at) AS published_at,
          substr(d.content_text,1,60000) AS content_text
        FROM articles m
        JOIN lakehouse.{_DOCUMENT} FOR VERSION AS OF {pins[_DOCUMENT]} d
        ON m.document_id=d.document_id AND m.document_version=d.document_version
        WHERE d.is_current {selection}
        ORDER BY CASE m.article_group WHEN 'easy' THEN 0 WHEN 'check' THEN 1 ELSE 2 END,
          d.published_at DESC NULLS LAST, m.document_id, m.document_version,
          m.is_easy DESC NULLS LAST, m.lacks_fields, m.mention_id
        OFFSET {int(offset)} LIMIT 21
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


def _article_dates(row, places):
    sources = []
    for span in news_spans(row.get("content_text") or ""):
        quote = span.group().strip(" \t\r\n;")
        if len(quote) > 600 or _RESPONSE_TIME.search(quote) or not is_observed_news_excerpt(quote):
            continue
        time_text = quote
        overnight = _OVERNIGHT.search(quote)
        if overnight:
            first, first_month, last, last_month = overnight.groups()
            if first_month is None:
                first_month = (
                    last_month if int(first) < int(last) else str((int(last_month) - 2) % 12 + 1)
                )
            explicit_range = f"từ ngày {first}/{first_month} đến ngày {last}/{last_month}"
            time_text = quote[: overnight.start()] + explicit_range + quote[overnight.end() :]
        start, end, precision, _ = news_time(time_text, row["published_at"], "Asia/Ho_Chi_Minh")
        if overnight and (precision != "range" or end - start != timedelta(days=2)):
            continue
        if precision in {"day", "range"}:
            place = _suggest_place({"evidence_text": quote}, places).get("suggested_admin_id")
            sources.append(
                (
                    place,
                    {
                        "start_time": start.isoformat(),
                        "end_time": end.isoformat(),
                        "precision": precision,
                        "quote": quote,
                    },
                )
            )
    return sources


def _suggest_dates(row, place, sources):
    # The article-level place may come from another event in the same report.
    commune = row.get("admin_id")
    if not commune and place.get("suggestion_source") == "evidence":
        commune = place["suggested_admin_id"]
    candidates = {}
    for source_commune, date in sorted(sources, key=lambda source: source[0] != commune):
        same_commune = bool(commune and source_commune == commune)
        candidates.setdefault(
            (date["start_time"], date["end_time"], date["precision"]),
            dict(date, same_commune=same_commune),
        )
    options = list(candidates.values())
    if not options:
        return {}
    return {
        "date_suggestions": options[:4],
        "date_prefilled": (
            len(options) == 1
            and options[0]["same_commune"]
            and not _TIME_REFERENCE.search(row["evidence_text"])
            and not _RESPONSE_TIME.search(row["evidence_text"])
        ),
    }


_BINDING = ("document_id", "document_version", "evidence_text_hash")


def review_history(repository, decisions, catalog):
    recent = sorted(decisions.values(), key=lambda row: row["reviewed_at"], reverse=True)[:50]
    if not recent:
        return []
    names = {row["id"]: row["name"] for row in catalog}
    ids = ", ".join(sql_text(row["mention_id"]) for row in recent)
    context = {}
    published = {}
    index_available = False
    event_index_available = False
    try:
        pins = _pins(repository, "flood_event_mentions", (_MENTION, _DOCUMENT))
        rows = repository.trino.query(f"""
            SELECT m.mention_id, m.document_id, m.document_version, m.evidence_text_hash,
                   m.admin_id, m.event_type, m.place_text, m.time_precision AS precision,
                   to_iso8601(m.start_time) AS start_time, to_iso8601(m.end_time) AS end_time,
                   substr(m.evidence_text, 1, 700) AS excerpt,
                   json_extract_scalar(m.raw_facts_json, '$.review.reviewed_at') AS applied_at,
                   m.review_status, d.title, d.document_type, d.source_url, d.source_fields_json
            FROM lakehouse.{_MENTION} FOR VERSION AS OF {pins[_MENTION]} m
            LEFT JOIN lakehouse.{_DOCUMENT} FOR VERSION AS OF {pins[_DOCUMENT]} d
              ON m.document_id = d.document_id AND m.document_version = d.document_version
            WHERE m.mention_id IN ({ids})
        """, max_rows=len(recent))
        context = {row["mention_id"]: _source_evidence(row) for row in rows}
        index_available = True
    except ServingUnavailable:
        pass
    try:
        pins = _event_pins(repository)
        if _MENTION not in pins:
            raise ServingUnavailable("Event audit has no mention snapshot")
        rows = repository.trino.query(f"""
            SELECT m.mention_id, m.document_id, m.document_version, m.evidence_text_hash,
                   json_extract_scalar(m.raw_facts_json, '$.review.reviewed_at') AS applied_at,
                   e.flood_event_id, e.event_revision
            FROM lakehouse.{_EVIDENCE} FOR VERSION AS OF {pins[_EVIDENCE]} l
            JOIN lakehouse.{_EVENT} FOR VERSION AS OF {pins[_EVENT]} e
              ON l.flood_event_id = e.flood_event_id AND l.event_revision = e.event_revision
            JOIN lakehouse.{_MENTION} FOR VERSION AS OF {pins[_MENTION]} m ON l.mention_id = m.mention_id
            WHERE m.mention_id IN ({ids}) AND m.review_status = 'accepted'
              AND e.is_current AND e.review_status = 'accepted' AND e.quality_status IN ('passed', 'warning')
            GROUP BY 1, 2, 3, 4, 5, 6, 7
        """, max_rows=len(recent))
        published = {row["mention_id"]: row for row in rows}
        event_index_available = True
    except ServingUnavailable:
        pass

    history = []
    for decision in recent:
        mention = decision["mention_id"]
        evidence = context.get(mention, {})
        if not all(evidence.get(key) == decision[key] for key in _BINDING):
            evidence = {}
        action = decision["action"]
        linked = published.get(mention, {})
        published_exact = action == "approve" and (
            linked.get("applied_at") == decision["reviewed_at"]
            and all(linked.get(key) == decision[key] for key in _BINDING)
        )
        applied = evidence.get("applied_at") == decision["reviewed_at"] and (
            evidence.get("review_status") == ("accepted" if action == "approve" else "rejected")
        )
        status = "pending"
        if published_exact:
            status = "published"
        elif applied:
            status = "indexed" if action == "reject" or event_index_available else "unavailable"
        elif not index_available:
            status = "unavailable"
        facts = decision if action == "approve" else evidence
        fields = {key: facts.get(key) for key in ("admin_id", "event_type", "start_time", "end_time", "precision")}
        history.append({**decision, **fields, "title": evidence.get("title"), "excerpt": evidence.get("excerpt"),
                        "admin_name": names.get(fields["admin_id"]), "silver_status": status,
                        "flood_event_id": linked.get("flood_event_id") if published_exact else None,
                        "event_revision": linked.get("event_revision") if published_exact else None})
    return history


@router.get("")
def queue(
    repository: Repository,
    offset: int = Query(default=0, ge=0, le=100000),
    view: QueueView = "all",
):
    decisions = load_reviews(review_directory())
    rows = pending(repository, offset=offset, hidden=decisions.keys(), view=view)
    catalog = communes(repository)
    places = []
    for entry in catalog:
        name = _words(entry["name"])
        places.append((entry["id"], name, re.sub(r"^(xã|phường) ", "", name)))
    items = []
    article_dates = {}
    for row in rows[:20]:
        place = _suggest_place(row, places)
        dates = {}
        if row.get("document_type") == "news" and row.get("time_precision") == "unknown":
            key = (row["document_id"], row["document_version"])
            if key not in article_dates:
                article_dates[key] = _article_dates(row, places)
            dates = _suggest_dates(row, place, article_dates[key])
        items.append(dict(row, **place, **dates))
    return {
        "items": items,
        "more": len(rows) > 20,
        "communes": catalog,
        "history": review_history(repository, decisions, catalog),
        "batch": review_batch(decisions) if decisions else None,
    }


@router.post("")
def decide(item: Decision, repository: Repository, request: Request):
    principal = request.state.principal
    if principal is not None:
        item = item.model_copy(update={"reviewer": principal.subject[:80]})
    root = review_directory()
    if not (root / (item.mention_id + ".json")).exists():
        rows = pending(repository, identity=item.mention_id, hidden=load_reviews(root))
        if len(rows) != 1 or any(
            rows[0][key] != getattr(item, key)
            for key in ("mention_id", *_BINDING)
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
_REMOTE_ERRORS = (httpx.HTTPError, KeyError, TypeError, ValueError)
_FINAL_SILVER_TASK = "silver_flood_events"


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


def scheduler_status(client):
    try:
        health = client.get("/api/v2/monitor/health", timeout=3).raise_for_status().json()
        scheduler = health["scheduler"]
        return {
            "state": {"healthy": "ready", "unhealthy": "inactive"}.get(scheduler["status"], "unknown"),
            "heartbeat_at": scheduler.get("latest_scheduler_heartbeat"),
        }
    except _REMOTE_ERRORS:
        return {"state": "unknown"}


def spark_status():
    gateway = os.getenv("FLOOD_REVIEW_SPARK_GATEWAY_URL")
    master = os.getenv("FLOOD_REVIEW_SPARK_MASTER_UI_URL")
    if not gateway or not master:
        return "not_configured"
    try:
        with httpx.Client(timeout=2, trust_env=False) as client:
            status = client.get(gateway.rstrip("/") + "/health").raise_for_status().json()
            state = client.get(master.rstrip("/") + "/json/").raise_for_status().json()
        if status["status"] == "ok" and state["status"] == "ALIVE" and any(
            worker["state"] == "ALIVE" for worker in state["workers"]
        ):
            return "ready"
    except _REMOTE_ERRORS:
        pass
    return "unavailable"


def _run_progress(client, run, checked_at):
    tasks = []
    task_status = "available"
    try:
        response = client.get(f"{_RUNS}/{run['dag_run_id']}/taskInstances", params={"limit": 24}, timeout=4)
        for row in response.raise_for_status().json()["task_instances"]:
            tasks.append({key: row.get(key) for key in ("task_id", "state", "try_number")})
    except _REMOTE_ERRORS:
        task_status = "unavailable"
    queued_at = run.get("queued_at")
    wait_seconds = None
    if queued_at and (run.get("start_date") or run.get("state") == "queued"):
        entered = datetime.fromisoformat(queued_at)
        started_at = datetime.fromisoformat(run["start_date"]) if run.get("start_date") else checked_at
        wait_seconds = max(0, int((started_at - entered).total_seconds()))
    index_status = "pending"
    if any(row["task_id"] == _FINAL_SILVER_TASK and row["state"] == "success" for row in tasks):
        # The task verifies an existing build or commits its Silver audit before succeeding.
        index_status = "published"
    elif run["state"] == "success":
        index_status = "unavailable"
    elif run["state"] == "failed":
        index_status = "failed"
    return {"queued_at": queued_at, "wait_seconds": wait_seconds, "tasks": tasks,
            "task_status": task_status, "silver_status": index_status}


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
    scheduler = scheduler_status(client)
    spark = spark_status()
    checked_at = datetime.now(UTC)
    result = {"dag_id": "flood_news_collection", "scheduler": scheduler, "spark_status": spark,
              "checked_at": checked_at}
    response = client.get(_DAG)
    if response.status_code == 404:
        return {**result, "state": "unavailable", "dag_status": "missing"}
    paused = response.raise_for_status().json()["is_paused"]
    result["dag_status"] = "paused" if paused else "active"
    prefix = "review__" + batch.split("-")[1] + "__"
    expected_conf = {"review_only": True, "review_batch": batch}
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
    if run and (not re.fullmatch(re.escape(prefix) + r"[1-9][0-9]*", run_id) or run.get("conf") != expected_conf):
        raise HTTPException(502, "Airflow trả về một lượt chạy khác lô đang chọn.")
    state = run["state"] if run else "ready"
    if paused and not run:
        state = "paused"
    spark_blocks = spark == "unavailable" and scheduler["state"] != "inactive"
    result["can_submit"] = not paused and not spark_blocks and state in {"ready", "failed"}
    if request and result["can_submit"] and (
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
                "conf": expected_conf,
            },
        )
        # Two reviewers can submit the same set concurrently. Airflow enforces unique run IDs.
        if response.status_code == 409:
            response = client.get(f"{_RUNS}/{run_id}")
        run = response.raise_for_status().json()
        state = run["state"]
        result["can_submit"] = False
    if run:
        if run["dag_run_id"] != run_id or run.get("conf") != expected_conf:
            raise HTTPException(502, "Airflow trả về một lượt chạy khác lô đang chọn.")
        result.update(_run_progress(client, run, checked_at))
    return {**result, "state": state, "run_id": run_id}


def _publication(request=None, *, batch=None):
    root = review_directory()
    decisions = load_reviews(root)
    latest_batch = review_batch(decisions) if decisions else None
    if not decisions:
        return {"state": "empty"}
    if request:
        batch = request.batch
        if batch != latest_batch and not request.retry_of:
            raise HTTPException(409, "Danh sách quyết định đã thay đổi. Hãy làm mới rồi công bố lại.")
    batch = batch or latest_batch
    if batch != latest_batch:
        try:
            load_reviews(root, batch=batch)
        except ValueError as exc:
            raise HTTPException(409, "Lô quyết định không còn khớp dữ liệu đã lưu.") from exc
    try:
        with airflow_client() as client:
            return {"batch": batch, "latest_batch": latest_batch, **_dispatch(client, batch, request)}
    except _REMOTE_ERRORS as exc:
        raise HTTPException(
            503, "Chưa xác nhận được trạng thái Airflow. Hãy kiểm tra lại."
        ) from exc


@router.get("/publication")
def publication_status(batch: Annotated[str | None, Query(pattern=BATCH_PATTERN)] = None):
    return _publication(batch=batch)


@router.post("/publication")
def publish_reviews(request: Publication):
    return _publication(request)
