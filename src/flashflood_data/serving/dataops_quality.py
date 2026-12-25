"""Read bounded quality reports from the shared lakehouse audit."""

from datetime import UTC, datetime, timedelta

from flashflood_data.serving.trino import ServingUnavailable, TrinoTableMissing, sql_text

_PAGE_SIZE = 50
_FACET_LIMIT = 100
_UNKNOWN_SOURCE = "__unknown__"


def _quality_query(since, until):
    return f"""
        WITH registry AS (
            SELECT regexp_replace(dataset_id, '^(flood_lakehouse|lakehouse)[.]', '') AS dataset_key,
                   max_by(source_id, valid_from) FILTER (WHERE source_id IS NOT NULL) AS source_id
            FROM lakehouse.meta.dataset_registry
            GROUP BY 1
        ), checks AS (
            SELECT q.*, p.job_name, p.status AS run_status, p.orchestrator_run_id, p.code_git_sha,
                   p.config_hash, to_iso8601(p.started_at) AS run_started_at,
                   coalesce(o.source_id, regexp_extract(p.job_name, '^weather_bronze:(.+)$', 1),
                            d.source_id) AS source_id
            FROM lakehouse.meta.quality_results q
            LEFT JOIN lakehouse.meta.pipeline_runs p ON p.pipeline_run_id = q.pipeline_run_id
            LEFT JOIN registry d
              ON d.dataset_key = regexp_replace(q.dataset_id, '^(flood_lakehouse|lakehouse)[.]', '')
            LEFT JOIN lakehouse.meta.source_objects o ON o.object_id = q.scope_key
            WHERE q.checked_at >= from_iso8601_timestamp({sql_text(since.isoformat())})
              AND q.checked_at <= from_iso8601_timestamp({sql_text(until.isoformat())})
        )
    """


def quality_report(trino, *, days, dataset, source, pipeline, offset):
    now = datetime.now(UTC)
    since = now - timedelta(days=days)
    report = {
        "checked_at": now, "window_start": since, "status": "NO_DATA", "summary": None,
        "results": [], "options": {}, "has_more": False,
    }
    base = _quality_query(since, now)
    predicates = [
        f"{column} = {sql_text(value)}"
        for column, value in (("dataset_id", dataset), ("source_id", source), ("job_name", pipeline))
        if value and not (column == "source_id" and value == _UNKNOWN_SOURCE)
    ]
    if source == _UNKNOWN_SOURCE:
        predicates.append("source_id IS NULL")
    filters = " WHERE " + " AND ".join(predicates) if predicates else ""
    try:
        [summary] = trino.query(base + f"""
            SELECT count(*) AS check_count, count_if(status = 'passed') AS passed_checks,
                   count_if(status IN ('failed', 'error') AND severity = 'warning') AS warning_checks,
                   count_if(status IN ('failed', 'error') AND severity = 'reject') AS rejected_checks,
                   count_if(status IN ('failed', 'error') AND severity = 'fatal') AS blocked_checks,
                   count_if(status IN ('failed', 'error') AND severity NOT IN ('warning', 'reject', 'fatal'))
                      AS other_failed_checks,
                   count_if(status = 'skipped') AS skipped_checks,
                   count(failed_row_count) AS checks_with_row_count,
                   sum(failed_row_count) AS failed_row_count
            FROM checks{filters}
        """, max_rows=1)
    except TrinoTableMissing:
        return report
    except (ServingUnavailable, ValueError):
        return {**report, "status": "UNAVAILABLE"}
    report["summary"] = summary
    try:
        options = trino.query(base + f""", facets AS (
            SELECT DISTINCT 'dataset' AS facet, dataset_id AS value FROM checks
            UNION ALL SELECT DISTINCT 'source', coalesce(source_id, '{_UNKNOWN_SOURCE}') FROM checks
            UNION ALL SELECT DISTINCT 'pipeline', job_name FROM checks WHERE job_name IS NOT NULL
        ), ranked AS (
            SELECT facet, value, row_number() OVER (PARTITION BY facet ORDER BY value) AS position FROM facets
        )
        SELECT facet, value FROM ranked WHERE position <= {_FACET_LIMIT + 1} ORDER BY facet, position
        """, max_rows=3 * (_FACET_LIMIT + 1))
        for row in options:
            report["options"].setdefault(row["facet"], []).append(row["value"])
        report["options_truncated"] = any(len(values) > _FACET_LIMIT for values in report["options"].values())
        report["options"] = {facet: values[:_FACET_LIMIT] for facet, values in report["options"].items()}
        results = trino.query(base + f"""
            SELECT pipeline_run_id, check_phase, dataset_id, source_id, job_name, run_status,
                   orchestrator_run_id, code_git_sha, config_hash, run_started_at, rule_id, rule_version,
                   scope_key, severity, status, substr(observed_value_json, 1, 4096) AS observed_value_json,
                   substr(expected_value_json, 1, 4096) AS expected_value_json, failed_row_count, snapshot_table,
                   cast(snapshot_id AS varchar) AS snapshot_id, to_iso8601(checked_at) AS checked_at,
                   coalesce(length(observed_value_json) > 4096, false)
                     OR coalesce(length(expected_value_json) > 4096, false) AS values_truncated
            FROM checks{filters}
            ORDER BY checked_at DESC, pipeline_run_id, check_phase, dataset_id, rule_id, rule_version, scope_key
            OFFSET {offset} LIMIT {_PAGE_SIZE}
        """, max_rows=_PAGE_SIZE) if summary["check_count"] > offset else []
    except ServingUnavailable:
        return {**report, "status": "DEGRADED"}
    return {
        **report, "status": "OK" if summary["check_count"] else "NO_DATA",
        "results": results, "has_more": summary["check_count"] > offset + len(results),
    }
