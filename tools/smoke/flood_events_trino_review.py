"""Read-only Trino acceptance of a previously verified main Flood Events build."""

import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import Request, urlopen

from flashflood_data.pipelines.flood_events.models import EVENT_TABLE_KEYS


def query(server, sql, *, opener=urlopen, timeout=180):
    """Consume every Trino result page; a late page error must fail acceptance."""
    request = Request(
        server.rstrip("/") + "/v1/statement",
        data=sql.encode(),
        headers={"X-Trino-User": "flood-review", "Content-Type": "text/plain; charset=utf-8"},
        method="POST",
    )
    deadline = time.monotonic() + timeout
    columns, rows, query_id = [], [], None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Trino acceptance query timed out")
        with opener(request, timeout=min(30, remaining)) as response:
            page = json.load(response)
        query_id = page.get("id", query_id)
        if "error" in page:
            error = page["error"]
            raise RuntimeError(f"Trino {error.get('errorName')}: {error.get('message')}")
        if "columns" in page:
            columns = [c["name"] for c in page["columns"]]
        rows.extend(page.get("data", []))
        if not page.get("nextUri"):
            break
        request = Request(page["nextUri"], headers={"X-Trino-User": "flood-review"})
    if rows and not columns:
        raise ValueError("Trino returned data without column names")
    return {"query_id": query_id, "rows": [dict(zip(columns, r, strict=True)) for r in rows]}


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def metrics_sql(baseline):
    snapshots = baseline["output_snapshots"]
    aliases = dict(zip(EVENT_TABLE_KEYS, ("d", "m", "e", "v", "b"), strict=True))
    ctes = [
        f"{alias} AS (SELECT * FROM lakehouse.silver.{name} "
        f"FOR VERSION AS OF {int(snapshots['silver.' + name])})"
        for name, alias in aliases.items()
    ]
    ctes.extend(
        [
            "dc AS (SELECT * FROM d WHERE is_current)",
            "ec AS (SELECT * FROM e WHERE is_current)",
            (
                "ma AS (SELECT m.* FROM m JOIN dc ON m.document_id = dc.document_id "
                "AND m.document_version = dc.document_version "
                f"WHERE extractor_version = {literal(baseline['extractor_version'])} "
                f"AND gazetteer_version = {literal(baseline['gazetteer_version'])} "
                f"AND admin_snapshot_id = {int(baseline['input_snapshots_before']['bronze.admin_boundary_raw'])})"
            ),
            (
                "basins AS (SELECT basin_id, basin_version FROM lakehouse.silver.dim_basin "
                f"FOR VERSION AS OF {int(baseline['input_snapshots_before']['silver.dim_basin'])})"
            ),
        ]
    )
    checks = {
        "documents": "SELECT count(*) FROM dc",
        "mentions": "SELECT count(*) FROM ma",
        "accepted_mentions": "SELECT count(*) FROM ma WHERE review_status = 'accepted'",
        "needs_review": "SELECT count(*) FROM ma WHERE review_status = 'needs_review'",
        "events": "SELECT count(*) FROM ec",
        "active_evidence_rows": "SELECT count(*) FROM v JOIN ma USING (mention_id) "
        "JOIN ec USING (flood_event_id, event_revision) WHERE ma.review_status = 'accepted'",
        "total_historical_evidence_rows": "SELECT count(*) FROM v",
        "basin_links": "SELECT count(*) FROM b JOIN ec USING (flood_event_id, event_revision)",
        "orphan_mentions": "SELECT count(*) FROM m WHERE NOT EXISTS (SELECT 1 FROM d "
        "WHERE d.document_id = m.document_id AND d.document_version = m.document_version)",
        "orphan_evidence": "SELECT count(*) FROM v WHERE NOT EXISTS "
        "(SELECT 1 FROM m WHERE m.mention_id = v.mention_id) OR NOT EXISTS "
        "(SELECT 1 FROM e WHERE e.flood_event_id = v.flood_event_id "
        "AND e.event_revision = v.event_revision)",
        "orphan_basin_links": "SELECT count(*) FROM b WHERE NOT EXISTS "
        "(SELECT 1 FROM e WHERE e.flood_event_id = b.flood_event_id "
        "AND e.event_revision = b.event_revision) OR NOT EXISTS "
        "(SELECT 1 FROM basins WHERE basins.basin_id = b.basin_id "
        "AND basins.basin_version = b.basin_version)",
        "events_without_evidence": "SELECT count(*) FROM ec WHERE NOT EXISTS "
        "(SELECT 1 FROM v WHERE v.flood_event_id = ec.flood_event_id "
        "AND v.event_revision = ec.event_revision)",
        "events_without_basins": "SELECT count(*) FROM ec WHERE NOT EXISTS "
        "(SELECT 1 FROM b WHERE b.flood_event_id = ec.flood_event_id "
        "AND b.event_revision = ec.event_revision)",
        "unverified_affected_areas": "SELECT count(*) FROM b LEFT JOIN e "
        "USING (flood_event_id, event_revision) WHERE affected_area_km2 IS NOT NULL "
        "AND (NOT b.footprint_verified OR NOT e.footprint_verified "
        "OR e.geometry_kind IS DISTINCT FROM 'footprint')",
        "invalid_current_document_count": "SELECT count(*) FROM "
        "(SELECT document_id FROM d GROUP BY document_id HAVING count_if(is_current) <> 1)",
        "invalid_current_event_count": "SELECT count(*) FROM "
        "(SELECT flood_event_id FROM e GROUP BY flood_event_id HAVING count_if(is_current) <> 1)",
        "invalid_document_checksums": "SELECT count(*) FROM d WHERE "
        "lower(to_hex(sha256(to_utf8(content_text)))) <> content_text_checksum",
        "invalid_evidence_spans": "SELECT count(*) FROM m JOIN d "
        "USING (document_id, document_version) WHERE evidence_start < 0 "
        "OR evidence_end <= evidence_start OR evidence_end > length(content_text) "
        "OR substr(content_text, evidence_start + 1, evidence_end - evidence_start) "
        "IS DISTINCT FROM evidence_text "
        "OR lower(to_hex(sha256(to_utf8(evidence_text)))) <> evidence_text_hash",
    }
    for name, keys in EVENT_TABLE_KEYS.items():
        checks["duplicate_" + name] = (
            f"SELECT count(*) FROM (SELECT {', '.join(keys)} FROM {aliases[name]} "
            f"GROUP BY {', '.join(keys)} HAVING count(*) > 1)"
        )
    return (
        "WITH "
        + ",\n".join(ctes)
        + "\n"
        + "\nUNION ALL\n".join(
            f"SELECT {literal(name)} AS metric, ({sql}) AS value" for name, sql in checks.items()
        )
    )


def verify_metrics(rows, baseline):
    actual = {r["metric"]: r["value"] for r in rows}
    counts = (
        "documents",
        "mentions",
        "accepted_mentions",
        "needs_review",
        "events",
        "active_evidence_rows",
        "total_historical_evidence_rows",
        "basin_links",
    )
    expected = {name: baseline[name] for name in counts}
    expected.update({name: 0 for name in actual if name not in counts})
    # These checks must be present even when Trino returns no data or a partial set.
    required = {
        "orphan_mentions",
        "orphan_evidence",
        "orphan_basin_links",
        "events_without_evidence",
        "events_without_basins",
        "unverified_affected_areas",
        "invalid_current_document_count",
        "invalid_current_event_count",
        "invalid_evidence_spans",
        "invalid_document_checksums",
        *("duplicate_" + name for name in EVENT_TABLE_KEYS),
    }
    if not required <= actual.keys() or len(rows) != len(actual) or actual != expected:
        raise ValueError(f"Trino metrics do not match acceptance: {actual}; expected {expected}")
    return actual


def run(server, baseline, *, root):
    from flashflood_data.core.lakehouse import LakehouseSettings
    from flashflood_data.storage.iceberg import load_polaris_catalog

    if baseline["status"] != "passed":
        raise ValueError("acceptance requires a passed main-build report")
    settings = LakehouseSettings(_env_file=root / ".env", project_root=root)
    catalog = load_polaris_catalog(settings)
    if baseline["catalog"] != catalog.name:
        raise ValueError("baseline belongs to another catalog")
    expected = {**baseline["input_snapshots_before"], **baseline["output_snapshots"]}

    def snapshots():
        return {
            name: catalog.load_table(tuple(name.split("."))).current_snapshot().snapshot_id
            for name in expected
        }

    if snapshots() != expected:
        raise ValueError("current snapshots differ from baseline; verify the new build first")
    sql = metrics_sql(baseline)
    result = query(server, sql)
    metrics = verify_metrics(result["rows"], baseline)
    print("PASS Trino counts, evidence spans, keys, references and basin versions", flush=True)
    audit = {}
    for pipeline, build in baseline["audit"].items():
        run_id = literal(build["pipeline_run_id"])
        run_result = query(
            server,
            f"SELECT status, published_at FROM lakehouse.meta.pipeline_runs "
            f"WHERE pipeline_run_id = {run_id}",
        )
        if len(run_result["rows"]) != 1:
            raise ValueError("missing or duplicate audited run")
        row = run_result["rows"][0]
        if row["status"] != build["status"] or not row["published_at"]:
            raise ValueError("build audit is not successfully published")
        refs = query(
            server,
            f"SELECT table_name, iceberg_snapshot_id, role "
            f"FROM lakehouse.meta.table_snapshot_ref WHERE pipeline_run_id = {run_id}",
        )
        qualities = query(
            server,
            f"SELECT dataset_id, severity, status FROM "
            f"lakehouse.meta.quality_results WHERE pipeline_run_id = {run_id}",
        )
        lineage = query(
            server,
            f"SELECT input_table, input_snapshot_id, output_table, "
            f"output_snapshot_id FROM lakehouse.meta.lineage_edges "
            f"WHERE pipeline_run_id = {run_id}",
        )
        inputs = {
            (r["table_name"], r["iceberg_snapshot_id"])
            for r in refs["rows"]
            if r["role"] == "input"
        }
        outputs = {
            (r["table_name"], r["iceberg_snapshot_id"])
            for r in refs["rows"]
            if r["role"] == "output"
        }
        required_names = (
            ("source_document", "flood_event_mention")
            if pipeline == "flood_event_mentions"
            else ("observed_flood_event", "event_evidence", "event_basin")
        )
        for name in required_names:
            key = ("silver." + name, baseline["output_snapshots"]["silver." + name])
            if key not in outputs:
                raise ValueError(f"missing output snapshot evidence for {key[0]}")
            for source, snapshot in inputs:
                if not any(
                    (
                        r["input_table"],
                        r["input_snapshot_id"],
                        r["output_table"],
                        r["output_snapshot_id"],
                    )
                    == (source, snapshot, *key)
                    for r in lineage["rows"]
                ):
                    raise ValueError(f"missing lineage for {source} -> {key[0]}")
        dq_tables = (
            ("silver.flood_event_mention",)
            if pipeline == "flood_event_mentions"
            else ("silver.observed_flood_event", "silver.event_basin")
        )
        for name in dq_tables:
            if not any(
                r["dataset_id"] in {name, catalog.name + "." + name} for r in qualities["rows"]
            ):
                raise ValueError(f"missing policy DQ evidence for {name}")
        required_inputs = (
            {"bronze.historical_event_raw", "bronze.admin_boundary_raw", "meta.source_objects"}
            if pipeline == "flood_event_mentions"
            else {
                "silver.source_document",
                "silver.flood_event_mention",
                "bronze.admin_boundary_raw",
                "silver.dim_basin",
            }
        )
        if not required_inputs <= {name for name, _ in inputs} or any(
            expected.get(name, snapshot) != snapshot for name, snapshot in inputs
        ):
            raise ValueError("audit input snapshots differ from the verified build")
        if not inputs or any(
            r["severity"] == "fatal" and r["status"] == "failed" for r in qualities["rows"]
        ):
            raise ValueError("missing inputs or failed fatal quality check")
        audit[pipeline] = {
            "pipeline_run_id": build["pipeline_run_id"],
            **row,
            "snapshot_refs": len(refs["rows"]),
            "quality_results": len(qualities["rows"]),
            "lineage_edges": len(lineage["rows"]),
            "policy_dq_tables": list(dq_tables),
        }
        print(f"PASS Trino audit, DQ and snapshot lineage: {pipeline}", flush=True)
    if snapshots() != expected:
        raise ValueError("snapshots changed while acceptance queries were running")
    return {
        "status": "passed",
        "checked_at": datetime.now(UTC).isoformat(),
        "catalog": catalog.name,
        "trino_catalog": "lakehouse",
        "mode": "read-only",
        "snapshots_unchanged": True,
        "snapshots": expected,
        "metrics": metrics,
        "metrics_query_id": result["query_id"],
        "metrics_sql": sql,
        "audit": audit,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", default="http://trino:8080")
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=Path("/opt/flashflood"))
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    try:
        baseline = json.loads(args.baseline.read_text())
        report = run(args.server, baseline, root=args.root)
    except Exception as error:
        args.output.write_text(
            json.dumps(
                {"status": "failed", "error_type": type(error).__name__, "message": str(error)},
                indent=2,
            )
            + "\n"
        )
        raise
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(f"PASS Trino acceptance: {args.output}", flush=True)


if __name__ == "__main__":
    main()
