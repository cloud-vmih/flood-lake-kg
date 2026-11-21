"""Pin completed upstream outputs and repair an audit failure after committed output."""

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyiceberg.exceptions import NoSuchTableError

from flashflood_data.pipelines.flood_events.config import flood_config_hash
from flashflood_data.pipelines.flood_events.runtime import FloodSilverRuntime
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.spark.models import PublishedSnapshot, SparkApplicationResult
from flashflood_data.shared.spark.quality import quality_rows

ROOT = Path(__file__).resolve().parents[4]


class Table:
    def __init__(self, snapshot=None, rows=()):
        self.snapshot, self.rows = snapshot, list(rows)

    def refresh(self):
        pass

    def current_snapshot(self):
        return SimpleNamespace(snapshot_id=self.snapshot) if self.snapshot else None

    def snapshot_by_id(self, snapshot_id):
        return SimpleNamespace(snapshot_id=snapshot_id)

    def scan(self, **kwargs):
        return self

    def to_arrow(self):
        return self

    def to_pylist(self):
        return self.rows


class Catalog:
    name = "fixture"

    def __init__(self):
        self.tables = {
            ("bronze", "historical_event_raw"): Table(11),
            ("meta", "source_objects"): Table(12),
            ("bronze", "news_article_raw"): Table(),
            ("bronze", "admin_boundary_raw"): Table(13),
            ("silver", "source_document"): Table(101),
            ("silver", "flood_event_mention"): Table(102),
            ("silver", "dim_basin"): Table(14),
        }

    def load_table(self, key):
        if key not in self.tables:
            raise NoSuchTableError(str(key))
        return self.tables[key]


class Tables:
    def __init__(self, catalog):
        self.catalog = catalog

    def ensure_table(self, key):
        return self.catalog.tables.setdefault(key, Table())


class Meta:
    def __init__(self):
        self.runs = []
        self.fail_once = False

    def register_dataset(self, row):
        pass

    def record_run(self, row):
        self.runs.append(row)

    def record_snapshot_refs(self, rows):
        pass

    def record_qualities(self, rows):
        if self.fail_once:
            self.fail_once = False
            raise OSError("crash after output commit before quality audit")

    def record_lineages(self, rows):
        return ()


def setup():
    catalog = Catalog()
    objects = SimpleNamespace(payload=b"", read=lambda key: objects.payload)
    meta = Meta()

    class Submitter:
        def submit(self, request):
            outputs = (
                PublishedSnapshot("silver.source_document", 101, 2, 1),
                PublishedSnapshot("silver.flood_event_mention", 102, 2, 1),
            )
            quality = quality_rows(
                [QualityFinding("mention_evidence_valid", "passed", "reject", 0, 0)],
                pipeline_run_id=request.pipeline_run_id,
                dataset_id="silver.flood_event_mention",
                checked_at=datetime.now(UTC),
            )
            objects.payload = json.dumps(
                {
                    "application_id": request.application_id,
                    "pipeline_run_id": request.pipeline_run_id,
                    "build_signature": request.build_signature,
                    "outputs": [o.__dict__ for o in outputs],
                    "quality_rows": [
                        {**r, "checked_at": r["checked_at"].isoformat()} for r in quality
                    ],
                }
            ).encode()
            return SparkApplicationResult(
                request.application_id, "succeeded", request.output_manifest_uri, outputs
            )

    runtime = FloodSilverRuntime(
        catalog=catalog,
        object_store=objects,
        submitter=Submitter(),
        root=ROOT,
        meta=meta,
        table_store=Tables(catalog),
    )
    return runtime, catalog, meta


def test_optional_empty_news_does_not_block_historical_source_and_missing_output_repairs():
    runtime, catalog, _ = setup()
    first = runtime.plan("flood_event_mentions")
    assert first["action"] == "build"
    assert not any(p["table"] == "bronze.news_article_raw" for p in first["snapshots"])
    runs = catalog.tables[("meta", "pipeline_runs")]
    runs.rows = [
        {
            "job_name": "flood_event_mentions",
            "status": "succeeded",
            "metrics_json": json.dumps(
                {
                    "build_signature": first["build_signature"],
                    "output_snapshots": {
                        "silver.source_document": 101,
                        "silver.flood_event_mention": 102,
                    },
                }
            ),
        }
    ]
    assert runtime.plan("flood_event_mentions")["action"] == "skip"
    catalog.tables[("silver", "flood_event_mention")].snapshot = None
    assert runtime.plan("flood_event_mentions")["action"] == "repair"


def test_events_use_completed_pair_instead_of_half_published_current_tables():
    runtime, catalog, _ = setup()
    config_hash = flood_config_hash(runtime.mentions, runtime.events, ROOT, "flood_event_mentions")
    catalog.tables[("meta", "pipeline_runs")] = Table(
        rows=[
            {
                "job_name": "flood_event_mentions",
                "status": "succeeded",
                "pipeline_run_id": "completed",
                "config_hash": config_hash,
                "finished_at": "2026-10-01",
                "metrics_json": json.dumps(
                    {
                        "output_snapshots": {
                            "silver.source_document": 91,
                            "silver.flood_event_mention": 92,
                        }
                    }
                ),
            }
        ]
    )
    catalog.tables[("meta", "table_snapshot_ref")] = Table(
        rows=[
            {"role": "input", "table_name": "bronze.admin_boundary_raw", "iceberg_snapshot_id": 9}
        ]
    )
    pins = {p.table: p.snapshot_id for p in runtime._completed_mention_inputs()}
    assert pins == {
        "silver.source_document": 91,
        "silver.flood_event_mention": 92,
        "bronze.admin_boundary_raw": 9,
    }


def test_retry_after_audit_failure_uses_same_run_and_committed_output_identity():
    runtime, _, meta = setup()
    plan = runtime.plan("flood_event_mentions")
    meta.fail_once = True
    with pytest.raises(OSError, match="after output commit"):
        runtime.execute(plan, orchestrator_run_id="attempt1")
    assert meta.runs[-1]["status"] == "failed"
    result = runtime.execute(plan, orchestrator_run_id="attempt2")
    assert result["status"] == "succeeded"
    assert meta.runs[-1]["status"] == "succeeded"
    assert {r["pipeline_run_id"] for r in meta.runs} == {plan["pipeline_run_id"]}


def test_same_snapshots_in_different_catalogs_have_different_build_identity():
    first, _, _ = setup()
    second, catalog, _ = setup()
    catalog.name = "review_catalog"
    a = first.plan("flood_event_mentions")
    b = second.plan("flood_event_mentions")
    assert a["snapshots"] == b["snapshots"]
    assert a["build_signature"] != b["build_signature"]
    assert b["catalog_name"] == "review_catalog"
