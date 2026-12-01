"""Raw immutability and Bronze commit/audit repair for historical workbooks."""

import hashlib
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from flashflood_data.pipelines.flood_events.historical_ingest import (
    HistoricalEventIngest,
    HistoricalIngestConfig,
)

ROOT = Path(__file__).resolve().parents[4]


class Objects:
    def __init__(self):
        self.data = {}

    def exists(self, key):
        return key in self.data

    def read(self, key):
        return self.data[key]

    def size(self, key):
        return len(self.data[key])

    def sha256(self, key):
        return hashlib.sha256(self.data[key]).hexdigest()

    def upload(self, path, key, metadata):
        self.data[key] = path.read_bytes()

    def download(self, key, path):
        path.write_bytes(self.data[key])

    def copy(self, source, target):
        self.data[target] = self.data[source]

    def delete(self, key):
        del self.data[key]


class Table:
    snapshot = None

    def refresh(self):
        pass

    def current_snapshot(self):
        return SimpleNamespace(snapshot_id=self.snapshot) if self.snapshot else None

    def scan(self):
        return SimpleNamespace(plan_files=lambda: ["file"])


class Tables:
    catalog = SimpleNamespace(name="fixture")

    def __init__(self):
        self.target = Table()
        self.rows, self.runs = [], {}

    def ensure_table(self, identifier):
        return self.target

    def get_meta_row(self, identifier, key):
        return self.runs.get(key["pipeline_run_id"]) if "pipeline_run_id" in key else None

    def replace_object_rows(self, identifier, object_id, rows):
        normalized = [{k: v for k, v in row.items() if k != "ingest_run_id"} for row in rows]
        if normalized != self.rows:
            self.target.snapshot = (self.target.snapshot or 0) + 1
            self.rows = normalized
        return self.target.snapshot


class Meta:
    def __init__(self, tables):
        self.tables, self.fail_once = tables, False
        self.attempts = []

    def record_run(self, row):
        self.tables.runs[row["pipeline_run_id"]] = row

    def record_attempt(self, **kwargs):
        self.attempts.append(kwargs)

    def register_dataset(self, row):
        pass

    def register_source(self, row):
        pass

    def record_snapshot_refs(self, rows):
        pass

    def record_qualities(self, rows):
        if self.fail_once:
            self.fail_once = False
            raise OSError("injected audit crash")

    def record_lineages(self, rows):
        return ()


class Inventory:
    table = SimpleNamespace(current_snapshot=lambda: SimpleNamespace(snapshot_id=12))

    def __init__(self):
        self.rows = {}

    def register_many(self, rows):
        for row in rows:
            previous = self.rows.setdefault(row.object_id, row)
            assert previous == row
        return SimpleNamespace(snapshot_id=12)

    def available_objects(self, source_id, object_ids):
        return [r for k, r in self.rows.items() if k in object_ids and r.source_id == source_id]


@pytest.fixture
def service(tmp_path):
    for relative in ("config/quality/bronze_historical_events.yaml", "config/shared/metadata.yaml"):
        output = tmp_path / relative
        output.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / relative, output)
    pd.DataFrame(
        [
            {"STT": 1, "Ngày xảy ra": "12/8/2026", "Mô tả ngắn": "Lũ xảy ra tại xã A."},
            {"STT": "Ghi chú phạm vi", "Ngày xảy ra": None, "Mô tả ngắn": None},
        ]
    ).to_excel(tmp_path / "events.xlsx", index=False)
    tables = Tables()
    config = HistoricalIngestConfig(
        source_id="historical_flood_evidence_2020_2026",
        source_version="2026-08-14",
        asset_id="workbook",
        license_id="project",
        workbook="events.xlsx",
        parser_version="historical-v1",
    )
    quarantine = SimpleNamespace(rejections=[])
    quarantine.reject_object = lambda rejection: quarantine.rejections.append(rejection)
    return HistoricalEventIngest(
        root=tmp_path,
        config=config,
        inventory=Inventory(),
        object_store=Objects(),
        table_store=tables,
        meta=Meta(tables),
        quarantine=quarantine,
    )


def test_raw_retry_preserves_bytes_manifest_inventory_identity_and_bronze_snapshot(service):
    preview = service.plan()
    assert not service.objects.data and not service.inventory.rows
    first = service.land(run_id="land-1")
    original_bytes = dict(service.objects.data)
    assert service.land(run_id="land-2")["raw_reused"]
    assert service.objects.data == original_bytes and len(service.inventory.rows) == 1
    result = service.bronze(first["object_id"], run_id="parse-1")
    assert result["source_rows"] == 2 and result["non_event_rows"] == 1
    retry = service.bronze(preview["object_id"], run_id="parse-2")
    assert retry["status"] == "skipped" and retry["snapshot_id"] == result["snapshot_id"]


def test_post_commit_audit_failure_retries_without_another_bronze_commit(service):
    landed = service.land(run_id="land-1")
    service.meta.fail_once = True
    with pytest.raises(OSError, match="audit crash"):
        service.bronze(landed["object_id"], run_id="parse-1")
    snapshot = service.tables.target.snapshot
    repaired = service.bronze(landed["object_id"], run_id="parse-2")
    assert repaired["snapshot_id"] == snapshot and len(service.tables.rows) == 2
    assert service.bronze(landed["object_id"], run_id="parse-3")["status"] == "skipped"


def test_failed_raw_upload_records_attempt_and_never_registers_an_object(service, monkeypatch):
    def fail_upload(*args, **kwargs):
        raise OSError("injected Raw upload failure")

    monkeypatch.setattr(service.objects, "upload", fail_upload)
    with pytest.raises(OSError, match="upload failure"):
        service.land(run_id="failed-landing")
    assert [attempt["status"] for attempt in service.meta.attempts] == ["running", "failed"]
    assert service.meta.attempts[-1]["error_code"] == "historical_oserror"
    assert service.inventory.rows == {} and service.tables.rows == []


@pytest.mark.parametrize("corrupt_manifest", [False, True])
def test_corrupt_raw_or_manifest_blocks_bronze_publication(service, corrupt_manifest):
    landed = service.land(run_id="land-1")
    row = service.inventory.rows[landed["object_id"]]
    if corrupt_manifest:
        key = row.manifest_uri.removeprefix("s3://")
        payload = json.loads(service.objects.data[key])
        payload["checksum"] = "invalid"
        service.objects.data[key] = json.dumps(payload).encode()
    else:
        service.objects.data[row.object_uri.removeprefix("s3://")] = b"corrupted"
    with pytest.raises(ValueError, match="checksum|manifest"):
        service.bronze(row.object_id, run_id="parse-1")
    assert service.tables.rows == [] and service.tables.target.snapshot is None
    assert list(service.tables.runs.values())[-1]["status"] == "failed"
    assert service.quarantine.rejections[0].rule_id == "historical_raw_integrity"
