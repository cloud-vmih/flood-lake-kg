import json
import logging
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from time import sleep

import pytest

from flashflood_data.pipelines.static_landing.models import SourceObjectRow
from flashflood_data.pipelines.weather_ingest.bronze import WeatherBronzeService
from flashflood_data.shared.quality import DataQualityBlock


class Inventory:
    def __init__(self, *rows: SourceObjectRow) -> None:
        self.rows = rows

    def available_objects(self, source_id: str, *, object_ids=None):
        return tuple(
            row for row in self.rows
            if source_id == row.source_id and (object_ids is None or row.object_id in object_ids)
        )


class ObjectStore:
    def __init__(self, payloads: bytes | dict[str, bytes]) -> None:
        self.payloads = (
            {"raw/weather/raw-1.json": payloads} if isinstance(payloads, bytes) else payloads
        )

    def download(self, key: str, local_path: Path) -> None:
        local_path.write_bytes(self.payloads[key])


class Writer:
    def __init__(self) -> None:
        self.rows = []
        self.commits = 0
        self.quarantine: dict[str, dict[str, dict[str, object]]] = {}

    def published_weather_objects(self, parser_version: str):
        return {row["object_id"] for row in self.rows if row["parser_version"] == parser_version}

    def replace_object_batches(self, identifier, object_id, batches):
        assert identifier == ("bronze", "weather_raster_slice")
        incoming = [row for batch in batches for row in batch]
        assert all(row["object_id"] == object_id for row in incoming)
        self.rows = [row for row in self.rows if row["object_id"] != object_id] + incoming
        self.commits += 1
        return 16 + self.commits, len(incoming)

    def replace_objects_rows(self, identifier, object_ids, rows):
        assert identifier == ("bronze", "weather_raster_slice")
        incoming = list(rows)
        assert {row["object_id"] for row in incoming} == set(object_ids)
        self.rows = [row for row in self.rows if row["object_id"] not in set(object_ids)] + incoming
        self.commits += 1
        return 16 + self.commits

    def replace_object_partitions(self, identifier, accepted_by_object, blocked_object_ids):
        assert identifier == ("bronze", "weather_raster_slice")
        replaced = set(accepted_by_object) | set(blocked_object_ids)
        incoming = [row for object_rows in accepted_by_object.values() for row in object_rows]
        assert all(row["object_id"] in accepted_by_object for row in incoming)
        self.rows = [row for row in self.rows if row["object_id"] not in replaced] + incoming
        self.commits += 1
        return 16 + self.commits

    def upsert_quarantine_rows(self, identifier, key_fields, rows):
        target = self.quarantine.setdefault(identifier[1], {})
        for row in rows:
            target[str(row[key_fields[0]])] = dict(row)
        return len(target)

    def source_grid_indices(self, source_id, source_grid_version, spatial_scope_id):
        assert (source_id, source_grid_version, spatial_scope_id) == (
            "ifs_openmeteo",
            "grid-v1",
            "sonla-scope-v1",
        )
        return {121}


class Meta:
    meta_namespace = "meta"

    def __init__(self) -> None:
        self.runs = []
        self.lineage = []
        self.qualities = []
        self.snapshot_refs = []

    def record_run(self, row):
        self.runs.append(row)
        return 1

    def record_snapshot_ref(self, **row):
        self.snapshot_refs.append(row)
        return 1

    def record_quality(self, **row):
        return 1

    def record_qualities(self, rows):
        requested = list(rows)
        key_fields = (
            "pipeline_run_id",
            "check_phase",
            "dataset_id",
            "rule_id",
            "rule_version",
            "scope_key",
        )
        keys = [tuple(row[field] for field in key_fields) for row in requested]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate requested key in quality_results")
        self.qualities.extend(requested)
        return len(requested)

    def record_lineage(self, **row):
        self.lineage.append(row)
        return "edge"

    def record_lineages(self, rows):
        requested = list(rows)
        self.lineage.extend(requested)
        return tuple(f"edge-{row['input_object_id']}" for row in requested)


class Lifecycle:
    def __init__(self) -> None:
        self.evidence = []

    def expired_object_ids(self, object_ids):
        return set()

    def mark_bronze_evidence(
        self, object_id, snapshot_id, quality_status, lineage_edge_id, checked_at
    ):
        self.evidence.append((object_id, snapshot_id, quality_status, lineage_edge_id, checked_at))
        return 1

    def mark_bronze_evidence_many(self, entries):
        requested = list(entries)
        self.evidence.extend(requested)
        return 1


def _raw_row(
    payload: bytes,
    *,
    object_id: str = "raw-1",
    source_revision: int = 3,
    variables: tuple[str, ...] = ("precipitation",),
) -> SourceObjectRow:
    now = datetime(2026, 9, 1, 2, tzinfo=UTC)
    selection = {
        "stream_id": "hres_single_runs",
        "window_start": "2026-09-01T00:00:00Z",
        "window_end": "2026-09-01T06:00:00Z",
        "variables": list(variables),
        "source_cycle_id": "20260901T0000Z",
        "source_revision": source_revision,
        "source_grid_version": "grid-v1",
        "spatial_scope_id": "sonla-scope-v1",
        "cell_count": 1,
        "options": {},
    }
    return SourceObjectRow(
        object_id=object_id,
        asset_id=f"cycle-{source_revision}",
        source_id="ifs_openmeteo",
        source_version="v1",
        source_type="dynamic",
        product="ecmwf_ifs",
        object_uri=f"s3://raw/weather/{object_id}.json",
        manifest_uri=f"s3://raw/weather/{object_id}.json.manifest.json",
        media_type="application/json",
        size_bytes=len(payload),
        checksum=sha256(payload).hexdigest(),
        source_uri="https://example.test",
        model_run_time="2026-09-01T00:00:00Z",
        valid_time="2026-09-01T00:00:00Z",
        available_at="2026-09-01T01:00:00Z",
        retrieved_at=now,
        first_seen_at=now,
        ingest_run_id="landing",
        selection_json=json.dumps(selection),
    )


@pytest.mark.parametrize("missing_hour", [False, True])
def test_ifs_live_bronze_requires_only_applicable_variables_at_day_boundaries(
    tmp_path: Path, missing_hour: bool,
) -> None:
    cycle = datetime(2026, 9, 1, tzinfo=UTC)
    hours = [cycle + timedelta(hours=offset) for offset in range(18)]
    if missing_hour:
        del hours[7]
    variables = ("precipitation", "soil_moisture_0_to_7cm", "runoff")
    payload = json.dumps(
        {
            "source_cycle_id": "20260901T0000Z",
            "model_run_time": "2026-09-01T00:00:00Z",
            "responses": [{
                "cell_index": 121,
                "hourly": {
                    "time": [hour.isoformat() for hour in hours],
                    "precipitation": [None] + [2.0] * (len(hours) - 1),
                    "soil_moisture_0_to_7cm": [0.25] * (len(hours) - 1) + [None],
                    "runoff": [None] * len(hours),
                },
                "hourly_units": {
                    "precipitation": "mm", "soil_moisture_0_to_7cm": "m³/m³", "runoff": "mm",
                },
            }],
        }
    ).encode()
    row = _raw_row(payload, variables=variables)
    selection = json.loads(row.selection_json)
    selection.update(
        stream_id="hres_live_day",
        options={
            "day_start_utc": "2026-08-31T17:00:00Z",
            "day_end_utc": "2026-09-01T17:00:00Z",
            "forecast_hours": 18,
        },
    )
    row = row.model_copy(update={"selection_json": json.dumps(selection)})
    writer = Writer()
    meta = Meta()
    service = WeatherBronzeService(
        inventory=Inventory(row),
        object_store=ObjectStore(payload),
        writer=writer,
        meta=meta,
        lifecycle=Lifecycle(),
        raw_bucket="raw",
        staging_root=tmp_path,
    )

    if missing_hour:
        with pytest.raises(DataQualityBlock):
            service.process_batch("ifs_openmeteo", (row.object_id,), run_id="live", parser_version="v1")
        finding = next(row for row in meta.qualities if row["rule_id"] == "object_required_variables")
        assert finding["status"] == "failed"
        assert writer.rows == []
        return

    result = service.process_batch(
        "ifs_openmeteo", (row.object_id,), run_id="live", parser_version="v1",
    )
    assert result["status"] == "succeeded_with_warning"
    assert len(writer.rows) == 51
    assert {row["variable"] for row in writer.rows if row["valid_time"] == hours[0]} == {
        "soil_moisture_0_to_7cm",
    }
    assert {row["variable"] for row in writer.rows if row["valid_time"] == hours[-1]} == {
        "precipitation", "runoff",
    }
    assert any(row["variable"] == "runoff" and row["values"] == [None] for row in writer.rows)


def test_weather_bronze_discovers_then_parses_registered_raw_object(tmp_path: Path) -> None:
    payload = json.dumps(
        {
            "source_cycle_id": "20260901T0000Z",
            "model_run_time": "2026-09-01T00:00:00Z",
            "responses": [
                {
                    "latitude": 21.5,
                    "longitude": 104.0,
                    "cell_index": 121,
                    "hourly": {"time": ["2026-09-01T01:00"], "precipitation": [2.5]},
                    "hourly_units": {"precipitation": "mm"},
                }
            ],
        }
    ).encode()
    row = _raw_row(payload)
    writer = Writer()
    meta = Meta()
    lifecycle = Lifecycle()
    service = WeatherBronzeService(
        inventory=Inventory(row),
        object_store=ObjectStore(payload),
        writer=writer,
        meta=meta,
        lifecycle=lifecycle,
        raw_bucket="raw",
        staging_root=tmp_path,
    )

    assert service.discover("ifs_openmeteo", parser_version="ifs-v1") == ("raw-1",)
    result = service.process_object(
        "ifs_openmeteo", "raw-1", run_id="airflow-run", parser_version="ifs-v1"
    )

    assert result["status"] == "succeeded"
    assert result["row_count"] == 1
    assert writer.rows[0]["values"] == [2.5]
    assert writer.rows[0]["cell_indices"] == [121]
    assert service.discover("ifs_openmeteo", parser_version="ifs-v1") == ()
    assert meta.runs[-1]["status"] == "succeeded"
    assert meta.lineage[-1]["input_object_id"] == "raw-1"
    assert lifecycle.evidence[0][:4] == ("raw-1", 17, "passed", "edge-raw-1")
    assert writer.commits == 1


def test_weather_bronze_quarantines_object_when_every_slice_is_rejected(tmp_path: Path) -> None:
    payload = json.dumps(
        {
            "responses": [
                {
                    "latitude": 21.5,
                    "longitude": 104.0,
                    "cell_index": 121,
                    "hourly": {"time": ["2026-09-01T01:00"], "precipitation": [-1.0]},
                    "hourly_units": {"precipitation": "mm"},
                }
            ]
        }
    ).encode()
    row = _raw_row(payload)
    writer = Writer()
    meta = Meta()
    service = WeatherBronzeService(
        inventory=Inventory(row),
        object_store=ObjectStore(payload),
        writer=writer,
        meta=meta,
        lifecycle=Lifecycle(),
        raw_bucket="raw",
        staging_root=tmp_path,
    )

    with pytest.raises(DataQualityBlock, match="blocked every object"):
        service.process_object(
            "ifs_openmeteo", "raw-1", run_id="airflow-run", parser_version="ifs-v1"
        )

    assert writer.rows == []
    assert meta.runs[-1]["status"] == "failed_data_quality"
    assert "phase_seconds" in json.loads(meta.runs[-1]["metrics_json"])
    assert len(writer.quarantine["rejected_rows"]) == 1
    assert len(writer.quarantine["rejected_objects"]) == 1


def test_revised_raw_object_remains_beside_previous_revision(tmp_path: Path) -> None:
    def payload(value: float) -> bytes:
        return json.dumps(
            {
                "responses": [
                    {
                        "latitude": 21.5,
                        "longitude": 104.0,
                        "cell_index": 121,
                        "hourly": {
                            "time": ["2026-09-01T01:00"],
                            "precipitation": [value],
                        },
                        "hourly_units": {"precipitation": "mm"},
                    }
                ]
            }
        ).encode()

    old_payload = payload(2.5)
    revised_payload = payload(3.5)
    old = _raw_row(old_payload, object_id="raw-1", source_revision=3)
    revised = _raw_row(revised_payload, object_id="raw-2", source_revision=4)
    writer = Writer()
    service = WeatherBronzeService(
        inventory=Inventory(old, revised),
        object_store=ObjectStore(
            {
                "raw/weather/raw-1.json": old_payload,
                "raw/weather/raw-2.json": revised_payload,
            }
        ),
        writer=writer,
        meta=Meta(),
        lifecycle=Lifecycle(),
        raw_bucket="raw",
        staging_root=tmp_path,
    )

    service.process_object("ifs_openmeteo", "raw-1", run_id="run-old", parser_version="ifs-v1")
    service.process_object("ifs_openmeteo", "raw-2", run_id="run-new", parser_version="ifs-v1")

    assert {row["object_id"] for row in writer.rows} == {"raw-1", "raw-2"}
    assert {row["source_revision"] for row in writer.rows} == {3, 4}
    assert writer.commits == 2


def test_weather_bronze_batch_commits_multiple_objects_once_with_per_object_evidence(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class SlowObjectStore(ObjectStore):
        def download(self, key: str, local_path: Path) -> None:
            sleep(0.01)
            super().download(key, local_path)

    def payload(value: float) -> bytes:
        return json.dumps(
            {
                "responses": [
                    {
                        "latitude": 21.5,
                        "longitude": 104.0,
                        "cell_index": 121,
                        "hourly": {
                            "time": ["2026-09-01T01:00"],
                            "precipitation": [value],
                        },
                        "hourly_units": {"precipitation": "mm"},
                    }
                ]
            }
        ).encode()

    first_payload = payload(2.5)
    second_payload = payload(3.5)
    first = _raw_row(first_payload, object_id="raw-1", source_revision=3)
    second = _raw_row(second_payload, object_id="raw-2", source_revision=4)
    writer = Writer()
    meta = Meta()
    lifecycle = Lifecycle()
    service = WeatherBronzeService(
        inventory=Inventory(first, second),
        object_store=SlowObjectStore(
            {
                "raw/weather/raw-1.json": first_payload,
                "raw/weather/raw-2.json": second_payload,
            }
        ),
        writer=writer,
        meta=meta,
        lifecycle=lifecycle,
        raw_bucket="raw",
        staging_root=tmp_path,
    )

    with caplog.at_level(logging.INFO, logger="flashflood_data.pipelines.weather_ingest.bronze"):
        result = service.process_batch(
            "ifs_openmeteo",
            ("raw-1", "raw-2"),
            run_id="airflow-run",
            parser_version="ifs-v1",
        )

    assert result["status"] == "succeeded"
    assert result["object_ids"] == ["raw-1", "raw-2"]
    assert result["row_count"] == 2
    assert writer.commits == 1
    assert {row["input_object_id"] for row in meta.lineage} == {"raw-1", "raw-2"}
    assert {entry[0] for entry in lifecycle.evidence} == {"raw-1", "raw-2"}
    metrics = json.loads(meta.runs[-1]["metrics_json"])
    assert metrics["object_count"] == 2
    assert metrics["quality_result_count"] == len(meta.qualities)
    assert set(metrics["phase_seconds"]) == {
        "inventory_lookup",
        "source_grid_lookup",
        "raw_download",
        "checksum",
        "parse",
        "quality",
        "precommit_audit",
        "bronze_commit",
        "postcommit_audit",
        "audit_snapshot_ref",
        "audit_quality_results",
        "audit_lineage_edges",
        "audit_lifecycle_evidence",
    }
    assert all(seconds >= 0 for seconds in metrics["phase_seconds"].values())
    assert metrics["phase_seconds"]["raw_download"] >= 0.02
    assert "weather_bronze_phase_timings" in caplog.text


def test_weather_bronze_batch_commits_valid_object_and_quarantines_invalid_object(
    tmp_path: Path,
) -> None:
    def payload(value: float) -> bytes:
        return json.dumps(
            {
                "responses": [
                    {
                        "cell_index": 121,
                        "hourly": {
                            "time": ["2026-09-01T01:00"],
                            "precipitation": [value],
                        },
                        "hourly_units": {"precipitation": "mm"},
                    }
                ]
            }
        ).encode()

    valid_payload = payload(2.5)
    invalid_payload = payload(-1.0)
    valid = _raw_row(valid_payload, object_id="raw-1", source_revision=3)
    invalid = _raw_row(invalid_payload, object_id="raw-2", source_revision=4)
    writer = Writer()
    meta = Meta()
    lifecycle = Lifecycle()
    service = WeatherBronzeService(
        inventory=Inventory(valid, invalid),
        object_store=ObjectStore(
            {
                "raw/weather/raw-1.json": valid_payload,
                "raw/weather/raw-2.json": invalid_payload,
            }
        ),
        writer=writer,
        meta=meta,
        lifecycle=lifecycle,
        raw_bucket="raw",
        staging_root=tmp_path,
    )

    result = service.process_batch(
        "ifs_openmeteo",
        ("raw-1", "raw-2"),
        run_id="airflow-run",
        parser_version="ifs-v1",
    )

    assert result["status"] == "succeeded_with_warning"
    assert result["object_ids"] == ["raw-1"]
    assert result["blocked_object_ids"] == ["raw-2"]
    assert writer.commits == 1
    assert {row["object_id"] for row in writer.rows} == {"raw-1"}
    assert len(writer.quarantine["rejected_rows"]) == 1
    assert len(writer.quarantine["rejected_objects"]) == 1
    assert {row["input_object_id"] for row in meta.lineage} == {"raw-1"}
    assert {entry[0] for entry in lifecycle.evidence} == {"raw-1"}


def test_weather_bronze_keeps_valid_slice_but_retains_raw_when_one_slice_is_rejected(
    tmp_path: Path,
) -> None:
    payload = json.dumps(
        {
            "responses": [
                {
                    "cell_index": 121,
                    "hourly": {
                        "time": ["2026-09-01T01:00"],
                        "precipitation": [-1.0],
                        "soil_moisture_0_to_7cm": [0.25],
                    },
                    "hourly_units": {
                        "precipitation": "mm",
                        "soil_moisture_0_to_7cm": "m3/m3",
                    },
                }
            ]
        }
    ).encode()
    row = _raw_row(
        payload,
        variables=("precipitation", "soil_moisture_0_to_7cm"),
    )
    writer = Writer()
    lifecycle = Lifecycle()
    service = WeatherBronzeService(
        inventory=Inventory(row),
        object_store=ObjectStore(payload),
        writer=writer,
        meta=Meta(),
        lifecycle=lifecycle,
        raw_bucket="raw",
        staging_root=tmp_path,
    )

    result = service.process_object(
        "ifs_openmeteo", "raw-1", run_id="airflow-run", parser_version="ifs-v1"
    )

    assert result["status"] == "succeeded_with_warning"
    assert result["row_count"] == 1
    assert writer.rows[0]["variable"] == "soil_moisture_0_to_7cm"
    assert len(writer.quarantine["rejected_rows"]) == 1
    assert lifecycle.evidence[0][2] == "failed"


def test_legacy_request_stays_valid_when_registry_later_gains_cells(tmp_path):
    payload = json.dumps(
        {
            "responses": [
                {
                    "cell_index": 121,
                    "hourly": {"time": ["2026-09-01T01:00"], "precipitation": [2.5]},
                    "hourly_units": {"precipitation": "mm"},
                }
            ]
        }
    ).encode()

    class ExpandedGridWriter(Writer):
        def source_grid_indices(self, *args):
            return {121, 122}

    writer = ExpandedGridWriter()
    service = WeatherBronzeService(
        inventory=Inventory(_raw_row(payload)),
        object_store=ObjectStore(payload),
        writer=writer,
        meta=Meta(),
        lifecycle=Lifecycle(),
        raw_bucket="raw",
        staging_root=tmp_path,
    )
    result = service.process_object("ifs_openmeteo", "raw-1", run_id="legacy", parser_version="v1")
    assert result["status"] == "succeeded"
    assert writer.rows[0]["cell_indices"] == [121]


def test_scoped_repair_retry_recovers_after_postcommit_audit_failure(tmp_path):
    from flashflood_data.pipelines.weather_ingest.grids import cell_selection_digest

    payload = json.dumps(
        {
            "responses": [
                {
                    "cell_index": 121,
                    "hourly": {"time": ["2026-09-01T01:00"], "precipitation": [2.5]},
                    "hourly_units": {"precipitation": "mm"},
                }
            ]
        }
    ).encode()
    raw = _raw_row(payload)
    selection = json.loads(raw.selection_json)
    selection.update(
        cell_indices=[121], cell_selection_digest=cell_selection_digest("grid-v1", [121])
    )
    raw = raw.model_copy(update={"selection_json": json.dumps(selection)})

    class FailOnceMeta(Meta):
        def record_qualities(self, rows):
            super().record_qualities(rows)  # Enforce the actual keyed-store contract.
            if not hasattr(self, "failed_once"):
                self.failed_once = True
                raise RuntimeError("postcommit audit unavailable")
            return len(rows)

    writer, meta, lifecycle = Writer(), FailOnceMeta(), Lifecycle()
    service = WeatherBronzeService(
        inventory=Inventory(raw),
        object_store=ObjectStore(payload),
        writer=writer,
        meta=meta,
        lifecycle=lifecycle,
        raw_bucket="raw",
        staging_root=tmp_path,
    )
    with pytest.raises(RuntimeError, match="postcommit audit unavailable"):
        service.process_object("ifs_openmeteo", raw.object_id, run_id="repair", parser_version="v1")
    assert len(writer.rows) == 1
    assert lifecycle.evidence == []
    result = service.process_object(
        "ifs_openmeteo", raw.object_id, run_id="repair", parser_version="v1"
    )
    assert result["status"] == "succeeded"
    assert len(writer.rows) == 1
    assert len(lifecycle.evidence) == 1
    object_rules = {row["rule_id"] for row in meta.qualities if row["scope_key"] == raw.object_id}
    assert {"object_readable", "object_required_variables"} <= object_rules


@pytest.mark.parametrize("missing_table", [False, True])
def test_publication_evidence_is_read_only_and_filters_every_table(tmp_path, missing_table):
    from types import SimpleNamespace

    from pyiceberg.exceptions import NoSuchTableError

    calls = []
    records = {
        "lineage_edges": [
            {
                "pipeline_run_id": "run",
                "input_kind": "raw_object",
                "input_object_id": "target",
                "output_table": "flood_lakehouse.bronze.weather_raster_slice",
                "mapping_version": "v1",
            }
        ],
        "pipeline_runs": [
            {
                "pipeline_run_id": "run",
                "status": "succeeded",
                "published_at": datetime(2026, 1, 1, tzinfo=UTC),
            }
        ],
        "weather_raster_slice": [{"object_id": "target", "parser_version": "v1"}],
    }

    class Table:
        def __init__(self, name):
            self.name = name

        def refresh(self):
            pass

        def scan(self, *, row_filter, selected_fields):
            calls.append((self.name, str(row_filter), selected_fields))
            return SimpleNamespace(
                to_arrow=lambda: SimpleNamespace(to_pylist=lambda: records[self.name])
            )

    class Catalog:
        def load_table(self, identifier):
            if missing_table:
                raise NoSuchTableError("fixture")
            return Table(identifier[1])

    class StrictReadOnlyStore:
        catalog = Catalog()

        def ensure_table(self, *args):
            pytest.fail("read-only evidence must never create tables")

    service = WeatherBronzeService(
        inventory=None,
        object_store=None,
        writer=StrictReadOnlyStore(),
        meta=SimpleNamespace(),
        lifecycle=None,
        raw_bucket="raw",
        staging_root=tmp_path,
    )
    result = service.published_object_ids(("target",), "v1")
    assert result == (set() if missing_table else {"target"})
    if not missing_table:
        assert [name for name, _, _ in calls] == [
            "lineage_edges",
            "pipeline_runs",
            "weather_raster_slice",
        ]
        assert "target" in calls[0][1] and "run" in calls[1][1] and "target" in calls[2][1]
