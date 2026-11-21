"""Domain stage locations must agree with Polaris namespace policy and shared manifests."""

import hashlib
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from flashflood_data.pipelines.flood_events.staging import stage_frame
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.staging import StagingConflict


class MemoryStore:
    def __init__(self):
        self.data = {}

    def exists(self, key):
        return key in self.data

    def read(self, key):
        return self.data[key]

    def sha256(self, key):
        return hashlib.sha256(self.read(key)).hexdigest()

    def upload(self, path, key, metadata):
        self.data[key] = path.read_bytes()


class Frame:
    rdd = SimpleNamespace(
        mapPartitions=lambda fn: SimpleNamespace(take=lambda n: list(fn(iter([{}])))[:n])
    )
    schema = SimpleNamespace(toDDL=lambda: "id STRING", json=lambda: '{"fields":["id"]}')

    def limit(self, _):
        return self

    def count(self):
        return 1

    def writeTo(self, name):
        self.target = name
        return self

    def overwritePartitions(self):
        self.writes = getattr(self, "writes", 0) + 1


class Spark:
    def __init__(self, frame, uri):
        self.frame, self.uri, self.statements = frame, uri, []

    def sql(self, query):
        self.statements.append(query)
        result = [{"file_path": self.uri, "record_count": 3}] if query.startswith("SELECT") else []
        return SimpleNamespace(collect=lambda: result)

    def table(self, name):
        return self.frame


def test_stage_hierarchy_matches_shared_prefix_and_retry_reuses_verified_data(monkeypatch):
    monkeypatch.setattr(
        "flashflood_data.pipelines.flood_events.staging.independent_frame", lambda frame: frame
    )
    signature = "a" * 64
    request = SparkApplicationRequest(
        "app",
        "flood-" + signature,
        "flood_event_mentions",
        "flashflood_data.pipelines.flood_events.spark_job",
        (PinnedSnapshot("bronze.historical_event_raw", 11),),
        signature,
        "s3://warehouse/result.json",
    )
    prefix = f"silver/{request.pipeline}/{request.pipeline_run_id}/documents/"
    uri = "s3://warehouse/" + prefix + "data/file.parquet"
    store = MemoryStore()
    store.data[uri.removeprefix("s3://")] = b"verified fixture file bytes"
    frame = Frame()
    spark = Spark(frame, uri)
    assert (
        stage_frame(
            spark, frame, request=request, table_name="documents", catalog="fixture", store=store
        )
        is frame
    )
    create = next(q for q in spark.statements if q.startswith("CREATE TABLE"))
    identifier = create.split("IF NOT EXISTS ", 1)[1].split(" (", 1)[0]
    parts = [p.strip("`") for p in identifier.split(".")]
    assert "/".join(parts[1:]) + "/" == urlsplit("s3://warehouse/" + prefix).path.lstrip("/")
    assert store.exists("warehouse/" + prefix + "_SUCCESS")
    assert (
        stage_frame(
            spark, frame, request=request, table_name="documents", catalog="fixture", store=store
        )
        is frame
    )
    assert frame.writes == 1
    # A partial business commit can make recomputation empty; it must still
    # replay the completed batch instead of silently skipping its evidence.
    frame.rdd = SimpleNamespace(
        mapPartitions=lambda fn: SimpleNamespace(take=lambda n: list(fn(iter([])))[:n])
    )
    assert (
        stage_frame(
            spark, frame, request=request, table_name="documents", catalog="fixture", store=store
        )
        is frame
    )
    assert frame.writes == 1
    original_schema = frame.schema
    frame.schema = SimpleNamespace(json=lambda: '{"fields":["changed"]}')
    with pytest.raises(StagingConflict, match="schema"):
        stage_frame(
            spark, frame, request=request, table_name="documents", catalog="fixture", store=store
        )
    frame.schema = original_schema
    store.data[uri.removeprefix("s3://")] = b"tampered"
    with pytest.raises(StagingConflict, match="checksum"):
        stage_frame(
            spark, frame, request=request, table_name="documents", catalog="fixture", store=store
        )
