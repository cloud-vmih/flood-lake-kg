"""News adapter preserves provenance and never infers event dates from retrieval."""

import hashlib
import subprocess
import sys

import pyarrow as pa
import pytest

from flashflood_data.news.archive import PARSER_VERSION
from flashflood_data.pipelines.flood_events.news_ingest import article_identity, bronze_row
from flashflood_data.pipelines.flood_events.normalize import normalize_source_document
from flashflood_data.storage.iceberg_schemas import table_schema


def record():
    text = "Lũ xảy ra tại địa bàn được đề cập trong bài báo. " * 10
    return {
        "parser_version": PARSER_VERSION,
        "content_text": text,
        "content_text_checksum": hashlib.sha256(text.encode()).hexdigest(),
        "canonical_url": "https://example.org/article",
        "requested_url": "https://example.org/article",
        "final_url": "https://example.org/article",
        "title": "Bài báo",
        "extraction_scope": "article",
        "retrieved_at": "2026-11-16T00:00:00+00:00",
    }


def test_bronze_news_is_readable_by_the_actual_silver_adapter():
    row = bronze_row(record(), object_id="a" * 64, run_id="test")
    assert (
        pa.Table.from_pylist([row], schema=table_schema(("bronze", "news_article_raw"))).num_rows
        == 1
    )
    document = normalize_source_document({**row, "document_type": "news"})
    assert document["content_text"] == row["article_text"].strip()
    assert document["source_url"] == row["canonical_url"]
    assert document["published_at"] is None and row["triage_status"] == "review"


def test_news_ingest_imports_in_a_fresh_cli_process():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from flashflood_data.pipelines.flood_events.news_ingest import ingest_article",
        ],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_raw_identity_is_stable_across_parser_versions_and_changes_with_response():
    original = {**record(), "raw_checksum": "a" * 64}
    asset, object_id = article_identity(original)
    assert article_identity({**original, "parser_version": "future"}) == (asset, object_id)
    revised_asset, revised_object = article_identity({**original, "raw_checksum": "b" * 64})
    assert revised_asset == asset and revised_object != object_id


@pytest.mark.parametrize(
    "updates",
    [
        {"content_text_checksum": "b" * 64},
        {"parser_version": "obsolete"},
        {"content_text": "title only"},
    ],
)
def test_invalid_full_text_blocks_news_bronze(updates):
    with pytest.raises(ValueError):
        bronze_row({**record(), **updates}, object_id="a" * 64, run_id="test")
