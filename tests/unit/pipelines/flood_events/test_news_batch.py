import json
from pathlib import Path
from unittest.mock import Mock

from flashflood_data.news.archive import PARSER_VERSION
from flashflood_data.pipelines.flood_events import news_batch
from flashflood_data.pipelines.flood_events.news_ingest import article_identity, news_run_id
from flashflood_data.shared.quality.policy import load_quality_policy


def test_backlog_retry_and_revised_article(tmp_path, monkeypatch):
    runtime = Mock()
    runtime.root = Path(__file__).resolve().parents[4]
    runtime.catalog.name = "test"
    record = {
        "canonical_url": "https://example.org/flood",
        "content_text_checksum": "a" * 64,
        "raw_checksum": "b" * 64,
    }
    path = tmp_path / "article.json"
    path.write_text(json.dumps({**record, "title": "Lũ tại Sơn La"}))
    manifest = tmp_path / "acquisition.json"
    manifest.write_text(
        json.dumps(
            {
                "new_articles": 0,
                "results": [{"status": "reused", "path": str(path)}, {"status": "failed"}],
            }
        )
    )
    monkeypatch.setattr(news_batch, "verified_article", lambda _: record)
    monkeypatch.setattr(news_batch, "SourceObjectInventory", Mock())
    ingest = Mock(return_value={"status": "succeeded_with_warning"})
    monkeypatch.setattr(news_batch, "ingest_article", ingest)
    store = runtime.table_store
    scan = store.ensure_table.return_value.scan.return_value
    scan.to_arrow.return_value.to_pylist.return_value = []
    store.get_meta_rows.return_value = []
    assert news_batch.publish_news(runtime, manifest) == {"available": 1, "processed": 1}
    assert ingest.call_count == 1

    _, object_id = article_identity(record)
    policy = load_quality_policy(runtime.root / "config/quality/bronze_flood_news.yaml")
    run_id = news_run_id("test", object_id, policy.policy_id)
    scan.to_arrow.return_value.to_pylist.return_value = [
        {
            "object_id": object_id,
            "ingest_run_id": run_id,
            "text_checksum": record["content_text_checksum"],
            "extractor_version": PARSER_VERSION,
        }
    ]
    assert news_batch.publish_news(runtime, manifest)["processed"] == 1
    store.get_meta_rows.return_value = [
        {"pipeline_run_id": run_id, "status": "succeeded_with_warning"}
    ]
    assert news_batch.publish_news(runtime, manifest)["processed"] == 0
    record["raw_checksum"] = "c" * 64
    assert news_batch.publish_news(runtime, manifest)["processed"] == 1
    assert ingest.call_count == 3


def test_no_matches_need_no_bronze_table(tmp_path):
    manifest = tmp_path / "acquisition.json"
    manifest.write_text('{"results": []}')
    runtime = Mock(root=Path(__file__).resolve().parents[4])
    assert news_batch.publish_news(runtime, manifest) == {"available": 0, "processed": 0}
    runtime.table_store.ensure_table.assert_not_called()


def test_invalid_batch_limit_cannot_silently_drop_the_queue(tmp_path):
    import pytest

    runtime = Mock(root=Path(__file__).resolve().parents[4])
    manifest = tmp_path / "acquisition.json"
    manifest.write_text('{"results":[]}')
    with pytest.raises(ValueError):
        news_batch.publish_news(runtime, manifest, max_articles=0)


def test_recent_news_precedes_archive_backlog(tmp_path, monkeypatch):
    records = [
        {"status": "reused", "path": str(tmp_path / str(n)), "published_date": date}
        for n, date in enumerate(["2020-06-01", "2025-07-27", "2024-08-01"])
    ]
    manifest = tmp_path / "acquisition.json"
    manifest.write_text(json.dumps({"results": records}))

    def paths(runtime, records, *, excluded):
        return [Path(r["path"]) for r in records]

    monkeypatch.setattr(news_batch, "pending_articles", paths)
    for i in range(3):
        (tmp_path / str(i)).write_text(
            json.dumps({"title": "x", "canonical_url": "https://test.org"})
        )
    ingest = Mock(return_value={"status": "succeeded"})
    monkeypatch.setattr(news_batch, "SourceObjectInventory", Mock())
    monkeypatch.setattr(news_batch, "ingest_article", ingest)
    report = news_batch.publish_news(Mock(), manifest, max_articles=1)
    assert report["remaining"] == 2 and ingest.call_args.args[0].name == "1"
