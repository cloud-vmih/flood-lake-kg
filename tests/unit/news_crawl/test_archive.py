"""Archived full text must remain tied to exact Raw bytes across retries."""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.news import extractor
from flashflood_data.news.archive import archive_article, verified_article
from flashflood_data.news.fetcher import FetchResult


def source():
    html = (
        '<title>Lũ quét</title><article><div itemprop="articleBody"><p>'
        + "Lũ xảy ra tại xã A, làm 3 người chết. " * 10
        + "</p></div></article>"
    )
    return FetchResult(
        ok=True,
        http=200,
        html=html,
        body=html.encode(),
        final_url="https://example.org/a",
        content_type="text/html",
    )


def test_archive_retains_exact_response_and_retry_does_not_fetch(tmp_path):
    calls = []
    client = SimpleNamespace(get=lambda url: calls.append(url) or source())
    first = archive_article("https://example.org/a", directory=tmp_path, fetcher=client)
    second = archive_article("https://example.org/a", directory=tmp_path, fetcher=client)
    assert first["path"] == second["path"] and second["status"] == "reused"
    assert len(calls) == 1
    record = verified_article(Path(first["path"]))
    assert record["review_status"] == "pending_independent_review"


@pytest.mark.parametrize("tamper", ["raw", "text"])
def test_corrupted_archive_blocks_reuse(tmp_path, tamper):
    result = archive_article(
        "https://example.org/a", directory=tmp_path, fetcher=SimpleNamespace(get=lambda _: source())
    )
    path = Path(result["path"])
    if tamper == "raw":
        (path.parent / "response.bin").write_bytes(b"tampered")
    else:
        record = json.loads(path.read_text())
        record["content_text"] += "tampered"
        path.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="checksum"):
        archive_article("https://example.org/a", directory=tmp_path, fetcher=None)


def test_primary_article_body_excludes_other_story_cards_and_keeps_short_facts():
    html = (
        "<title>Trận lũ</title><article><p>Tin không liên quan ở xã B.</p></article>"
        '<div itemprop="articleBody"><p>Lũ tại xã A làm <b>3</b> người chết.</p>'
        '<div class="article-relate"><article>Tin khác</article></div></div>'
    )
    parsed = extractor.extract(html)
    assert parsed["scope"] == "domain_selector"
    assert "xã B" not in parsed["text"] and "Tin khác" not in parsed["text"]
    assert "3" in parsed["text"] and "người chết" in parsed["text"]


def test_svg_titles_do_not_replace_the_article_title():
    parsed = extractor.extract(
        "<head><title>Bài báo</title></head><body><svg><title>Chia sẻ</title></svg><article>Nội dung trận lũ.</article></body>"
    )
    assert parsed["title"] == "Bài báo"
    assert "Chia sẻ" not in parsed["text"]


def test_inline_markup_preserves_one_sentence_and_block_paragraphs():
    html = (
        "<title>Lũ</title><article><p>Ngày <b>26/7/2025</b>, lũ xảy ra tại "
        '<a href="/xa">xã Sông Mã</a>, làm <strong>3</strong> người chết.</p>'
        "<p>Đoạn tiếp theo.</p><br/>Sau ngắt dòng.</article>"
    )
    parsed = extractor.extract(html)
    assert (
        "Ngày 26/7/2025, lũ xảy ra tại xã Sông Mã, làm 3 người chết." in parsed["text"].splitlines()
    )
    assert "Đoạn tiếp theo." in parsed["text"].splitlines()
    assert "Sau ngắt dòng." in parsed["text"].splitlines()


@pytest.mark.parametrize(
    "layout,body",
    [
        ("sidebar-1", '<article class="fck_detail">'),
        ("farm-center centerSidebar-1", '<div class="detail-content">'),
    ],
)
def test_explicit_body_inside_publisher_layout_is_not_discarded(layout, body):
    html = f'<title>Tin lũ</title><div class="{layout}">{body}<p>Lũ gây thiệt hại tại Sơn La.</p><div class="ads-item">Quảng cáo</div></article></div>'
    parsed = extractor.extract(html)
    assert "Lũ gây thiệt hại tại Sơn La." in parsed["text"]
    assert "Quảng cáo" not in parsed["text"]


@pytest.mark.parametrize("layout", ["", "sidebar-1", "centerSidebar-1"])
def test_article_marker_does_not_override_a_real_sidebar_or_advertisement(layout):
    html = f'<title>Tin lũ</title><aside class="{layout}"><article class="fck_detail">Tin bên lề không được lấy.</article></aside><div class="ads-item {layout}"><div itemprop="articleBody">Quảng cáo không được lấy.</div></div><article>Nội dung chính.</article>'
    parsed = extractor.extract(html)
    assert "Tin bên lề" not in parsed["text"] and "Quảng cáo" not in parsed["text"]
    assert "Nội dung chính." in parsed["text"]


def test_parser_upgrade_reuses_raw_without_fetching(tmp_path, monkeypatch):
    from flashflood_data.news import archive

    calls = []
    fetcher = SimpleNamespace(get=lambda url: calls.append(url) or source())
    first = archive_article("https://example.org/a", directory=tmp_path, fetcher=fetcher)
    original = verified_article(Path(first["path"]))
    monkeypatch.setattr(archive, "PARSER_VERSION", "new-parser")
    upgraded = archive_article("https://example.org/a", directory=tmp_path, fetcher=fetcher)
    revised = verified_article(Path(upgraded["path"]))
    assert len(calls) == 1 and first["path"] != upgraded["path"]
    assert revised["raw_checksum"] == original["raw_checksum"]
    assert revised["retrieved_at"] == original["retrieved_at"]


def test_text_and_checksum_cannot_be_rewritten_independently_of_raw(tmp_path):
    import hashlib

    result = archive_article(
        "https://example.org/a", directory=tmp_path, fetcher=SimpleNamespace(get=lambda _: source())
    )
    path = Path(result["path"])
    record = json.loads(path.read_text())
    record["content_text"] = "Invented news text " * 20
    record["content_text_checksum"] = hashlib.sha256(record["content_text"].encode()).hexdigest()
    path.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="differs from archived Raw"):
        verified_article(path, reextract=True)


def test_metadata_without_article_text_is_not_a_successful_archive(tmp_path):
    empty = FetchResult(ok=True, http=200, html="<title>News</title>", body=b"<title>News</title>")
    result = archive_article(
        "https://example.org/a", directory=tmp_path, fetcher=SimpleNamespace(get=lambda _: empty)
    )
    assert result["status"] == "failed"
    diagnostic = Path(result["diagnostic_path"])
    assert diagnostic.exists() and (diagnostic.parent / "response.bin").read_bytes() == empty.body
    assert not list(tmp_path.glob("*/latest.json"))


@pytest.mark.parametrize(
    "markup",
    [
        '<meta name="pubdate" content="2026-07-05T20:00:00Z">',
        '<script type="application/ld+json">{"@graph":[{"@type":"NewsArticle","datePublished":"2026-07-05T20:00:00Z"}]}</script>',
    ],
)
def test_new_publishers_date_and_article_body(markup):
    from flashflood_data.news.archive import PublicationDate

    parser = PublicationDate()
    parser.feed(markup)
    assert parser.day.isoformat() == "2026-07-06"
    html = '<div class="maincontent main-content">Bản tin thật</div><article>Tin khác</article>'
    assert extractor.extract(html)["text"] == "Bản tin thật"
