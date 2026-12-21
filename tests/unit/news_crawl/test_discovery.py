import json
from pathlib import Path

from flashflood_data.news.discovery import collect
from flashflood_data.news.fetcher import FetchResult

FEED = "https://bao.example/feed.rss"
ARTICLE = "https://bao.example/bai"
VOCABULARY = {"flood": ["lũ"], "place": ["Sơn La"]}


class Publisher:
    def __init__(self):
        self.urls = [ARTICLE + "?utm_source=rss", ARTICLE]
        self.body = "Lũ tại Sơn La gây ngập nhiều tuyến đường. " * 10
        self.calls = []

    def get(self, url):
        self.calls.append(url)
        if url == FEED:
            items = "".join(
                f"<item><title>Tin lũ</title><link>{u}</link></item>" for u in self.urls
            )
            html = f"<rss><channel>{items}</channel></rss>"
        elif self.body is None:
            return FetchResult(ok=False, error="timeout")
        else:
            html = f"<article>{self.body}</article>"
        return FetchResult(ok=True, http=200, html=html, body=html.encode(), final_url=url)


def test_duplicate_links_and_rerun_reuse_article(tmp_path):
    client = Publisher()
    for _ in range(2):
        report = collect([FEED], tmp_path, VOCABULARY, client)
        assert report["matched_this_run"] == len(report["results"]) == 1
        row = report["results"][0]
        assert json.loads(Path(row["path"]).read_text())["canonical_url"] == ARTICLE
    assert client.calls.count(ARTICLE) == 1


def test_retry_after_item_drops_out_and_preserve_last_capture(tmp_path):
    client = Publisher()
    client.body = None
    assert collect([FEED], tmp_path, VOCABULARY, client)["status"] == "partial"
    client.urls = []
    client.body = "Sơn La xảy ra lũ. " * 24
    first = collect([FEED], tmp_path, VOCABULARY, client)["results"][0]
    client.urls = [ARTICLE]
    client.body = None
    failed = collect([FEED], tmp_path, VOCABULARY, client, refresh=True)
    assert failed["results"] == [first]
    client.urls = []
    client.body = "Sơn La đã thống kê thiệt hại sau lũ. " * 20
    updated = collect([FEED], tmp_path, VOCABULARY, client)
    assert updated["status"] == "completed"
    assert updated["results"][0]["path"] != first["path"]


def test_full_text_requires_both_flood_and_location(tmp_path):
    client = Publisher()
    client.body = "Bản tin về lũ ở một tỉnh khác. " * 16
    assert collect([FEED], tmp_path, VOCABULARY, client)["results"] == []


def test_two_publishers_one_event_across_discovery_runs(tmp_path):
    from shapely import to_wkb
    from shapely.geometry import box

    from flashflood_data.pipelines.flood_events.consolidate import consolidate_scope
    from flashflood_data.pipelines.flood_events.extractors.rules import RuleMentionExtractor
    from flashflood_data.pipelines.flood_events.gazetteer import resolve_mention
    from flashflood_data.pipelines.flood_events.news_ingest import article_identity, bronze_row
    from flashflood_data.pipelines.flood_events.normalize import normalize_source_document

    client = Publisher()
    client.body = (
        "Ngày 12/8/2026, lũ quét xảy ra tại xã Bó Sinh, tỉnh Sơn La. "
        + "Người dân đang dọn đường để khôi phục giao thông. " * 5
    )
    admin = [
        {
            "admin_id": "bo-sinh",
            "aliases": ["Bó Sinh"],
            "crs": "EPSG:4326",
            "geometry_wkb": to_wkb(box(103, 21, 104, 22)),
        }
    ]

    def events_from_report(report, previous):
        mentions = []
        for row in report["results"]:
            record = json.loads(Path(row["path"]).read_text())
            _, object_id = article_identity(record)
            bronze = bronze_row(record, object_id=object_id, run_id="rss-test")
            doc = normalize_source_document({**bronze, "document_type": "news"})
            mentions.extend(
                resolve_mention(m, admin, 11) for m in RuleMentionExtractor().extract(doc)
            )
        return consolidate_scope(mentions, previous)

    first = collect([FEED], tmp_path, VOCABULARY, client)
    events, edges, review = events_from_report(first, [])
    assert first["new_articles"] == len(events) == len(edges) == 1
    assert not review
    event_id = events[0]["flood_event_id"]

    client.urls.append("https://another.example/news")
    for expected_new in (1, 0):
        report = collect([FEED], tmp_path, VOCABULARY, client)
        assert report["new_articles"] == expected_new and report["updated_articles"] == 0
        events, edges, review = events_from_report(report, events)
        assert len(events) == 1 and events[0]["flood_event_id"] == event_id
        assert events[0]["event_revision"] == 1
        assert len({edge["mention_id"] for edge in edges}) == 2 and not review


def test_history_and_rss_share_archive_and_use_local_publication_date(tmp_path):
    import gzip
    from datetime import date

    from flashflood_data.news.history import discover_history

    article = "https://nhandan.vn/lu-son-la-post1.html"
    outside = "https://nhandan.vn/lu-son-la-post2.html"
    missing = "https://nhandan.vn/lu-son-la-post3.html"
    sitemap = "https://nhandan.vn/sitemaps/news-2026-7.xml"
    client = Publisher()
    client.urls = [article]
    calls = []
    window = (date(2026, 7, 11), date(2026, 7, 11))

    class Combined:
        def get(self, url):
            calls.append(url)
            if url == sitemap:
                urls = "".join(
                    f"<url><loc>{item}</loc><lastmod>2026-12-01</lastmod></url>"
                    for item in [article, outside, missing]
                )
                xml = f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{urls}</urlset>'
                return FetchResult(ok=True, body=gzip.compress(xml.encode()))
            if url == FEED:
                return client.get(FEED)
            dates = {article: "2026-07-10T18:00:00Z", outside: "2026-07-12", missing: ""}
            html = f'<meta property="article:published_time" content="{dates[url]}"><article>{client.body}</article>'
            return FetchResult(ok=True, http=200, body=html.encode(), html=html, final_url=url)

    report = collect([FEED], tmp_path, VOCABULARY, Combined(), history_window=window)
    assert report["history_candidates"] == report["new_articles"] == len(report["results"]) == 1
    assert report["results"][0]["published_date"] == "2026-07-11"
    assert report["errors"] == {missing: "missing publication date"}
    assert report["status"] == "partial"
    assert calls.count(article) == 1
    eligible, _ = discover_history(*window, tmp_path, VOCABULARY, Combined())
    assert eligible == {article: "2026-07-11"}
    assert calls.count(article) == 1
    retry = collect([FEED], tmp_path, VOCABULARY, Combined())
    assert retry["new_articles"] == 0 and retry["results"][0]["published_date"] == "2026-07-11"


def test_brigade_is_not_a_flood_keyword(tmp_path):
    client = Publisher()
    client.body = "Lữ đoàn tham gia hội thao tại Sơn La. " * 10
    assert collect([FEED], tmp_path, VOCABULARY, client)["results"] == []


def test_progress_shows_feed_title_url_and_decision(tmp_path, capsys):
    client = Publisher()
    client.body = "<title>Lũ Sơn La</title>" + client.body
    for decision in ("Mới", "Đã có"):
        collect([FEED], tmp_path, VOCABULARY, client)
        output = capsys.readouterr().out
        assert FEED in output and ARTICLE in output and f"[{decision}] Lũ Sơn La" in output


def test_hypothetical_flood_is_not_an_observation(tmp_path):
    client = Publisher()
    client.body = "Sơn La dễ phát sinh sạt lở khi thiên tai, mưa lũ xảy ra. " * 8
    assert collect([FEED], tmp_path, VOCABULARY, client)["results"] == []
    client.body += "Ngày 20/7, lũ đã cuốn trôi cầu ở Sơn La."
    assert collect([FEED], tmp_path, VOCABULARY, client, refresh=True)["new_articles"] == 1


def test_local_news_map_restricts_article_hosts():
    from flashflood_data.news.discovery import rss_candidates

    xml = """<urlset xmlns="urn:test"><url><loc>https://baosonla.org.vn/lu-quet.html</loc></url>
    <url><loc>https://other.example/lu.html</loc></url></urlset>"""
    assert list(rss_candidates(xml, VOCABULARY)) == ["https://baosonla.vn/lu-quet.html"]


def test_history_vietnamplus_month(tmp_path):
    from datetime import date

    from flashflood_data.news.history import discover_history

    link = "https://www.vietnamplus.vn/lu-son-la-post123.vnp"

    class Source:
        def get(self, url):
            if url == "https://www.vietnamplus.vn/sitemaps/news-2025-7.xml":
                return FetchResult(
                    ok=True, body=f"<urlset><url><loc>{link}</loc></url></urlset>".encode()
                )
            assert url == link
            html = (
                '<meta property="article:published_time" content="2025-07-27T10:00:00+07:00">'
                + body
            )
            return FetchResult(ok=True, html=html, body=html.encode(), final_url=url)

    body = "<article>" + "Lũ tại Sơn La gây ngập nhiều tuyến đường. " * 10 + "</article>"
    day = date(2025, 7, 27)
    assert discover_history(
        day, day, tmp_path, VOCABULARY, Source(), publishers=("vietnamplus",)
    ) == ({link: "2025-07-27"}, {})


def test_history_does_not_publish_homonyms_or_forecasts_as_son_la_news():
    from flashflood_data.news.screening import relevant_report

    assert not relevant_report("Mưa lũ gây ngập tại Bình Thuận. Tinh thần đoàn kết.")
    assert not relevant_report("Dự báo nguy cơ lũ quét tại Sơn La. Đề phòng mưa lũ.")
    assert not relevant_report("Đất dốc ở Sơn La dễ sạt lở khi thiên tai, mưa lũ xảy ra.")
    assert relevant_report("Sơn La khắc phục thiệt hại do lũ. Ngày mai dự báo mưa.")
    assert relevant_report("Lũ quét cuốn trôi cầu ở huyện Mường La.")


def test_short_photo_report_keeps_gallery_captions_without_related_items():
    from flashflood_data.news.extractor import extract

    caption = "Tại Sơn La, lũ quét đã làm thiệt hại nhiều ngôi nhà trong xã. " * 4
    result = extract(
        f'<article><div class="article__sapo">Sơn La</div>'
        f'<div class="swiper photo-detail-img"><figure><figcaption>{caption}</figcaption></figure></div>'
        "<aside><figcaption>Quảng cáo</figcaption></aside></article>"
    )
    assert caption.strip() in result["text"]
    assert "Quảng cáo" not in result["text"]
