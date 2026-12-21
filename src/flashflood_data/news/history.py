"""Find dated articles in publishers' monthly news sitemaps."""

import gzip
import json
import re
import unicodedata
from datetime import date
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

from flashflood_data.news.archive import PublicationDate, archive_article, response_html
from flashflood_data.news.seeds import canonicalize_url


def slug_pattern(words):
    def slug(word):
        folded = unicodedata.normalize("NFD", word.casefold().replace("đ", "d"))
        return re.sub(r"[^a-z0-9]+", "-", folded.encode("ascii", "ignore").decode()).strip("-")

    return re.compile(r"(?:^|-)(?:" + "|".join(re.escape(slug(w)) for w in words) + r")(?=-|$)")


PUBLISHERS = {"nhandan": "nhandan.vn", "vietnamplus": "www.vietnamplus.vn"}


def discover_history(
    start, end, directory, vocabulary, fetcher, *, refresh=False, publishers=("nhandan",)
):

    month = start.replace(day=1)
    flood = slug_pattern(vocabulary["flood"])
    places = slug_pattern(
        w for group, words in vocabulary.items() if group.startswith("place") for w in words
    )
    found, errors = {}, {}
    while month <= end:
        for publisher in publishers:
            host = PUBLISHERS[publisher]
            sitemap = f"https://{host}/sitemaps/news-{month.year}-{month.month}.xml"
            print(f"[Sitemap] {sitemap}", flush=True)
            response = fetcher.get(sitemap)
            if response.ok:
                try:
                    body = response.body
                    if body.startswith(b"\x1f\x8b"):
                        body = gzip.decompress(body)
                    root = ElementTree.fromstring(body)
                    if root.tag.split("}")[-1] != "urlset":
                        raise ValueError("expected a news sitemap")
                    for entry in root.findall("{*}url/{*}loc"):
                        url = (entry.text or "").strip()
                        parts = urlsplit(url)
                        if parts.scheme != "https" or parts.netloc != host:
                            continue
                        path = parts.path.strip("/")
                        if flood.search(path) and places.search(path):
                            found[canonicalize_url(url)] = None
                except (ElementTree.ParseError, ValueError, OSError, EOFError) as exc:
                    errors[sitemap] = str(exc)
            else:
                errors[sitemap] = response.error
        month = date(month.year + (month.month == 12), month.month % 12 + 1, 1)

    eligible = {}
    for url in found:
        print(f"[Lịch sử] {url}", flush=True)
        result = archive_article(
            url, directory=directory / "articles", fetcher=fetcher, refresh=refresh
        )
        if result["status"] == "failed":
            print(f"[Tải lỗi] {url} | {result['error']}", flush=True)
            errors[url] = result["error"]
            continue
        path = Path(result["path"])
        record = json.loads(path.read_text())
        parser = PublicationDate()
        parser.feed(response_html(record, path.with_name("response.bin").read_bytes()))
        title = " ".join(record["title"].split())
        print(f"[Ngày đăng] {parser.day} | {title} | {url}", flush=True)
        if parser.day is None:
            errors[url] = "missing publication date"
        elif start <= parser.day <= end:
            eligible[url] = parser.day.isoformat()
    return eligible, errors
