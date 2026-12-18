"""Resumable, source-faithful local article archive before lake publication."""

import gzip
import hashlib
import json
from datetime import UTC, datetime
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from flashflood_data.news import extractor
from flashflood_data.news.seeds import canonicalize_url

PARSER_VERSION = "news-html-v6"


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def response_html(record, body):
    decoded = gzip.decompress(body) if "gzip" in record["content_encoding"] else body
    try:
        return decoded.decode(record["charset"])
    except (UnicodeDecodeError, LookupError):
        return decoded.decode("utf-8", "replace")


class PublicationDate(HTMLParser):
    """Read publisher timestamps, including from archives created before date extraction."""

    raw = None
    stamp = None
    day = None

    def handle_starttag(self, tag, attrs):
        if tag != "meta" or self.stamp is not None:
            return
        fields = dict(attrs)
        if (
            fields.get("property") != "article:published_time"
            and fields.get("itemprop") != "datePublished"
        ):
            return
        value = fields.get("content") or ""
        try:
            stamp = datetime.fromisoformat(value)
        except ValueError:
            return
        zone = ZoneInfo("Asia/Ho_Chi_Minh")
        self.raw = value
        self.stamp = stamp.astimezone(zone) if stamp.tzinfo else stamp.replace(tzinfo=zone)
        self.day = self.stamp.date()


def verified_article(path, *, reextract=False):
    record = json.loads(path.read_text())
    body = (path.parent / "response.bin").read_bytes()
    if sha256(body) != record["raw_checksum"] or len(body) != record["raw_size"]:
        raise ValueError("archived news response checksum/size mismatch")
    if sha256(record["content_text"].encode()) != record["content_text_checksum"]:
        raise ValueError("archived article text checksum mismatch")
    if reextract:
        if record["parser_version"] != PARSER_VERSION:
            raise ValueError("archive needs the current extractor version")
        html = response_html(record, body)
        parser = PublicationDate()
        parser.feed(html)
        record["published_at_raw"] = parser.raw
        record["published_at"] = parser.stamp.astimezone(UTC) if parser.stamp else None
        parsed = extractor.extract(html)
        if (record["content_text"], record["title"], record["extraction_scope"]) != (
            parsed["text"],
            parsed["title"],
            parsed["scope"],
        ):
            raise ValueError("extracted article differs from archived Raw response")
    return record


def archive_article(url, *, directory, fetcher, refresh=False):
    canonical = canonicalize_url(url)
    article_key = sha256(canonical.encode())
    folder = Path(directory) / article_key
    latest = folder / "latest.json"
    fetched = None
    if latest.exists() and not refresh:
        pointer = json.loads(latest.read_text())
        revision = pointer["revision"]
        if len(revision) != 64 or any(c not in "0123456789abcdef" for c in revision):
            raise ValueError("invalid archived article revision")
        path = folder / "revisions" / revision / "article.json"
        record = verified_article(path)
        if record["article_key"] != article_key or record["canonical_url"] != canonical:
            raise ValueError("archive URL identity mismatch")
        if record["parser_version"] == PARSER_VERSION:
            return {"status": "reused", "article_key": article_key, "path": str(path)}
        body = (path.parent / "response.bin").read_bytes()
        html = response_html(record, body)
        fetched = SimpleNamespace(
            ok=True,
            html=html,
            body=body,
            http=record["http_status"],
            final_url=record["final_url"],
            content_type=record["content_type"],
            content_encoding=record["content_encoding"],
            charset=record["charset"],
            retrieved_at=record["retrieved_at"],
        )
    fetched = fetched or fetcher.get(url)
    if not fetched.ok:
        return {
            "status": "failed",
            "article_key": article_key,
            "url": url,
            "http_status": fetched.http,
            "error": fetched.error,
        }
    parsed = extractor.extract(fetched.html)
    raw_checksum = sha256(fetched.body)
    record = {
        "article_key": article_key,
        "canonical_url": canonical,
        "requested_url": url,
        "final_url": fetched.final_url,
        "http_status": fetched.http,
        "content_type": fetched.content_type,
        "content_encoding": fetched.content_encoding,
        "charset": fetched.charset,
        "retrieved_at": getattr(fetched, "retrieved_at", None) or datetime.now(UTC).isoformat(),
        "raw_checksum": raw_checksum,
        "raw_size": len(fetched.body),
        "title": parsed["title"],
        "content_text": parsed["text"],
        "content_text_checksum": sha256(parsed["text"].encode()),
        "extraction_scope": parsed["scope"],
        "parser_version": PARSER_VERSION,
        "review_status": "pending_independent_review",
    }
    if len(record["content_text"]) < 200:
        rejected = folder / "rejected" / raw_checksum
        rejected.mkdir(parents=True, exist_ok=True)
        (rejected / "response.bin").write_bytes(fetched.body)
        diagnostic = rejected / "diagnostic.json"
        diagnostic.write_text(json.dumps(record, ensure_ascii=False, indent=2) + "\n")
        return {
            "status": "failed",
            "article_key": article_key,
            "url": url,
            "http_status": fetched.http,
            "error": "insufficient article text",
            "diagnostic_path": str(diagnostic),
        }
    revision = sha256(json.dumps([raw_checksum, PARSER_VERSION], separators=(",", ":")).encode())
    target = folder / "revisions" / revision
    target.mkdir(parents=True, exist_ok=True)
    path = target / "article.json"
    if path.exists():
        existing = verified_article(path)
        if any(
            existing[k] != record[k]
            for k in ("raw_checksum", "content_text_checksum", "canonical_url")
        ):
            raise ValueError("immutable article revision conflict")
    else:
        (target / "response.bin").write_bytes(fetched.body)
        temporary = target / "article.json.tmp"
        temporary.write_text(json.dumps(record, ensure_ascii=False, indent=2) + "\n")
        temporary.replace(path)
    verified_article(path)
    temporary = folder / "latest.json.tmp"
    temporary.write_text(json.dumps({"revision": revision}) + "\n")
    temporary.replace(latest)
    return {"status": "archived", "article_key": article_key, "path": str(path)}
