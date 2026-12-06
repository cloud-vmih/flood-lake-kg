"""Bounded immutable Silver weather selection evidence, without Hadoop S3A."""

from __future__ import annotations

import hashlib
import hmac
import os
import urllib.request
from datetime import datetime, timezone
from urllib.parse import quote, urlsplit

from flashflood_data.shared.spark.manifest import _signing_key, manifest_key

_UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10.


def evidence_connection():
    return {
        "endpoint": os.environ["MINIO_ENDPOINT"],
        "access_key": os.environ.get("MINIO_ROOT_USER") or os.environ["AWS_ACCESS_KEY_ID"],
        "secret_key": os.environ.get("MINIO_ROOT_PASSWORD") or os.environ["AWS_SECRET_ACCESS_KEY"],
        "region": os.environ.get("AWS_REGION", "us-east-1"),
    }

def publish_evidence_parts(rows, base_uri, kind, *, write, chunk_size=500):
    """Stream projected JSON lines in bounded chunks; never collect value arrays."""
    if chunk_size < 1:
        raise ValueError("evidence chunk size must be positive")
    parts, chunk = [], []

    def flush():
        payload = "\n".join(chunk) + "\n"
        digest = hashlib.sha256(payload.encode()).hexdigest()
        uri = f"{base_uri}/{kind}/{digest}.jsonl"
        write(uri, payload)
        parts.append({"uri": uri, "sha256": digest, "row_count": len(chunk)})
        chunk.clear()

    for row in rows:
        chunk.append(row)
        if len(chunk) == chunk_size:
            flush()
    if chunk:
        flush()
    return parts


def fetch_evidence_part(part, connection, *, opener=urllib.request.urlopen):
    """Fetch one bounded part with signed GET and verify bytes before Spark reads it."""
    target = urlsplit(connection["endpoint"])
    if target.scheme not in {"http", "https"} or not target.netloc:
        raise ValueError("evidence endpoint must be absolute HTTP(S)")
    key = manifest_key(part["uri"])
    canonical_uri = "/" + "/".join(quote(segment, safe="-_.~") for segment in key.split("/"))
    now = datetime.now(_UTC)
    date, amz_date = now.strftime("%Y%m%d"), now.strftime("%Y%m%dT%H%M%SZ")
    payload_hash = hashlib.sha256(b"").hexdigest()
    headers = f"host:{target.netloc}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical = f"GET\n{canonical_uri}\n\n{headers}\n{signed_headers}\n{payload_hash}"
    region = connection.get("region", "us-east-1")
    scope = f"{date}/{region}/s3/aws4_request"
    to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    signature = hmac.new(_signing_key(connection["secret_key"], date, region),
                         to_sign.encode(), hashlib.sha256).hexdigest()
    request = urllib.request.Request(
        f"{target.scheme}://{target.netloc}{canonical_uri}", method="GET", headers={
            "Authorization": f"AWS4-HMAC-SHA256 Credential={connection['access_key']}/{scope}, "
                             f"SignedHeaders={signed_headers}, Signature={signature}",
            "x-amz-content-sha256": payload_hash, "x-amz-date": amz_date,
        },
    )
    with opener(request, timeout=30) as response:
        payload = response.read()
    if hashlib.sha256(payload).hexdigest() != part["sha256"]:
        raise ValueError("weather selection evidence checksum mismatch")
    rows = payload.decode().splitlines()
    if "row_count" in part and len(rows) != part["row_count"]:
        raise ValueError("weather selection evidence row count mismatch")
    return rows


def weight_verification_part(*, weight_snapshot, grid_snapshot, basin_snapshot, pairs, version):
    """Key a reusable overlay proof by every immutable input and the verified weight snapshot."""
    import json

    document = {
        "weight_snapshot": weight_snapshot, "grid_snapshot": grid_snapshot,
        "basin_snapshot": basin_snapshot, "grid_versions": sorted(pairs),
        "geometry_processing_version": version,
    }
    payload = json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n"
    digest = hashlib.sha256(payload.encode()).hexdigest()
    return ({
        "uri": f"s3://staging/silver/weather/verified-weights/v1/{digest}.json",
        "sha256": digest, "row_count": 1,
    }, payload)


def has_verified_weights(part, connection):
    from urllib.error import HTTPError

    try:
        fetch_evidence_part(part, connection)
    except HTTPError as error:
        if error.code == 404:
            return False
        raise
    return True
