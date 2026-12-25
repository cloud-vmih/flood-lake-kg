"""Sample read-only public dashboard endpoints on a running local stack."""

import argparse
import json
from collections import Counter
from datetime import UTC, datetime
from math import ceil
from statistics import median
from time import perf_counter
from urllib.parse import urlsplit

import httpx


def local_origin(value):
    url = urlsplit(value)
    if (url.scheme not in {"http", "https"} or url.hostname not in {"127.0.0.1", "::1", "localhost"}
            or url.username is not None or url.password is not None or url.path not in {"", "/"}
            or url.query or url.fragment):
        raise ValueError("Use a loopback HTTP origin without credentials, path or query")
    return value.rstrip("/")


def collect(client, path, params, *, samples, warmups, clock=perf_counter):
    durations = []
    statuses = Counter()
    data_statuses = Counter()
    snapshots = set()
    decoded_bytes = transferred_bytes = 0
    first_ms = None
    for trial in range(samples + warmups):
        started = clock()
        try:
            response = client.get(path, params=params)
        except httpx.RequestError:
            if trial >= warmups:
                statuses["transport_error"] += 1
            continue
        elapsed = round((clock() - started) * 1000, 3)
        if trial < warmups:
            continue
        if trial == warmups:
            first_ms = elapsed
        statuses[str(response.status_code)] += 1
        if not response.is_success:
            continue
        durations.append(elapsed)
        decoded_bytes += len(response.content)
        transferred_bytes += response.num_bytes_downloaded
        try:
            document = response.json()
        except ValueError:
            data_statuses["INVALID_JSON"] += 1
            continue
        if isinstance(document, dict):
            data_statuses[str(document.get("assessment_window_status", document.get("status", "UNSPECIFIED")))] += 1
            if document.get("silver_snapshot_id") is not None:
                snapshots.add(str(document["silver_snapshot_id"]))
    ordered = sorted(durations)
    return {
        "samples": samples, "warmups": warmups,
        "first_ms": first_ms, "p50_ms": median(ordered) if ordered else None,
        "p95_ms": ordered[ceil(0.95 * len(ordered)) - 1] if ordered else None,
        "successes": len(ordered), "errors": samples - len(ordered), "http_status_counts": dict(statuses),
        "data_status_counts": dict(data_statuses), "silver_snapshot_ids": sorted(snapshots),
        "body_bytes_total": decoded_bytes, "transferred_bytes_total": transferred_bytes,
    }


def endpoints(scope_id, release_id, target_time):
    base = "/api/v1/public"
    scope = {"scope_id": scope_id}
    target = {"target_time": target_time}
    release = {"release_id": release_id, **target}
    yield "basin_base", f"{base}/basins/base", scope
    for hours in (1, 3, 6):
        window = {"window_hours": hours}
        yield f"assessment_{hours}h", f"{base}/basins", {**release, **window}
        yield f"release_rain_{hours}h", f"{base}/rain", {**scope, **release, **window}
        yield f"silver_rain_{hours}h", f"{base}/rain", {**scope, **target, **window, "historical": "true"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", type=local_origin, default="http://127.0.0.1:8097")
    parser.add_argument("--scope-id", required=True)
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--target-time", required=True, type=datetime.fromisoformat)
    parser.add_argument("--samples", default=30, type=int)
    parser.add_argument("--warmups", default=3, type=int)
    args = parser.parse_args()
    if args.samples < 1 or args.warmups < 0:
        parser.error("Use at least one sample and zero or more warmups")
    if args.target_time.utcoffset() is None:
        parser.error("Use a target timestamp with a timezone")
    target_time = args.target_time.astimezone(UTC).isoformat()
    summary = {
        "checked_at": datetime.now(UTC).isoformat(), "scope_id": args.scope_id,
        "release_id": args.release_id, "target_time": target_time,
        "cache_mode": "primed" if args.warmups else "unprimed",
        "endpoints": {},
    }
    with httpx.Client(base_url=args.url, trust_env=False, follow_redirects=False, timeout=60) as client:
        for name, path, params in endpoints(args.scope_id, args.release_id, target_time):
            summary["endpoints"][name] = collect(
                client, path, params, samples=args.samples, warmups=args.warmups,
            )
    print(json.dumps(summary, indent=2))
    return int(any(result["errors"] for result in summary["endpoints"].values()))


if __name__ == "__main__":
    raise SystemExit(main())
