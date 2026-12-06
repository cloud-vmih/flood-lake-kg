"""Coverage evidence stays bounded, content addressed, and checksum verified."""

import hashlib
from io import BytesIO

import pytest

from flashflood_data.pipelines.silver_weather.evidence import (
    fetch_evidence_part,
    publish_evidence_parts,
)


def test_evidence_chunks_projected_rows_and_content_addresses_parts():
    writes = []
    parts = publish_evidence_parts((f'{{"slice_id":"{i}"}}' for i in range(5)),
                                   "s3://staging/run/selection", "slices",
                                   write=lambda uri, payload: writes.append((uri, payload)), chunk_size=2)
    assert [p["row_count"] for p in parts] == [2, 2, 1]
    assert sum(len(body.splitlines()) for _, body in writes) == 5
    for part, (uri, body) in zip(parts, writes, strict=True):
        assert part["sha256"] == hashlib.sha256(body.encode()).hexdigest()
        assert part["sha256"] in uri


def test_read_evidence_rejects_checksum_mismatch():
    class Response(BytesIO):
        status = 200
    with pytest.raises(ValueError, match="checksum"):
        fetch_evidence_part({"uri": "s3://staging/selection/part.json", "sha256": "0" * 64},
                            {"endpoint": "http://minio:9000", "access_key": "key",
                             "secret_key": "secret", "region": "us-east-1"},
                            opener=lambda *args, **kwargs: Response(b'{}\n'))


def test_active_reader_rejects_mismatched_snapshot_before_loading_evidence():
    from flashflood_data.pipelines.silver_weather.pipeline import ALGORITHM_VERSION
    from flashflood_data.pipelines.silver_weather.reader import read_active_weather_observations
    from flashflood_data.shared.spark.models import PinnedSnapshot
    manifest = {"algorithm_version": ALGORITHM_VERSION, "build_signature": "a" * 64,
                "selection_evidence": {"algorithm_version": ALGORITHM_VERSION,
                                       "build_signature": "a" * 64},
                "outputs": [{"table": "silver.basin_weather_value", "snapshot_id": 1}]}
    with pytest.raises(ValueError, match="snapshot"):
        read_active_weather_observations(None, None,
            PinnedSnapshot("silver.basin_weather_value", 2), manifest, None)
