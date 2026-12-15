import json
from types import SimpleNamespace
from typing import NamedTuple

import pytest

from flashflood_data.pipelines.tomorrow_archive import runtime

pytest.importorskip("kafka")


def test_batch_acknowledges_only_after_durable_writes(monkeypatch):
    class Partition(NamedTuple):
        partition: int

    partition = Partition(1)
    order = []

    class Consumer:
        def poll(self, **kwargs):
            records = [SimpleNamespace(offset=10, value=b"bad json")]
            event = {"scope_id": "sonla-pilot", "source_id": "tomorrow_io"}
            records.append(SimpleNamespace(offset=11, value=json.dumps(event).encode()))
            return {partition: records}

        def commit(self, *, offsets):
            order.append(("commit", offsets[partition].offset))

    def unavailable(event, **kwargs):
        raise OSError("Iceberg unavailable")

    monkeypatch.setattr(runtime, "_reject_record", lambda *args: order.append("quarantine"))
    monkeypatch.setattr(runtime, "archive_receipt", unavailable)
    request = runtime.ArchiveBatchRequest()
    options = {"store": None, "raw_store": None, "bucket": "raw", "orchestrator_run_id": "test"}
    with pytest.raises(OSError, match="Iceberg unavailable"):
        runtime.archive_batch(Consumer(), request, **options)
    assert order == ["quarantine"]

    def archive(event, **kwargs):
        order.append("bronze_meta")
        return {"rows": 60}

    monkeypatch.setattr(runtime, "archive_receipt", archive)
    result = runtime.archive_batch(Consumer(), request, **options)
    assert order == ["quarantine", "quarantine", "bronze_meta", ("commit", 12)]
    assert result == {"archived": 1, "rejected": 1, "ignored": 0, "rows": 60,
                      "next_offsets": {"1": 12}}
