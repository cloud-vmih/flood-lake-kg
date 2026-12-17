"""Read verified local basin-weather batches without querying the weather table."""

import json
from pathlib import Path

import pyarrow.dataset as ds

from flashflood_data.catalog import sha256_file


class OfflineWeather:
    """Expose a bounded time range from the durable output of offline_weather."""

    def __init__(self, root: Path, source: str, basin_version: str, snapshot: int):
        files = []
        self.checksums = {}
        for path in sorted((root / source).glob("*/*.json")):
            receipt = json.loads(path.read_text())
            if receipt["status"] != "complete":
                continue
            if (receipt["pins"]["basin_version"], receipt["pins"]["silver_snapshot"]) != (basin_version, snapshot):
                raise ValueError(f"Offline weather pins do not match: {path}")
            parquet = path.with_suffix(".parquet")
            if sha256_file(parquet) != receipt["sha256"]:
                raise ValueError(f"Offline weather checksum mismatch: {parquet}")
            files.append(str(parquet))
            self.checksums[str(parquet.relative_to(root))] = receipt["sha256"]
        if not files:
            raise ValueError(f"No complete verified offline weather batches for {source} in {root}")
        self.dataset = ds.dataset(files, format="parquet")

    def read(self, start, end, columns=None):
        return self.read_table(start, end, columns=columns).to_pylist()

    def read_table(self, start, end, columns=None):
        return self.dataset.to_table(
            columns=columns,
            filter=(ds.field("window_end") >= start) & (ds.field("window_end") < end),
        )
