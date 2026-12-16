"""Read the pinned Gold road exception reasons without reconstructing the graph."""

import csv
import sys
from datetime import datetime

import httpx
from pyiceberg.expressions import EqualTo

from flashflood_data.serving.routing.release import RELEASE, ROAD_IMPACT, _snapshot
from flashflood_data.serving.routing.server import (
    RoutingService,
    _ServingCatalog,
    read_road_exceptions,
)


def export(release_id, target):
    runtime = RoutingService().runtime
    catalog = _ServingCatalog(runtime.catalog, runtime.settings)
    (row,) = (
        catalog.load_table(RELEASE)
        .scan(row_filter=EqualTo("release_id", release_id))
        .to_arrow()
        .to_pylist()
    )
    if row["status"] != "PUBLISHED" or target not in row["target_times"]:
        raise ValueError("Select a published frame")
    snapshot = _snapshot(row["output_snapshot_refs"], ROAD_IMPACT)
    writer = csv.writer(sys.stdout)
    writer.writerow(
        ["release_id", "target_time", "snapshot", "road_edge_id", "direction", "reason_codes"]
    )
    with httpx.Client(base_url="http://trino:8080", timeout=90) as trino:
        for item in read_road_exceptions(
            trino, snapshot, release_id, row["road_version"], target, "car"
        ):
            if "UNKNOWN" in item["hazard_flags"]:
                writer.writerow(
                    [
                        release_id,
                        target.isoformat(),
                        snapshot,
                        item["road_edge_id"],
                        item["direction"],
                        "|".join(item["reason_codes"]),
                    ]
                )


if __name__ == "__main__":
    export(sys.argv[1], datetime.fromisoformat(sys.argv[2]))
