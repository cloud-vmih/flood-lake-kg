"""Export a pinned road graph and per-direction exclusions to a zip on stdout."""

import sys
import zipfile
from datetime import UTC, datetime
from functools import partial

import httpx
import pyarrow.parquet as pq
from pyiceberg.expressions import And, EqualTo

from flashflood_data.serving.routing.release import (
    ACCESS,
    PROFILE,
    ROAD,
    TERRAIN,
    PinnedSnapshot,
    _snapshot,
    pinned_rows,
)
from flashflood_data.serving.routing.server import (
    PyArrowS3ObjectStore,
    ReleaseRoadService,
    RoutingService,
    _ServingCatalog,
    read_road_exceptions,
)


def export(service, release_id, stamp, archive):
    manifest, states = service._load(release_id, stamp, "car")
    warnings, _ = service._route_warnings(manifest, states, stamp)
    excluded = [
        key
        for key in states.graph_keys
        if states.routing_status(key, warnings).startswith("EXCLUDED_")
    ]
    archive.writestr("excluded.csv", "".join(f"{edge},{side}\n" for edge, side in excluded))
    archive.writestr(
        "release.txt", f"{release_id}\n{stamp.isoformat()}\n{manifest['road_version']}\n"
    )
    archive.writestr(
        "exclusion_reasons.csv",
        "".join(
            f"{edge},{side},{states.routing_status((edge, side), warnings)}\n"
            for edge, side in excluded
        ),
    )
    del states, warnings
    version = EqualTo("road_version", manifest["road_version"])

    def write(name, table, fields, where):
        snapshot = _snapshot(manifest["input_snapshot_refs"], table)
        data = pinned_rows(
            service.catalog,
            PinnedSnapshot(table, snapshot),
            row_filter=where,
            selected_fields=tuple(fields.split()),
        ).to_arrow()
        with archive.open(name + ".parquet", "w") as stream:
            pq.write_table(data, stream)
        return data

    write(
        "access",
        ACCESS,
        "point_type name facility_type source_feature_id geometry_wkb road_edge_id "
        "edge_fraction snap_status is_verified_evacuation_site position_method",
        And(version, EqualTo("access_build_version", manifest["access_build_version"])),
    )
    write(
        "roads",
        ROAD,
        "road_edge_id from_node_id to_node_id oneway osm_way_id geometry_wkb "
        "length_m highway_class surface bridge tunnel osm_layer",
        version,
    )
    profile = write(
        "profile",
        PROFILE,
        "road_edge_id direction access_status base_travel_time_s "
        "adjusted_travel_time_s terrain_version",
        And(
            version,
            EqualTo("routing_profile_version", manifest["routing_profile_version"]),
            EqualTo("vehicle_profile_id", "car"),
        ),
    )
    (terrain_version,) = profile["terrain_version"].unique().to_pylist()
    write(
        "terrain",
        TERRAIN,
        "road_edge_id dem_coverage_fraction mountain_coverage_fraction forward_uphill_grade_p95_pct reverse_uphill_grade_p95_pct",
        And(version, EqualTo("terrain_version", terrain_version)),
    )


if __name__ == "__main__":
    runtime = RoutingService().runtime
    with (
        httpx.Client(base_url="http://trino:8080", timeout=90) as trino,
        zipfile.ZipFile(sys.stdout.buffer, "w") as out,
    ):
        service = ReleaseRoadService(
            _ServingCatalog(runtime.catalog, runtime.settings),
            PyArrowS3ObjectStore.from_settings(runtime.settings),
            partial(read_road_exceptions, trino),
        )
        export(service, sys.argv[1], datetime.fromisoformat(sys.argv[2]).astimezone(UTC), out)
