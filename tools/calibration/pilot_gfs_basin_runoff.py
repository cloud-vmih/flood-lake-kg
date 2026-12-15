"""Aggregate a three-hour GFS runoff sample over the pinned Sơn La basins."""

import argparse
import json
from datetime import UTC, datetime, timedelta

import eccodes
import geopandas as gpd
import httpx
import numpy as np
from shapely import from_wkb
from shapely.geometry import box

from tools.calibration.probe_noaa_surface_flux import _ARCHIVE, hourly_runoff, read_message
from tools.calibration.study_dry_gap import AUDIT_CONF, BASIN_SNAPSHOT
from tools.smoke.flood_events_trino_review import literal, query

_TRINO = "http://127.0.0.1:8083"


def read_sample(client, cycle, hour, bounds):
    url = f"{_ARCHIVE}/gfs.{cycle:%Y%m%d}/{cycle:%H}/atmos/gfs.t{cycle:%H}z.sfluxgrbf{hour:03}.grib2"
    index = client.get(f"{url}.idx").raise_for_status()
    message = eccodes.codes_new_from_message(read_message(client, url, index.text, "SSRUN", "surface"))
    try:
        if (eccodes.codes_get(message, "gridType") != "regular_gg"
                or eccodes.codes_get(message, "scanningMode") != 0
                or eccodes.codes_get(message, "units") != "kg m**-2"):
            raise ValueError("Pilot expects NOAA regular Gaussian rows and runoff in kg/m²")
        nj, ni = (eccodes.codes_get(message, key) for key in ("Nj", "Ni"))
        lat = eccodes.codes_get_array(message, "latitudes").reshape(nj, ni)[:, 0]
        lon = eccodes.codes_get_array(message, "longitudes").reshape(nj, ni)[0, :]
        west, south, east, north = bounds
        iy = np.flatnonzero((south - 0.2 <= lat) & (lat <= north + 0.2))
        ix = np.flatnonzero((west - 0.2 <= lon) & (lon <= east + 0.2))
        values = eccodes.codes_get_values(message).reshape(nj, ni)[np.ix_(iy, ix)]
        values[values == eccodes.codes_get(message, "missingValue")] = np.nan
        interval = tuple(map(int, eccodes.codes_get(message, "stepRange").split("-")))
        return interval, values, lat, lon, iy, ix, index.headers.get("Last-Modified")
    finally:
        eccodes.codes_release(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cycle", type=datetime.fromisoformat, default="2025-07-26T12:00:00Z")
    parser.add_argument("--forecast-hour", type=int, choices=range(3, 10), default=7)
    args = parser.parse_args()
    cycle = args.cycle
    if (cycle.utcoffset() != timedelta(0) or cycle.hour not in (0, 6, 12, 18)
            or cycle.minute or cycle.second or cycle.microsecond):
        parser.error("cycle must be a UTC synoptic hour")
    cycle = cycle.astimezone(UTC)
    hours = range(args.forecast_hour - 2, args.forecast_hour + 1)
    sample_hours = range(max(1, hours.start - 1), hours.stop)

    basin_version = json.loads(AUDIT_CONF.read_text())["basin_version"]
    rows = query(_TRINO, f"""
        SELECT basin_id, crs, to_hex(geometry_wkb) AS wkb
        FROM lakehouse.silver.dim_basin FOR VERSION AS OF {BASIN_SNAPSHOT}
        WHERE basin_version = {literal(basin_version)} AND hydrobasins_level = 12
    """)["rows"]
    if not rows or len({row["crs"] for row in rows}) != 1:
        raise ValueError("The pilot requires the pinned basin set in one CRS")
    basins = gpd.GeoDataFrame(
        {"basin_id": [row["basin_id"] for row in rows]},
        geometry=[from_wkb(bytes.fromhex(row["wkb"])) for row in rows], crs=rows[0]["crs"],
    ).to_crs(4326)
    bounds = basins.total_bounds
    with httpx.Client(timeout=30) as client:
        samples = {hour: read_sample(client, cycle, hour, bounds) for hour in sample_hours}
    first = samples[sample_hours.start]
    _, _, lat, lon, iy, ix, _ = first
    if any(not all(np.array_equal(a, b) for a, b in zip(sample[2:6], first[2:6], strict=True))
           for sample in samples.values()):
        raise ValueError("Grid coordinates changed within the GFS cycle")

    records = {hour: (sample[0], sample[1]) for hour, sample in samples.items()}
    window = np.sum([hourly_runoff(records, hour) for hour in hours], axis=0)
    geometry, values = [], []
    for y, x in np.argwhere(np.isfinite(window)):
        i, j = iy[y], ix[x]
        south, north = sorted(((lat[i - 1] + lat[i]) / 2, (lat[i] + lat[i + 1]) / 2))
        west, east = sorted(((lon[j - 1] + lon[j]) / 2, (lon[j] + lon[j + 1]) / 2))
        geometry.append(box(west, south, east, north))
        values.append(window[y, x])
    cells = gpd.GeoDataFrame({"runoff_mm": values}, geometry=geometry, crs=4326).to_crs(32648)
    basins = basins.to_crs(32648)
    pieces = gpd.overlay(basins, cells, how="intersection", keep_geom_type=True)
    pieces["area"] = pieces.geometry.area
    pieces["mm_area"] = pieces["area"] * pieces["runoff_mm"]
    basin_areas = basins.set_index("basin_id").geometry.area.rename("basin_area")
    totals = basin_areas.to_frame().join(pieces.groupby("basin_id")[["area", "mm_area"]].sum())
    coverage = totals["area"].fillna(0) / totals["basin_area"]
    runoff = totals.loc[coverage >= 0.8, "mm_area"] / totals.loc[coverage >= 0.8, "area"]
    print(json.dumps({
        "cycle": cycle.isoformat(),
        "target_time": (cycle + timedelta(hours=args.forecast_hour)).isoformat().replace("+00:00", "Z"),
        "basin_version": basin_version,
        "intervals": [records[hour][0] for hour in sample_hours],
        "archive_indexes_last_modified": {hour: samples[hour][-1] for hour in sample_hours},
        "basins": len(totals), "basins_at_80_percent_coverage": len(runoff),
        "minimum_coverage": float(coverage.min()),
        "minimum_runoff_mm": float(runoff.min()) if len(runoff) else None,
        "maximum_runoff_mm": float(runoff.max()) if len(runoff) else None,
    }, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
