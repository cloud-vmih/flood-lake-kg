"""Probe one NOAA GFS surface-flux cycle over the study area."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import httpx

_ARCHIVE = "https://noaa-gfs-bdp-pds.s3.amazonaws.com"
_AOI = Path("dataset/harmonized/aoi/hydrological_aoi.geoparquet")
_FIELDS = (("SSRUN", "surface"), ("SOILW", "0-0.1 m below ground"))


def read_message(client, url, index, parameter, level):
    records = [line.split(":") for line in index.splitlines() if line.strip()]
    matches = [i for i, record in enumerate(records) if record[3:5] == [parameter, level]]
    if len(matches) != 1 or matches[0] == len(records) - 1:
        raise ValueError(f"No unique bounded GRIB message for {parameter} at {level}")
    record = matches[0]
    start, stop = int(records[record][1]), int(records[record + 1][1])
    if not 0 < stop - start <= 16 * 1024 * 1024:
        raise ValueError("NOAA GRIB message length outside probe limit")
    expected = f"bytes {start}-{stop - 1}/"
    with client.stream("GET", url, headers={"Range": f"bytes={start}-{stop - 1}"}) as response:
        if response.status_code != 206:
            raise ValueError(f"NOAA byte range requires HTTP 206, got {response.status_code}")
        content_range = response.headers.get("Content-Range", "")
        if not content_range.startswith(expected):
            raise ValueError("NOAA Content-Range differs from the requested message")
        payload = response.read()
    if len(payload) != stop - start or payload[:4] != b"GRIB" or payload[-4:] != b"7777":
        raise ValueError("NOAA response differs from the indexed GRIB message")
    return payload


def summarize_message(payload, bounds):
    import eccodes
    import numpy as np

    message = eccodes.codes_new_from_message(payload)
    try:
        lat = eccodes.codes_get_array(message, "latitudes")
        lon = eccodes.codes_get_array(message, "longitudes")
        lon = (lon + 180) % 360 - 180
        west, south, east, north = bounds
        values = eccodes.codes_get_values(message)[
            (west <= lon) & (lon <= east) & (south <= lat) & (lat <= north)
        ]
        missing = eccodes.codes_get(message, "missingValue")
        valid = values[np.isfinite(values) & (values != missing)]
        return {
            **{key: eccodes.codes_get(message, key) for key in (
                "shortName", "paramId", "units", "gridType", "Ni", "Nj", "stepType", "stepRange",
                "validityDate", "validityTime",
            )},
            "centers_in_bbox": int(values.size),
            "valid_in_bbox": int(valid.size),
            "positive_in_bbox": int((valid > 0).sum()),
            "minimum": float(valid.min()) if valid.size else None,
            "maximum": float(valid.max()) if valid.size else None,
            "message_bytes": len(payload),
        }
    finally:
        eccodes.codes_release(message)


def hourly_runoff(records, hour):
    """Resolve one full hour without crossing an accumulation reset."""
    import numpy as np

    (start, end), amount = records[hour]
    if end != hour or start >= end:
        raise ValueError("NOAA interval differs from the forecast hour")
    if start != end - 1:
        preceding = records.get(hour - 1)
        if preceding is None or preceding[0] != (start, end - 1) or preceding[1].shape != amount.shape:
            raise ValueError("NOAA runoff requires the preceding accumulation on the same grid")
        amount = amount - preceding[1]
    return np.where(np.isfinite(amount) & (amount >= 0), amount, np.nan)


def main():
    import geopandas as gpd

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cycle", help="UTC cycle as YYYY-MM-DDTHH:00:00Z")
    parser.add_argument("--forecast-hour", type=int, action="append", default=None)
    parser.add_argument("--aoi", type=Path, default=_AOI)
    args = parser.parse_args()
    cycle = datetime.fromisoformat(args.cycle)
    if (cycle.utcoffset() != UTC.utcoffset(cycle) or cycle.hour not in (0, 6, 12, 18)
            or cycle.minute or cycle.second or cycle.microsecond):
        parser.error("cycle must be one of the four UTC synoptic hours")
    hours = tuple(dict.fromkeys(args.forecast_hour or (3,)))
    if any(not 1 <= hour <= 9 for hour in hours):
        parser.error("the probe accepts forecast hours 1 through 9")
    bounds = gpd.read_parquet(args.aoi).to_crs(4326).total_bounds.tolist()
    results = []
    with httpx.Client(timeout=30) as client:
        for hour in hours:
            url = f"{_ARCHIVE}/gfs.{cycle:%Y%m%d}/{cycle:%H}/atmos/gfs.t{cycle:%H}z.sfluxgrbf{hour:03}.grib2"
            index = client.get(f"{url}.idx").raise_for_status()
            fields = []
            for parameter, level in _FIELDS:
                summary = summarize_message(read_message(client, url, index.text, parameter, level), bounds)
                fields.append({"parameter": parameter, "level": level, **summary})
            results.append({
                "forecast_hour": hour,
                "uri": url,
                "archive_index_last_modified": index.headers.get("Last-Modified"),
                "fields": fields,
            })
    print(json.dumps({"cycle": cycle.isoformat(), "bounds": bounds, "results": results}, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
