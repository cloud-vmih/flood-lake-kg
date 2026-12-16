"""Parse selected GeoNames records while retaining rejected row evidence."""

from datetime import date
from io import TextIOWrapper
from pathlib import Path
from zipfile import BadZipFile, ZipFile

from flashflood_data.pipelines.static_landing.adapters.geonames import country_member

SOURCE_ID = "geonames_vnm"
TABLE = "geonames_place_raw"
PLACE_CODES = {"PPL", "PPLL", "PPLA", "PPLA2", "PPLA3", "PPLA4"}


class GeoNamesArchiveError(ValueError):
    """An unreadable country archive prevents publishing the entire object."""


def parse_geonames(path: Path, *, object_id: str, run_id: str, parser_version: str) -> list[dict]:
    rows = []
    try:
        with (
            ZipFile(path) as archive,
            TextIOWrapper(archive.open(country_member(archive)), encoding="utf-8") as stream,
        ):
            for number, line in enumerate(stream, start=1):
                fields = line.rstrip("\r\n").split("\t")
                if len(fields) == 19 and (
                    fields[6] != "P" or fields[7] not in PLACE_CODES or fields[8] != "VN"
                ):
                    continue
                row = {
                    "object_id": object_id,
                    "geoname_id": fields[0],
                    "parser_version": parser_version,
                    "ingest_run_id": run_id,
                    "_dq_source_record_key": f"vn-line-{number}",
                }
                rows.append(row)
                try:
                    if len(fields) != 19 or not fields[0].isdigit() or not fields[1].strip():
                        raise ValueError("malformed GeoNames record")
                    lon, lat = float(fields[5]), float(fields[4])
                    if not (-180 <= lon <= 180 and -90 <= lat <= 90):
                        raise ValueError("invalid GeoNames coordinate")
                    modified = date.fromisoformat(fields[18]) if fields[18] else None
                    row.update(
                        name=fields[1].strip(),
                        ascii_name=fields[2] or None,
                        feature_class=fields[6],
                        feature_code=fields[7],
                        country_code=fields[8],
                        admin1_code=fields[10] or None,
                        admin2_code=fields[11] or None,
                        longitude=lon,
                        latitude=lat,
                        crs="EPSG:4326",
                        bbox_wgs84=[lon, lat, lon, lat],
                        source_modified_date=modified,
                        quality_status="passed",
                    )
                except ValueError:
                    row["_dq_invalid_geonames_record"] = True
                    row["_dq_source_excerpt"] = line.rstrip("\r\n")[:512]
    except (BadZipFile, ValueError, OSError, RuntimeError, NotImplementedError) as error:
        raise GeoNamesArchiveError("cannot parse the GeoNames country archive") from error
    return rows
