"""Canonical settlement identity, geographic assignment, and source matching."""

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from hashlib import sha256
from unicodedata import normalize

from shapely import to_wkb
from shapely.geometry import Point
from shapely.strtree import STRtree

from flashflood_data.pipelines.silver_road_access_points.reader import WGS84, project


@dataclass(frozen=True)
class Place:
    source: str
    feature: str
    object_id: str
    name: str | None
    kind: str
    point: Point
    commune: str | None = None
    basin: str | None = None

    @property
    def key(self):
        return (self.source, self.feature)

    @property
    def ref(self):
        return {
            "source_id": self.source,
            "source_feature_id": self.feature,
            "source_object_id": self.object_id,
        }


class Boundaries:
    def __init__(self, areas):
        self.codes, self.geometries = zip(*areas, strict=True)
        self.index = STRtree(self.geometries)

    def matches(self, point):
        return sorted({self.codes[i] for i in self.index.query(point, predicate="covered_by")})


def assign_places(places, communes: Boundaries, basins: Boundaries):
    """Keep points within Son La and avoid guessing where boundaries overlap."""
    for item in places:
        admin_matches = communes.matches(item.point)
        if not admin_matches:
            continue
        basin_matches = basins.matches(item.point)
        yield replace(
            item,
            commune=admin_matches[0] if len(admin_matches) == 1 else None,
            basin=basin_matches[0] if len(basin_matches) == 1 else None,
        )


def _normalized_name(place):
    return " ".join(normalize("NFC", place.name or "").casefold().split())


def _key_from_ref(ref):
    return ref["source_id"], ref["source_feature_id"]


def _matches(osm, geo, aliases, max_distance):
    # Query once on the projected OSM points, then restrict by name, commune and type.
    if not osm or not geo:
        return {}, set()
    metric = "EPSG:32648"
    osm_xy = [project(item.point, WGS84, metric) for item in osm]
    tree = STRtree(osm_xy)
    pairs = defaultdict(list)
    reverse = Counter()
    for place in geo:
        name = _normalized_name(place)
        if not (place.commune and name):
            continue
        xy = project(place.point, WGS84, metric)
        for index in tree.query(xy, predicate="dwithin", distance=max_distance):
            candidate = osm[index]
            if candidate.commune != place.commune or _normalized_name(candidate) != name:
                continue
            if place.kind != "populated_place" and candidate.kind != place.kind:
                continue
            pairs[place.key].append(candidate)
            reverse[candidate.key] += 1
    accepted = {}
    ambiguous = set()
    for key, candidates in pairs.items():
        linked = [
            p for p in candidates if aliases.get(key) and aliases.get(key) == aliases.get(p.key)
        ]
        if len(linked) == 1:
            accepted[key] = linked[0]
            continue
        if len(candidates) == 1:
            candidate = candidates[0]
            same_id = (
                not aliases.get(key)
                or not aliases.get(candidate.key)
                or (aliases[key] == aliases[candidate.key])
            )
            if reverse[candidate.key] == 1 and same_id:
                accepted[key] = candidate
                continue
        ambiguous.add(key)
        ambiguous.update(candidate.key for candidate in candidates)
    return accepted, ambiguous


def catalog_rows(places, previous, *, version, boundary_version, basin_version, run_id):
    previous_aliases = {}
    by_key = {}
    inherited_groups = defaultdict(list)
    for row in previous:
        for ref in json.loads(row["source_refs"]):
            key = _key_from_ref(ref)
            if previous_aliases.setdefault(key, row["settlement_id"]) != row["settlement_id"]:
                raise ValueError("settlement aliases must belong to one canonical ID")
    for item in places:
        if item.key in by_key:
            raise ValueError(f"duplicate settlement source key {item.key}")
        by_key[item.key] = item
        if inherited := previous_aliases.get(item.key):
            inherited_groups[inherited].append(item)
    groups = list(inherited_groups.values())
    grouped = {item.key for group in groups if len(group) > 1 for item in group}
    osm = [
        item
        for item in places
        if item.source == "geofabrik_vietnam_snapshot" and item.key not in grouped
    ]
    geo = [item for item in places if item.source == "geonames_vnm" and item.key not in grouped]
    matches, ambiguous = _matches(osm, geo, previous_aliases, 100)
    groups = [group for group in groups if len(group) > 1]
    targets = {item.key for item in matches.values()}
    groups.extend([by_key[key], item] for key, item in matches.items())
    groups.extend([item] for item in places if item.key not in grouped | targets | matches.keys())
    rows = []
    for group in groups:
        # Prefer OSM geometry for matched features and use the source spelling when available.
        primary = min(group, key=lambda item: item.key)
        inherited_ids = {
            previous_aliases[item.key] for item in group if item.key in previous_aliases
        }
        if len(inherited_ids) > 1:
            raise ValueError("automatic matching cannot merge existing canonical settlement IDs")
        settlement_id = (
            next(iter(inherited_ids), None) or sha256("\0".join(primary.key).encode()).hexdigest()
        )
        warned = any(item.key in ambiguous for item in group) or not (
            primary.commune and primary.basin
        )
        rows.append(
            {
                "settlement_id": settlement_id,
                "settlement_version": version,
                "name": primary.name or next((item.name for item in group if item.name), None),
                "settlement_type": primary.kind,
                "geometry_wkb": to_wkb(primary.point),
                "crs": WGS84,
                "commune_code": primary.commune,
                "boundary_version": boundary_version,
                "basin_id": primary.basin,
                "basin_version": basin_version if primary.basin else None,
                **primary.ref,
                "source_refs": json.dumps(
                    [item.ref for item in sorted(group, key=lambda item: item.key)], sort_keys=True
                ),
                "quality_status": "warning" if warned else "passed",
                "pipeline_run_id": run_id,
            }
        )
    if len({row["settlement_id"] for row in rows}) != len(rows):
        raise ValueError("settlement canonical IDs are not unique")
    return sorted(rows, key=lambda row: row["settlement_id"])
