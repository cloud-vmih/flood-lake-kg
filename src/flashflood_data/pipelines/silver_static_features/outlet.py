"""Outlet references from HydroRIVERS basin assignment and NEXT_DOWN topology."""

import json
from collections import defaultdict
from math import isfinite

from pyproj import Transformer
from shapely import STRtree, from_wkb
from shapely.geometry import Point
from shapely.ops import transform


class HydroRiverIndex:
    """Index one parsed HydroRIVERS revision for all basins in a build."""

    def __init__(self, river_records):
        self.records = {}
        self.by_basin = defaultdict(list)
        self.upstream = defaultdict(list)
        geometries = []
        for row in river_records:
            if row["geometry_wkb"] is None:
                continue
            geometries.append(from_wkb(row["geometry_wkb"]))
            if row.get("quality_status") not in {"passed", "warning"}:
                continue
            fields = json.loads(row["source_fields_json"])
            reach_id = str(int(fields["HYRIV_ID"]))
            if reach_id in self.records:
                raise ValueError("ambiguous HydroRIVERS reach revisions")
            self.records[reach_id] = row, fields
            self.by_basin[str(int(fields.get("HYBAS_L12", -1)))].append(reach_id)
            self.upstream[str(int(fields["NEXT_DOWN"]))].append(row)
        self.spatial_index = STRtree(geometries)

    def intersects(self, geometry):
        return self.spatial_index.query(geometry, predicate="intersects").size > 0


def derive_outlet_hint(basin_id, geometry, river_records, *, processing_crs, tolerance_m):
    """Locate a basin's outgoing reach without assuming coordinate digitization order.

    NEXT_DOWN must leave HYBAS_L12. The endpoint connected to the downstream reach
    fixes orientation; crossings are ordered toward that endpoint. Terminal or
    ambiguous links deliberately produce no reference rather than guessing.
    """
    project = Transformer.from_crs("EPSG:4326", processing_crs, always_xy=True).transform
    unproject = Transformer.from_crs(processing_crs, "EPSG:4326", always_xy=True).transform
    polygon = transform(project, geometry)
    network = river_records if isinstance(river_records, HydroRiverIndex) else HydroRiverIndex(river_records)
    records = network.records
    local_reaches = network.by_basin.get(str(basin_id), ())
    terminal_sinks = []
    for reach_id in local_reaches:
        row, fields = records[reach_id]
        if int(fields.get("ENDORHEIC", 0)) == 1 and int(fields["NEXT_DOWN"]) == 0:
            terminal_sinks.append((reach_id, row))
    if terminal_sinks:
        sinks = []
        for reach_id, row in sorted(terminal_sinks):
            line = transform(Transformer.from_crs(row["crs"], processing_crs, always_xy=True).transform,
                             from_wkb(row["geometry_wkb"]))
            incoming = network.upstream.get(reach_id, ())
            point = None
            method = "unresolved_terminal_orientation"
            used_ids = {row["object_id"]}
            if line.geom_type == "LineString" and not line.is_empty and incoming:
                endpoints = [Point(line.coords[0]), Point(line.coords[-1])]
                votes = [0, 0]
                for up_row in incoming:
                    upstream_line = transform(Transformer.from_crs(up_row["crs"], processing_crs, always_xy=True).transform,
                                              from_wkb(up_row["geometry_wkb"]))
                    linked = [endpoint.distance(upstream_line) <= 2 for endpoint in endpoints]
                    if sum(linked) == 1:
                        votes[0] += int(linked[0])
                        votes[1] += int(linked[1])
                        used_ids.add(up_row["object_id"])
                if (votes[0] > 0) != (votes[1] > 0):
                    downstream_endpoint = endpoints[1 if votes[0] else 0]
                    if polygon.buffer(tolerance_m).covers(downstream_endpoint):
                        coordinate = transform(unproject, downstream_endpoint)
                        point = [coordinate.x, coordinate.y]
                        method = "terminal-opposite-incoming-junction-v1"
            endpoint_candidates = ([list(transform(unproject, Point(coordinate)).coords[0])
                                    for coordinate in (line.coords[0], line.coords[-1])]
                                   if line.geom_type == "LineString" and not line.is_empty else [])
            sinks.append({"reach_id": reach_id, "point": point, "selection_method": method,
                          "endpoint_candidates": endpoint_candidates,
                          "object_ids": sorted(used_ids)})
        # HydroRIVERS can terminate several NEXT_DOWN=0 reaches at the same
        # physical sink cell. A terminal endpoint at an independently oriented
        # terminal's sink is that same receptor in this single-direction network.
        # Never propagate an unvalidated endpoint or resolve both-endpoint ties.
        known = [sink for sink in sinks if sink["point"] is not None]
        for sink in sinks:
            if sink["point"] is not None:
                continue
            row = records[sink["reach_id"]][0]
            line = transform(Transformer.from_crs(row["crs"], processing_crs, always_xy=True).transform,
                             from_wkb(row["geometry_wkb"]))
            if line.geom_type != "LineString" or line.is_empty:
                continue
            matches = [
                [reference for reference in known
                 if Point(endpoint).distance(transform(project, Point(reference["point"]))) <= 2]
                for endpoint in (line.coords[0], line.coords[-1])
            ]
            if bool(matches[0]) == bool(matches[1]):
                continue
            references = matches[0] or matches[1]
            points = [transform(project, Point(reference["point"])) for reference in references]
            if any(a.distance(b) > 2 for a in points for b in points):
                continue
            selected = min(references, key=lambda item: item["reach_id"])
            sink.update(point=selected["point"], selection_method="terminal-shared-validated-sink-junction-v1",
                        shared_sink_reference_reach_id=selected["reach_id"],
                        object_ids=sorted(set(sink["object_ids"]) | set(selected["object_ids"])))
        return {
            "kind": "endorheic", "point": None,
            "sink_reach_ids": sorted(reach_id for reach_id, _ in terminal_sinks),
            "sinks": sinks,
            "object_ids": sorted({oid for sink in sinks for oid in sink["object_ids"]}),
            "candidate_count": len(terminal_sinks),
            "selection_method": "hydrorivers-endorheic-classification-v1",
        }
    candidates = []
    for reach_id in local_reaches:
        row, fields = records[reach_id]
        downstream_id = str(int(fields["NEXT_DOWN"]))
        target = records.get(downstream_id)
        if target is None or str(int(target[1].get("HYBAS_L12", -1))) == str(basin_id):
            continue
        line = transform(Transformer.from_crs(row["crs"], processing_crs, always_xy=True).transform,
                         from_wkb(row["geometry_wkb"]))
        following = transform(Transformer.from_crs(target[0]["crs"], processing_crs, always_xy=True).transform,
                              from_wkb(target[0]["geometry_wkb"]))
        if line.geom_type != "LineString" or line.is_empty or following.is_empty:
            continue
        endpoints = [Point(line.coords[0]), Point(line.coords[-1])]
        distances = [point.distance(following) for point in endpoints]
        # NEXT_DOWN adjacency must be supported geometrically, not only by an ID.
        if min(distances) > 2 or abs(distances[0] - distances[1]) < 1e-6:
            continue
        forward = distances[1] < distances[0]
        endpoint = endpoints[1 if forward else 0]
        crossing = line.intersection(polygon.boundary)
        points = ([crossing] if crossing.geom_type == "Point" else
                  list(crossing.geoms) if crossing.geom_type == "MultiPoint" else [])
        if points:
            point = max(points, key=line.project) if forward else min(points, key=line.project)
        elif endpoint.distance(polygon.boundary) <= tolerance_m:
            point = endpoint
        else:
            continue
        score = float(fields["UPLAND_SKM"])
        if not isfinite(score) or score <= 0:
            continue
        lonlat = transform(unproject, point)
        candidates.append({
            "kind": "exorheic", "point": [lonlat.x, lonlat.y], "source_reach_id": reach_id,
            "downstream_reach_id": downstream_id, "upstream_area_km2": score,
            "object_ids": sorted({row["object_id"], target[0]["object_id"]}),
            "selection_method": "hydrorivers-next-down-outgoing-v1",
        })
    candidates.sort(key=lambda item: (-item["upstream_area_km2"], item["source_reach_id"]))
    if not candidates:
        return None
    if len(candidates) > 1 and abs(candidates[0]["upstream_area_km2"] - candidates[1]["upstream_area_km2"]) < 1e-9:
        return None
    return {**candidates[0], "candidate_count": len(candidates)}
