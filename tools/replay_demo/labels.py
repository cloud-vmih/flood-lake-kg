"""Place administrative labels inside the displayed portion of each boundary."""

import json

from shapely import from_wkb, get_parts, make_valid


def map_admin_labels(rows, scope, event_places):
    labels = []
    for row in rows:
        fields = json.loads(row["fields"])
        commune = row["source"] == "sonla_admin_2025"
        name = (fields.get("a03_ten" if commune else "NAME_2") or "").strip()
        if not name:
            continue
        boundary = from_wkb(bytes.fromhex(row["wkb"]))
        visible = (boundary if boundary.is_valid else make_valid(boundary)).intersection(scope)
        parts = [part for part in get_parts(visible) if part.area > 0]
        if not parts:
            continue
        anchor = max(parts, key=lambda part: part.area).representative_point()
        normalized = name.casefold()
        linked = commune and any(
            place.casefold() == normalized or place.casefold().startswith(normalized + " ")
            for place in event_places
        )
        labels.append(
            {
                "id": row["id"],
                "name": name,
                "tier": "commune" if commune else "district",
                "coordinates": [round(anchor.x, 6), round(anchor.y, 6)],
                "event_linked": linked,
                "visible_area": visible.area,
            }
        )
    return sorted(labels, key=lambda label: (-label["visible_area"], label["name"], label["id"]))
