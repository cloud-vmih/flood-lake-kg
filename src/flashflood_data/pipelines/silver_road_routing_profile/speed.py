"""OSM direction and vehicle access, speed provenance, and travel time."""

import math
import re

_SPEED = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*(km/h|kmh|kph|mph)?")
_YES = {"yes", "true", "1"}
_NO = {"no", "false", "0"}
_PROHIBITED = {"no", "private", "destination", "delivery", "customers", "agricultural", "forestry"}


def _specific_tags(keys, direction):
    for key in keys:
        yield f"{key}:{direction}"
        if ":" in key:
            base, vehicle = key.split(":", 1)
            yield f"{base}:{direction}:{vehicle}"
        yield key


def _tag(tags, keys):
    """Return the first explicit rule and flag any applicable unevaluated override."""
    conditional = False
    for key in keys:
        conditional |= f"{key}:conditional" in tags
        if key in tags:
            return tags[key], conditional
    return None, conditional


def _access(edge, tags, profile, provider_direction, direction, flags):
    # Graph forward follows the normalized geometry, including reversed OSM -1.
    oneway_keys = tuple(f"oneway:{tag}" for tag in profile.access_tags if tag != "access")
    oneway, conditional = _tag(tags, (*oneway_keys, "oneway"))
    if conditional:
        flags.add("oneway_conditional")
        return "unknown"
    if oneway in _YES:
        if provider_direction == "backward":
            return "prohibited"
    elif oneway == "-1":
        if provider_direction == "forward":
            return "prohibited"
    elif oneway not in _NO:
        if oneway is not None:
            flags.add("oneway_unrecognized")
            return "unknown"
        if edge.get("oneway") and direction == "reverse":
            return "prohibited"

    access, conditional = _tag(tags, _specific_tags(profile.access_tags, provider_direction))
    if conditional:
        flags.add("access_conditional")
        return "unknown"
    if access in _PROHIBITED:
        return "prohibited"
    if access in {"yes", "permissive", "designated", "official"}:
        return "allowed"
    if access is not None:
        flags.add("access_unrecognized")
        return "unknown"

    highway = edge.get("highway_class")
    if highway in profile.default_allowed_classes:
        flags.add("access_policy_default")
        return "allowed"
    if highway in profile.default_prohibited_classes:
        flags.add("access_policy_default")
        return "prohibited"
    flags.add("access_unmapped")
    return "unknown"


def _maxspeed(tags, profile, direction, flags):
    keys = (*(f"maxspeed:{tag}" for tag in profile.speed_tags), "maxspeed")
    limit, conditional = _tag(tags, _specific_tags(keys, direction))
    if conditional:
        flags.add("maxspeed_conditional_unevaluated")
    if limit is None:
        return None
    match = _SPEED.fullmatch(limit)
    if match is not None:
        kmh = float(match[1]) * (1.609344 if match[2] == "mph" else 1)
        if math.isfinite(kmh) and kmh > 0:
            return kmh
    flags.add("maxspeed_unrecognized")
    return None


def build_direction(edge, osm_tags, terrain, profile, direction):
    """Build one directed profile in graph orientation from pinned OSM evidence."""
    if direction not in ("forward", "reverse"):
        raise ValueError("unsupported road travel direction")
    tags = {key: value.strip().lower() for key, value in osm_tags.items()}
    original_forward = (direction == "forward") != (tags.get("oneway") == "-1")
    provider_direction = "forward" if original_forward else "backward"
    flags = set(terrain.get("quality_flags", ()))
    if not tags:
        flags.add("missing_osm_tags")
    access = _access(edge, tags, profile, provider_direction, direction, flags)
    estimate = profile.speed_kmh_by_class.get(edge.get("highway_class"))
    if estimate is None and profile.fallback is not None:
        estimate = profile.fallback
        flags.add("fallback_speed")
    limit = _maxspeed(tags, profile, provider_direction, flags)

    kmh = source = base = adjusted = None
    adjustments = []
    if estimate is None:
        flags.add("missing_base_speed")
    else:
        kmh = estimate.kmh
        source = f"{estimate.kind}:{estimate.source}"
        if estimate.kind == "assumed":
            flags.add("assumed_base_speed")
        if limit is not None and limit < kmh:
            kmh = limit
            source += "|osm_maxspeed"
            flags.add("osm_speed_capped")
        if access == "allowed":
            base = float(edge["length_m"]) * 3.6 / kmh
            adjusted = base
            for value, rules in (
                (tags.get("surface") or edge.get("surface"), profile.surface_adjustments),
                (tags.get("smoothness"), profile.smoothness_adjustments),
            ):
                rule = rules.get(value)
                if rule:
                    adjusted /= rule.speed_factor
                    adjustments.append(rule.source)
            uphill = profile.uphill_adjustment
            grade = terrain.get(f"{direction}_uphill_grade_p95_pct")
            if (
                uphill
                and grade is not None and math.isfinite(grade) and grade >= 0
                and (terrain["dem_coverage_fraction"] >= uphill.minimum_coverage_fraction)
            ):
                if uphill.maximum_grade_pct is not None and grade > uphill.maximum_grade_pct:
                    flags.add("grade_adjustment_capped")
                    grade = uphill.maximum_grade_pct
                adjusted *= 1 + grade * uphill.seconds_factor_per_grade_pct
                adjustments.append(uphill.source)
            elif uphill:
                flags.add("grade_adjustment_unavailable")
            if not adjustments:
                flags.add("no_calibrated_adjustment")

    return {
        "access_status": access,
        "base_speed_kmh": kmh,
        "base_travel_time_s": base,
        "adjusted_travel_time_s": adjusted,
        "speed_source": source,
        "adjustment_sources": adjustments,
        "quality_flags": sorted(flags),
    }
