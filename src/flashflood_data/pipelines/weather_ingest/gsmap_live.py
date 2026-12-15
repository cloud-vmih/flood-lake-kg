"""Parse Gauge NOW listing entries and choose a bounded set of live windows."""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from flashflood_data.pipelines.weather_ingest.models import WeatherWindow

_NOW_FILENAME = re.compile(r"gsmap_gauge_now\.(\d{8})\.(\d{4})(?:_(\d{4}))?\.dat(?:\.gz)?")


@dataclass(frozen=True)
class GsmapNowAsset:
    """One Gauge NOW file and its window as advertised in the listing."""

    window: WeatherWindow
    filename: str
    url: str
    revision: str | None


def parse_now_asset(
    filename: str, directory_url: str, facts: Mapping[str, str]
) -> GsmapNowAsset | None:
    """Accept the start-only and start/end names documented by JAXA."""
    match = _NOW_FILENAME.fullmatch(filename)
    if match is None or facts.get("type", "").lower() in {"dir", "cdir", "pdir"}:
        return None
    date, start_label, end_label = match.groups()
    try:
        start = datetime.strptime(date + start_label, "%Y%m%d%H%M").replace(tzinfo=UTC)
    except ValueError:
        return None
    end = start + timedelta(hours=1)
    valid_end_labels = {None, end.strftime("%H%M"), (end - timedelta(minutes=1)).strftime("%H%M")}
    if start.minute not in (0, 30) or end_label not in valid_end_labels:
        return None
    modified = facts.get("modify")
    return GsmapNowAsset(
        window=WeatherWindow(start=start, end=end),
        filename=filename,
        url=f"{directory_url.rstrip('/')}/{filename}",
        revision=f"{modified}:{facts.get('size', '')}" if modified else None,
    )


def select_now_windows(
    available: Iterable[GsmapNowAsset],
    committed: Mapping[datetime, str | None],
    *,
    expected_end: datetime,
    limit: int,
    start_at: datetime | None = None,
) -> tuple[GsmapNowAsset, ...]:
    """Select the newest advertised interval first, then recent gaps or revisions."""
    if limit < 1:
        raise ValueError("GSMaP NOW discovery limit must be positive")
    pending = []
    for asset in sorted(available, key=lambda item: item.window.end, reverse=True):
        window = asset.window
        if window.end > expected_end or (start_at is not None and window.start < start_at):
            continue
        previous = committed.get(window.end)
        changed = previous is not None and asset.revision is not None and previous != asset.revision
        if window.end not in committed or changed:
            pending.append(asset)
        if len(pending) == limit:
            break
    return tuple(pending)
