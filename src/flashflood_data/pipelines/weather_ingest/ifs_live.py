"""Civil-day forecast bounds for live IFS acquisition and parsing."""

from collections.abc import Mapping
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

IFS_HOURLY_TOTALS = frozenset({"precipitation", "runoff"})
IFS_CYCLE_STEP = timedelta(hours=6)
_VIETNAM = ZoneInfo("Asia/Ho_Chi_Minh")
_HOUR = timedelta(hours=1)
_MAX_LIVE_HOURS = 36


def ifs_cycle_time(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("IFS cycle time must be timezone-aware")
    utc = value.astimezone(UTC)
    if utc.hour % 6 or utc.minute or utc.second or utc.microsecond:
        raise ValueError("IFS cycle time must align to 00/06/12/18 UTC")
    return utc


def _utc_text(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def plan_ifs_day(cycle_time: datetime, target_day: date) -> dict[str, str | int]:
    """Request lead zero through midnight, capped for an older live cycle."""
    cycle = ifs_cycle_time(cycle_time)
    start = datetime.combine(target_day, time.min, _VIETNAM).astimezone(UTC)
    end = datetime.combine(target_day + timedelta(days=1), time.min, _VIETNAM).astimezone(UTC)
    if cycle >= end or cycle + (_MAX_LIVE_HOURS - 1) * _HOUR < start:
        raise ValueError("IFS live cycle does not reach the target day")
    return {
        "cycle_time": _utc_text(cycle),
        "target_day": target_day.isoformat(),
        "day_start_utc": _utc_text(start),
        "day_end_utc": _utc_text(end),
        "forecast_hours": min((end - cycle) // _HOUR + 1, _MAX_LIVE_HOURS),
    }


def ifs_day_bounds(options: Mapping[str, object]) -> tuple[datetime, datetime] | None:
    if "day_start_utc" not in options and "day_end_utc" not in options:
        return None
    start = datetime.fromisoformat(str(options.get("day_start_utc")))
    end = datetime.fromisoformat(str(options.get("day_end_utc")))
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("IFS day bounds must be timezone-aware")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if start.astimezone(_VIETNAM).time() != time.min or end - start != timedelta(days=1):
        raise ValueError("IFS day bounds must span one Vietnam calendar day")
    return start, end


def ifs_forecast_hour(value: object) -> datetime:
    """Open-Meteo returns ISO times without an offset when timezone=UTC."""
    hour = datetime.fromisoformat(str(value))
    if hour.tzinfo is None:
        hour = hour.replace(tzinfo=UTC)
    hour = hour.astimezone(UTC)
    if hour.minute or hour.second or hour.microsecond:
        raise ValueError("IFS provider returned a timestamp off the hourly grid")
    return hour


def ifs_requested_day_hours(
    options: Mapping[str, object],
    bounds: tuple[datetime, datetime],
    cycle: datetime,
) -> tuple[datetime, ...]:
    """Enumerate the requested lead hours that intersect the target day."""
    forecast_hours = options.get("forecast_hours")
    if type(forecast_hours) is not int or not 1 <= forecast_hours <= _MAX_LIVE_HOURS:
        raise ValueError("IFS live forecast_hours must be between 1 and 36")
    day_start, day_end = bounds
    first = max(day_start, cycle)
    last = min(day_end, cycle + (forecast_hours - 1) * _HOUR)
    if last < first:
        raise ValueError("IFS requested forecast hours do not reach the target day")
    return tuple(first + offset * _HOUR for offset in range((last - first) // _HOUR + 1))


def validate_ifs_cycle(
    document: Mapping[str, object], source_cycle_id: str, cycle: datetime,
) -> None:
    if (
        document.get("source_cycle_id") != source_cycle_id
        or ifs_forecast_hour(document.get("model_run_time")) != ifs_cycle_time(cycle)
    ):
        raise ValueError("IFS provider document does not match the planned model cycle")


def ifs_day_contains(
    variable: str,
    hour: datetime,
    bounds: tuple[datetime, datetime],
    cycle_time: datetime,
) -> bool:
    start, end = bounds
    if variable in IFS_HOURLY_TOTALS:
        return max(start, cycle_time) < hour <= end
    return max(start, cycle_time) <= hour < end
