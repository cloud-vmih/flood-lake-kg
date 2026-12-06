"""Experimental three-hour retrospective assessment for the FloodLakeKG demo."""

from collections import deque
from math import fsum, isfinite
from numbers import Real

_WINDOW_HOURS = 3
_DRY_TRACE_MM = 1e-6


def _is_finite_number(value: object) -> bool:
    return isinstance(value, Real) and not isinstance(value, bool) and isfinite(value)


def _depth(value: float | None) -> float | None:
    if _is_finite_number(value) and value >= 0:
        return float(value)
    return None


def _complete_total(values: deque[float | None]) -> float | None:
    if len(values) == _WINDOW_HOURS and None not in values:
        return fsum(value for value in values if value is not None)
    return None


def _scs_excess(rain: float, retention: float) -> float:
    after_abstraction = rain - 0.2 * retention
    if after_abstraction <= 0:
        return 0.0
    return after_abstraction * (after_abstraction / (after_abstraction + retention))


def _classify(
    excess: float | None,
    runoff: float | None,
    excess_threshold: float,
    runoff_threshold: float,
) -> tuple[str, str, float | None]:
    ratios = [
        value / threshold
        for value, threshold in ((excess, excess_threshold), (runoff, runoff_threshold))
        if value is not None
    ]
    if not ratios:
        return "NO_DATA", "NO_DATA", None

    status = "OK" if len(ratios) == 2 else "PARTIAL"
    ranking_ratio = max(ratios)
    if status == "OK" and min(ratios) >= 1.0:
        return "PRIORITY_REVIEW", status, ranking_ratio
    if ranking_ratio >= 1.0:
        return "MONITOR", status, ranking_ratio
    return "NOT_FLAGGED", status, ranking_ratio


def assess_series(
    hours: list[dict],
    cn: float | None,
    *,
    excess_threshold: float = 8.0,
    runoff_threshold: float = 3.0,
    dry_hours: int = 6,
    dry_rain_mm: float = _DRY_TRACE_MM,
) -> list[dict]:
    """Score a contiguous hourly series for one basin, including any warm-up hours.

    Supply missing intervals as rows with null signals. The fixed CN II uses
    initial abstraction of 0.2S. Soil moisture is retained for context. Rain
    up to dry_rain_mm counts as dry for event state and keeps its observed value
    in the rolling rain sum. State becomes known on the final hour of a full
    dry gap and becomes unknown again whenever rain coverage is missing.

    The default three-hour excess and runoff thresholds are experimental.
    The returned levels indicate priority for review in this retrospective demo.
    """
    if cn is not None and (not _is_finite_number(cn) or not 0 < cn <= 100):
        raise ValueError("cn must be in (0, 100] or None")
    for name, threshold in (
        ("excess_threshold", excess_threshold),
        ("runoff_threshold", runoff_threshold),
    ):
        if not _is_finite_number(threshold) or threshold <= 0:
            raise ValueError(f"{name} must be positive and finite")
    if isinstance(dry_hours, bool) or not isinstance(dry_hours, int) or dry_hours < 1:
        raise ValueError("dry_hours must be a positive integer")
    if not _is_finite_number(dry_rain_mm) or dry_rain_mm < 0:
        raise ValueError("dry_rain_mm must be nonnegative and finite")

    retention = 25400.0 / cn - 254.0 if cn is not None else None
    rain_window: deque[float | None] = deque(maxlen=_WINDOW_HOURS)
    excess_window: deque[float | None] = deque(maxlen=_WINDOW_HOURS)
    runoff_window: deque[float | None] = deque(maxlen=_WINDOW_HOURS)
    dry_streak = 0
    event_rain = None
    event_excess = None
    assessed = []

    for hour in hours:
        rain = _depth(hour.get("rain_mm"))
        runoff = _depth(hour.get("runoff_mm"))
        if rain is None:
            dry_streak = 0
            event_rain = None
        elif rain <= dry_rain_mm:
            dry_streak += 1
            if dry_streak >= dry_hours:
                event_rain = 0.0
        else:
            dry_streak = 0
            if event_rain is not None:
                event_rain += rain

        previous_excess = event_excess
        event_excess = (
            _scs_excess(event_rain, retention)
            if event_rain is not None and retention is not None
            else None
        )
        # A reset sets cumulative excess to zero, with zero excess in that dry hour.
        excess = (
            max(0.0, event_excess - (previous_excess or 0.0)) if event_excess is not None else None
        )

        rain_window.append(rain)
        excess_window.append(excess)
        runoff_window.append(runoff)
        rain_3h = _complete_total(rain_window)
        excess_3h = _complete_total(excess_window)
        runoff_3h = _complete_total(runoff_window)
        level, status, ranking_ratio = _classify(
            excess_3h, runoff_3h, excess_threshold, runoff_threshold
        )
        assessed.append(
            {
                **hour,
                "excess_mm": excess,
                "rain_3h_mm": rain_3h,
                "excess_3h_mm": excess_3h,
                "runoff_3h_mm": runoff_3h,
                "event_rain_mm": event_rain,
                "event_excess_mm": event_excess,
                "level": level,
                "status": status,
                "ranking_ratio": ranking_ratio,
            }
        )

    return assessed
