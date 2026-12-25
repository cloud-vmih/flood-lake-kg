"""Replay request, clock and immutable references to the published release."""

from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

JOB = "gold_flood_replay"
MAX_SLOTS = 72


class ReplayRequest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    flood_event_id: str = Field(min_length=1)
    event_revision: int = Field(gt=0)
    timeline_start: AwareDatetime
    timeline_end: AwareDatetime
    warmup_start: AwareDatetime
    slot_step_minutes: Literal[60] = 60
    replay_kind: Literal["retrospective"] = "retrospective"
    release_ids: tuple[str, ...] = Field(min_length=1, max_length=MAX_SLOTS)
    fill_missing: bool = False
    upgrade_assessment_windows: bool = False

    @model_validator(mode="after")
    def validate_timeline(self):
        for name in ("timeline_start", "timeline_end", "warmup_start"):
            stamp = getattr(self, name).astimezone(UTC)
            if stamp.minute or stamp.second or stamp.microsecond:
                raise ValueError("replay requires UTC-hour aligned times")
            object.__setattr__(self, name, stamp)
        hours = (self.timeline_end - self.timeline_start) // timedelta(hours=1)
        if not 1 <= hours <= MAX_SLOTS or self.warmup_start >= self.timeline_start:
            raise ValueError("replay requires a bounded timeline and warm-up before the first slot")
        if len(set(self.release_ids)) != len(self.release_ids):
            raise ValueError("replay release IDs must be unique")
        if self.upgrade_assessment_windows and not self.fill_missing:
            raise ValueError("assessment window upgrades require automatic replay fill")
        if self.fill_missing and not 3 <= (self.timeline_start - self.warmup_start) // timedelta(hours=1) <= 168:
            raise ValueError("automatic replay requires 3 to 168 hours of warm-up")
        object.__setattr__(self, "release_ids", tuple(sorted(self.release_ids)))
        return self

    @property
    def targets(self) -> tuple[datetime, ...]:
        step = timedelta(minutes=self.slot_step_minutes)
        return tuple(self.timeline_start + index * step for index in range(
            (self.timeline_end - self.timeline_start) // step,
        ))


def replay_slots(request: ReplayRequest, releases: dict[datetime, dict], *, assessed_gaps=()) -> list[dict]:
    if releases.keys() - set(request.targets):
        raise ValueError("release target is outside the replay timeline")
    result = []
    for index, target in enumerate(request.targets):
        release = releases.get(target)
        result.append({
            "slot_index": index,
            "slot_time": target,
            "assessment_set_refs": list(release["assessment_set_ids"]) if release else [],
            "release_refs": [{
                "release_id": release["release_id"], "product_view": "CURRENT",
                "target_time": target.isoformat(),
            }] if release else [],
            "data_status": "OK" if release else "NO_DATA",
            "coverage_summary": release.get("coverage_summary", {}) if release else {},
            "reason_codes": [] if release else [
                "INSUFFICIENT_ASSESSMENT_INPUT" if target in assessed_gaps else "NO_PUBLISHED_RELEASE",
            ],
        })
    return result
