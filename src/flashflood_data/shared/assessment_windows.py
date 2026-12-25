"""References to assessment sets read from a release's existing Gold snapshot."""

from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class AssessmentWindowRef(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    target_time: AwareDatetime
    window_hours: Literal[1, 3, 6]
    assessment_set_id: str = Field(min_length=1)


def validate_window_refs(
    refs: tuple[AssessmentWindowRef, ...] | None,
    targets: tuple[datetime, ...],
    primary_sets: tuple[str, ...],
    run_mode: str,
) -> None:
    if refs is None:
        return
    keys = [(ref.target_time, ref.window_hours) for ref in refs]
    if (run_mode == "simulation" or len(set(keys)) != len(keys)
            or len({ref.assessment_set_id for ref in refs}) != len(refs)
            or {ref.target_time for ref in refs} != set(targets)
            or {ref.target_time for ref in refs if ref.window_hours == 3} != set(targets)
            or {ref.assessment_set_id for ref in refs if ref.window_hours == 3} != set(primary_sets)):
        raise ValueError("Assessment window references do not match the release and its 3-hour sets")
