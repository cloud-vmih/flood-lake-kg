"""Requests shared by the dashboard API and the release routing service."""

from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class ReleaseRoadContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str = Field(pattern=r"^[a-z0-9-]+$", max_length=150)
    target_time: AwareDatetime
    vehicle_profile_id: str = Field(default="car", min_length=1, max_length=80)


class ReleaseRouteRequest(ReleaseRoadContext):
    origin: str = Field(min_length=1, max_length=180)
    destination: str = Field(min_length=1, max_length=180)
    policy_mode: Literal["published", "strict"] = "published"
    lookahead_hours: int = Field(default=0, ge=0, le=6)
