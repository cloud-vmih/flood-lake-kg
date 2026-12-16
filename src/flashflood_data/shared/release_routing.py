"""Requests shared by the dashboard API and the release routing service."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class ReleaseRoadContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str = Field(pattern=r"^[a-z0-9-]+$", max_length=150)
    target_time: AwareDatetime
    vehicle_profile_id: str = Field(default="car", min_length=1, max_length=80)


class MapPoint(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, strict=True)

    longitude: float = Field(ge=-180, le=180)
    latitude: float = Field(ge=-90, le=90)


RouteEndpoint = Annotated[str, Field(min_length=1, max_length=180)] | MapPoint


class ReleaseRouteRequest(ReleaseRoadContext):
    origin: RouteEndpoint
    destination: RouteEndpoint
    policy_mode: Literal["published", "strict"] = "published"
    lookahead_hours: int = Field(default=0, ge=0, le=6)
