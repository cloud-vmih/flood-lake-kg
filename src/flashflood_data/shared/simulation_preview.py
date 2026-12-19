"""Requests for provisional simulation results. No release identifier is accepted."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints

from flashflood_data.shared.release_routing import RouteEndpoint

EdgeId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,128}$")]


class PreviewQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["points", "compare", "explain", "route-graph"]
    target_time: AwareDatetime
    basin_id: str | None = Field(default=None, pattern=r"^[0-9]{1,24}$")
    mode: Literal["nearby", "upstream", "downstream"] = "nearby"
    hops: int = Field(default=1, ge=1, le=2)
    road_edge_ids: list[EdgeId] = Field(default_factory=list, max_length=12)
    origin: RouteEndpoint | None = None
    destination: RouteEndpoint | None = None
    policy_mode: Literal["published", "strict"] = "published"


class PreviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    simulation_id: str = Field(pattern=r"^sim-[0-9a-f]{32}$")
    sequence: int = Field(ge=1, le=24)
    revision: str = Field(pattern="^[a-f0-9]{64}$")
    query: PreviewQuery

    @property
    def preview_id(self):
        return f"preview-{self.sequence}-{self.revision}"
