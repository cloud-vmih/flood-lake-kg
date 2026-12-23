"""Requests for provisional simulation results. No release identifier is accepted."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, model_validator

from flashflood_data.shared.release_routing import RouteEndpoint

EdgeId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,128}$")]


class PreviewQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["points", "compare", "explain", "route-graph", "graph-links"]
    target_time: AwareDatetime
    basin_id: str | None = Field(default=None, pattern=r"^[0-9]{1,24}$")
    mode: Literal["nearby", "upstream", "downstream"] = "nearby"
    hops: int = Field(default=1, ge=1, le=2)
    road_edge_ids: list[EdgeId] = Field(default_factory=list, max_length=12)
    node_kind: Literal["BasinNode", "RoadEdgeNode", "CrossingNode", "RiverReachNode", "FacilityNode",
                       "SettlementNode", "AccessPointNode", "FloodEventNode"] | None = None
    node_id: EdgeId | None = None
    offset: int = Field(default=0, ge=0)
    origin: RouteEndpoint | None = None
    destination: RouteEndpoint | None = None
    policy_mode: Literal["published", "strict"] = "published"

    @model_validator(mode="after")
    def require_graph_node(self):
        if self.action == "graph-links" and (self.node_kind is None or self.node_id is None):
            raise ValueError("Graph expansion requires a supported node type and ID")
        return self


class PreviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    simulation_id: str = Field(pattern=r"^sim-[0-9a-f]{32}$")
    sequence: int = Field(ge=1, le=24)
    revision: str = Field(pattern="^[a-f0-9]{64}$")
    query: PreviewQuery

    @property
    def preview_id(self):
        return f"preview-{self.sequence}-{self.revision}"


class LivePreviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    scope_id: str = Field(pattern=r"^basins-[a-f0-9]{24}$")
    revision: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    graph_version: str | None = Field(default=None, min_length=1, max_length=128)
    query: PreviewQuery | None = None

    @model_validator(mode="after")
    def require_pinned_query(self):
        if self.query is not None and not (self.revision and self.graph_version):
            raise ValueError("Live preview queries require an exact revision and graph")
        return self

    @property
    def preview_id(self):
        return f"live-preview-{self.revision}"
