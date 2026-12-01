"""Domain identities and compute batches for Silver static features."""

from pydantic import BaseModel, ConfigDict, Field, model_validator


class BasinKey(BaseModel):
    """Identify one basin at one geometry version."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        str_strip_whitespace=True,
    )

    basin_id: str = Field(min_length=1)
    basin_version: str = Field(min_length=1)


class StaticFeatureBatch(BaseModel):
    """Describe one compute batch without carrying geometry or raster pixels."""

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        str_strip_whitespace=True,
    )

    batch_id: str = Field(min_length=1)
    basins: tuple[BasinKey, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def require_unique_basins(self) -> "StaticFeatureBatch":
        keys = {
            (basin.basin_id, basin.basin_version)
            for basin in self.basins
        }
        if len(keys) != len(self.basins):
            raise ValueError("batch must not contain duplicate basin keys")
        return self