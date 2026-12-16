"""Select a single bounded maintenance action from Iceberg metadata."""

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from flashflood_data.shared.iceberg_maintenance import WEATHER_MANIFEST_TABLES

_UTC = timezone.utc  # noqa: UP017 - Spark Python 3.10
PIPELINE = "iceberg_weather_maintenance"
MANIFEST_TABLES = tuple(".".join(identifier) for identifier in WEATHER_MANIFEST_TABLES)
OBSERVED_TABLES = (*MANIFEST_TABLES, "silver.basin_weather_value")
MIB = 1024**2
META_SMALL_BYTES = MIB // 2
META_MINIMUM = 128
BRONZE_TABLE = "bronze.weather_raster_slice"
BRONZE_SMALL_BYTES = 8 * MIB
BRONZE_MINIMUM = 256
INTERVAL = timedelta(days=1)
MAX_REWRITE_FILES = 256
COLD_AGE = timedelta(days=2)
Operation = Literal["manifests", "parquet"]
_META_KEYS = {
    "meta.object_lifecycle": ("object_id", "last_checked_at"),
    "meta.pipeline_runs": ("pipeline_run_id", "started_at"),
    "meta.quality_results": ("pipeline_run_id", "checked_at"),
    "meta.source_objects": ("object_id", "retrieved_at"),
}


class MetaRule(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    key: str
    timestamp: str
    automatic: bool = False


class MaintenancePolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    scheduled_mode: Literal["inspect", "apply"] = "inspect"
    manifest_minimum: int = Field(default=128, ge=2)
    writer_quiet_minutes: int = Field(default=2, ge=1)
    minimum_available_mib: int = Field(default=2048, ge=512)
    meta: dict[str, MetaRule]

    @model_validator(mode="after")
    def allowed_meta_columns(self):
        for name, rule in self.meta.items():
            if _META_KEYS.get(name) != (rule.key, rule.timestamp):
                raise ValueError(f"unsupported keyed meta table or columns: {name}")
        return self


class BronzeScope(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    source_id: str = Field(pattern=r"^[a-z0-9_]{1,64}$")
    month: str = Field(pattern=r"^\d{4}-\d{2}$")

    @model_validator(mode="after")
    def valid_month(self):
        self.bounds()
        return self

    def bounds(self) -> tuple[date, date]:
        start = date.fromisoformat(self.month + "-01")
        end = (start + timedelta(days=32)).replace(day=1)
        return start, end


class MaintenanceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: Literal["inspect", "apply"] = "inspect"
    tables: tuple[str, ...] = OBSERVED_TABLES
    bronze_scope: BronzeScope | None = None

    @model_validator(mode="after")
    def allowed_tables(self):
        if not self.tables or set(self.tables) - set(OBSERVED_TABLES):
            raise ValueError("select only supported weather maintenance tables")
        if self.bronze_scope is not None and self.tables != (BRONZE_TABLE,):
            raise ValueError("a Bronze Parquet pilot requires only the Bronze raster table")
        return self


def load_policy(root: Path) -> MaintenancePolicy:
    return MaintenancePolicy.model_validate(yaml.safe_load(
        (root / "config/maintenance/weather_iceberg.yaml").read_text(encoding="utf-8")
    ))


@dataclass(frozen=True)
class Inventory:
    snapshot: int
    committed_at: datetime
    manifests: int
    data_files: int
    small_files: int
    delete_files: int
    bytes: int
    commits_24h: int = 0
    files_added_24h: int = 0
    records_added_24h: int = 0


def operations(table: str, policy: MaintenancePolicy, *, scheduled: bool) -> tuple[Operation, ...]:
    rule = policy.meta.get(table)
    if rule is not None and (not scheduled or rule.automatic):
        return ("parquet", "manifests")
    return ("manifests",) if table in MANIFEST_TABLES else ()


def decision(
    operation: Operation, inventory: Inventory, policy: MaintenancePolicy, now: datetime,
    *, minimum_small_files: int = META_MINIMUM,
) -> str:
    if operation == "manifests" and inventory.manifests < policy.manifest_minimum:
        return "below_threshold"
    if operation == "parquet" and (inventory.small_files < minimum_small_files or inventory.delete_files):
        return "below_threshold" if not inventory.delete_files else "delete_files_present"
    if now - inventory.committed_at < timedelta(minutes=policy.writer_quiet_minutes):
        return "writer_busy"
    return "eligible"


def due(state: dict, now: datetime) -> bool:
    for field in ("last_applied_at", "last_evaluated_at"):
        if state.get(field) and now - datetime.fromisoformat(state[field]) < INTERVAL:
            return False
    return True


def cutoff_text(now: datetime) -> str:
    return (now.astimezone(_UTC) - COLD_AGE).strftime("%Y-%m-%d %H:%M:%S")


def checked_cutoff(value: str) -> str:
    if re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", value) is None:
        raise ValueError("expected a UTC cutoff timestamp")
    datetime.fromisoformat(value + "+00:00")
    return value
