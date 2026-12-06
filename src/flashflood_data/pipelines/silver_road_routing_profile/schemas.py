"""Spark field definitions for the two independently versioned datasets."""

from flashflood_data.shared.road_tables import PROFILE_SCHEMAS as TABLE_SCHEMAS

_TABLE_TERRAIN = ("silver", "road_edge_terrain")
_TABLE_TRAVEL = ("silver", "road_edge_travel_profile")

TABLE_KEYS = {
    _TABLE_TERRAIN: ("road_edge_id", "road_version", "terrain_version"),
    _TABLE_TRAVEL: (
        "road_edge_id",
        "road_version",
        "direction",
        "vehicle_profile_id",
        "routing_profile_version",
    ),
}

def spark_schema(table):
    from pyspark.sql.types import (
        ArrayType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    types = {
        "string": StringType(),
        "json": StringType(),
        "double": DoubleType(),
        "int": IntegerType(),
        "long": LongType(),
        "list_string": ArrayType(StringType(), containsNull=True),
    }
    fields = (line.split() for line in TABLE_SCHEMAS[tuple(table.split("."))].strip().splitlines())
    return StructType(
        [
            StructField(name, types[kind], nullable=required != "!")
            for name, kind, required in fields
        ]
    )
