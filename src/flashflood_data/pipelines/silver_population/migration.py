"""Migrate existing regional totals to integer counts in Iceberg."""

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.table import Table
from pyiceberg.types import DoubleType, LongType

REGIONAL_POPULATION_TABLES = (
    ("silver", "population_by_admin"),
    ("silver", "population_by_basin"),
)


def migrate_regional_population_count(table: Table) -> None:
    """Replace the count field and rewrite published rows in one table transaction."""
    count_type = table.schema().find_field("population_count").field_type
    if isinstance(count_type, LongType):
        return
    if not isinstance(count_type, DoubleType):
        raise ValueError(f"Unexpected regional population count type: {count_type}")

    with table.transaction() as transaction:
        snapshot = table.current_snapshot()
        if snapshot is not None:
            rows = table.scan(snapshot_id=snapshot.snapshot_id).to_arrow()
            # Counts are nonnegative. Half-up matches Spark round on the aggregate.
            counts = pc.cast(pc.round(rows["population_count"], round_mode="half_up"), pa.int64())
            rows = rows.set_column(
                rows.schema.get_field_index("population_count"), "population_count", counts,
            )

        # Narrowing double to long requires a new Iceberg field ID.
        transaction.update_schema().delete_column("population_count").add_column(
            "population_count", LongType(),
        ).commit()
        transaction.update_schema().move_after("population_count", "reference_year").commit()
        if snapshot is not None:
            transaction.overwrite(rows, snapshot_properties={"migration": "population-count-bigint"})
