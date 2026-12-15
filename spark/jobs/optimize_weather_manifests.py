"""Compact metadata manifests for the active weather ingest and audit tables."""

import argparse
import json
import os
from datetime import datetime, timedelta, timezone
from time import monotonic

from flashflood_data.shared.iceberg_maintenance import (
    MANIFEST_MERGE_PROPERTY,
    WEATHER_MANIFEST_TABLES,
)
from flashflood_data.shared.spark.session import build_spark_session

KEYED_META = {
    "meta.object_lifecycle": ("object_id", "last_checked_at"),
    "meta.pipeline_runs": ("pipeline_run_id", "started_at"),
}
MINIMUM_KEYED_META_FILES = 128


def main():
    names = tuple(".".join(identifier) for identifier in WEATHER_MANIFEST_TABLES)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", action="append", choices=names)
    parser.add_argument("--minimum-manifests", type=int, default=128)
    parser.add_argument("--compact-keyed-meta", action="store_true")
    args = parser.parse_args()
    if args.minimum_manifests < 2:
        parser.error("--minimum-manifests must be at least two")

    catalog = os.environ["POLARIS_CATALOG"]
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")  # noqa: UP017 - Spark Python 3.10.
    spark = build_spark_session("weather-manifest-maintenance")
    try:
        spark.sparkContext.setLogLevel("WARN")
        for name in args.table or names:
            qualified = f"{catalog}.{name}"
            if not spark.catalog.tableExists(qualified):
                continue
            started = monotonic()
            before = spark.table(f"{qualified}.manifests").count()
            properties = spark.sql(f"SHOW TBLPROPERTIES {qualified}").collect()
            if {row.key: row.value for row in properties}.get(MANIFEST_MERGE_PROPERTY) != "true":
                spark.sql(f"ALTER TABLE {qualified} SET TBLPROPERTIES ('{MANIFEST_MERGE_PROPERTY}' = 'true')")
            files_before = files_after = None
            if args.compact_keyed_meta and name in KEYED_META:
                files_before = spark.table(f"{qualified}.files").count()
                if files_before >= MINIMUM_KEYED_META_FILES:
                    order, time_field = KEYED_META[name]
                    spark.sql(
                        f"CALL {catalog}.system.rewrite_data_files(table => '{name}', "
                        f"strategy => 'sort', sort_order => '{order} ASC', "
                        f'''where => "{time_field} < TIMESTAMP '{cutoff}'", '''
                        "options => map('target-file-size-bytes', '1048576', 'min-input-files', '5'))"
                    ).collect()
                files_after = spark.table(f"{qualified}.files").count()
            if before >= args.minimum_manifests:
                spark.sql(f"CALL {catalog}.system.rewrite_manifests(table => '{name}')").collect()
            after = spark.table(f"{qualified}.manifests").count()
            print(json.dumps({
                "table": name, "manifests_before": before, "manifests_after": after,
                **({"data_files_before": files_before, "data_files_after": files_after}
                   if files_before is not None else {}),
                "seconds": round(monotonic() - started, 3),
            }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
