"""Shared staging manifest over run-scoped Iceberg Parquet staging tables.

Iceberg S3FileIO avoids adding Hadoop S3A or a second S3 SDK to the Spark image.
Only the application owns staging table commits; executors produce Parquet files.
"""

import hashlib
import os
import re
from pathlib import Path

from flashflood_data.pipelines.flood_events.frames import independent_frame
from flashflood_data.shared.spark.models import StagedDataset
from flashflood_data.shared.spark.staging import SparkStaging, StagingConflict, StagingManifest


class SparkFileStore:
    def __init__(self, spark):
        self.jvm = spark._jvm
        self.io = self.jvm.org.apache.iceberg.aws.s3.S3FileIO()
        self.io.initialize(
            {
                "s3.endpoint": os.environ["MINIO_ENDPOINT"],
                "s3.path-style-access": "true",
                "s3.region": "us-east-1",
                "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
                "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            }
        )

    def exists(self, key):
        return self.io.newInputFile("s3://" + key).exists()

    def read(self, key):
        stream = self.io.newInputFile("s3://" + key).newStream()
        try:
            return bytes(stream.readAllBytes())
        finally:
            stream.close()

    def upload(self, local_path: Path, key, metadata):
        self.put("s3://" + key, local_path.read_bytes())

    def put(self, uri, payload):
        stream = self.io.newOutputFile(uri).createOrOverwrite()
        try:
            stream.write(bytearray(payload))
        finally:
            stream.close()

    def delete(self, key):
        self.io.deleteFile("s3://" + key)

    def sha256(self, key):
        digest = self.jvm.java.security.MessageDigest.getInstance("SHA-256")
        stream = self.jvm.java.security.DigestInputStream(
            self.io.newInputFile("s3://" + key).newStream(), digest
        )
        try:
            stream.transferTo(self.jvm.java.io.OutputStream.nullOutputStream())
            return "".join(f"{int(b) & 255:02x}" for b in digest.digest())
        finally:
            stream.close()


def has_rows(frame):
    """Probe one partition flag, not a pruned SQL count over a spatial/window plan.

    Only a scalar reaches the driver; complete geometry rows stay on executors.
    """
    flags = frame.rdd.mapPartitions(
        lambda rows: iter((1,)) if next(rows, None) is not None else iter(())
    )
    return bool(flags.take(1))


def stage_frame(spark, frame, *, request, table_name, catalog, store, bucket="warehouse"):
    """Pin reusable staged data with shared checksums, manifest and success marker."""
    batch = table_name
    shared = SparkStaging(store, bucket=bucket)
    # Use the shared staging layout as a nested Iceberg namespace. This makes
    # table locations agree with Polaris's enforced default hierarchy.
    segments = (catalog, "silver", request.pipeline, request.pipeline_run_id, table_name)
    if any(not re.fullmatch(r"[A-Za-z0-9_+-]+", value) for value in segments):
        raise ValueError("unsafe Flood staging identifier")
    qualified = ".".join("`" + value + "`" for value in segments)
    prefix = f"s3://{bucket}/silver/{request.pipeline}/{request.pipeline_run_id}/{batch}/"
    completed = shared.load_completed(request.pipeline, request.pipeline_run_id, batch)
    if completed:
        if (
            completed.build_signature != request.build_signature
            or completed.input_snapshots != request.snapshots
        ):
            raise ValueError("staging input identity mismatch")
        shared.commit(completed)  # re-verifies physical Parquet checksums
        files = {
            r["file_path"] for r in spark.sql(f"SELECT file_path FROM {qualified}.files").collect()
        }
        if files != {d.uri for d in completed.datasets}:
            raise ValueError("staging table files changed after manifest commit")
        staged = spark.table(qualified)
        current_schema_hash = hashlib.sha256(staged.schema.json().encode()).hexdigest()
        if any(dataset.schema_hash != current_schema_hash for dataset in completed.datasets):
            raise StagingConflict("staging table schema changed after manifest commit")
        return staged
    # A completed batch takes precedence over today's recomputed frame, even
    # when a partial commit made that frame empty. Freeze empty results too,
    # using a one-row schema marker through the same shared staging protocol.
    empty_name = table_name + "_empty"
    empty = shared.load_completed(request.pipeline, request.pipeline_run_id, empty_name)
    if empty:
        marker = stage_frame(
            spark,
            frame,
            request=request,
            table_name=empty_name,
            catalog=catalog,
            store=store,
            bucket=bucket,
        ).first()
        import json

        from pyspark.sql.types import StructType

        return spark.createDataFrame([], StructType.fromJson(json.loads(marker["schema_json"])))
    if not has_rows(frame):
        marker = spark.createDataFrame([(frame.schema.json(),)], "schema_json string")
        stage_frame(
            spark,
            marker,
            request=request,
            table_name=empty_name,
            catalog=catalog,
            store=store,
            bucket=bucket,
        )
        return frame
    for depth in range(2, len(segments)):
        namespace = ".".join("`" + value + "`" for value in segments[:depth])
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    # Fresh/partial staging is safe to replace: it is isolated from every business table.
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {qualified} ({frame.schema.toDDL()}) USING iceberg LOCATION '{prefix}'"
    )
    # Iceberg's write rewrite on Spark 4.1 cannot safely consume the spatial
    # aggregate plan directly. Keep that plan in an executor-side RDD boundary.
    independent_frame(frame).writeTo(qualified).overwritePartitions()
    staged = spark.table(qualified)
    files = spark.sql(f"SELECT file_path, record_count FROM {qualified}.files").collect()
    schema_hash = hashlib.sha256(staged.schema.json().encode()).hexdigest()
    datasets = tuple(
        StagedDataset(
            r["file_path"],
            schema_hash,
            int(r["record_count"]),
            store.sha256(r["file_path"].removeprefix("s3://")),
        )
        for r in files
    )
    manifest = StagingManifest(
        request.pipeline,
        request.pipeline_run_id,
        batch,
        request.build_signature,
        request.snapshots,
        datasets,
    )
    shared.commit(manifest)
    return staged
