"""Executor-side boundaries for Iceberg/Sedona plans on the pinned Spark runtime."""


def independent_frame(frame):
    """Drop scan-specific metadata/nullability without collecting business rows.

    Required fields remain enforced by domain DQ and the shared target publisher.
    """
    from pyspark.sql.types import StructField, StructType

    schema = StructType([StructField(field.name, field.dataType, True) for field in frame.schema])
    return frame.sparkSession.createDataFrame(frame.rdd, schema)
