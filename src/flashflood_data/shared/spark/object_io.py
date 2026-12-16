"""Write small Spark receipts through the Iceberg JVM's S3FileIO."""

import os


def put_text_object(spark, uri: str, payload: str) -> None:
    io = spark._jvm.org.apache.iceberg.aws.s3.S3FileIO()
    io.initialize({
        "s3.endpoint": os.environ["MINIO_ENDPOINT"],
        "s3.path-style-access": "true",
        "s3.region": "us-east-1",
        "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
        "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
    })
    try:
        stream = io.newOutputFile(uri).createOrOverwrite()
        try:
            stream.write(bytearray(payload.encode("utf-8")))
        finally:
            stream.close()
    finally:
        io.close()
