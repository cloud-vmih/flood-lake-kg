"""Pilot Kafka to normalized Tomorrow.io receipts with durable Spark offsets."""

import argparse
import json
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark.sql import SparkSession

from flashflood_data.live.state import PROVISIONAL_TOPIC, cache_forecast, current_notification
from flashflood_data.live.tomorrow_normalize import (
    MAX_PAYLOAD_BYTES,
    TOPIC,
    RejectedReceipt,
    normalize_receipt,
)

UTC = timezone.utc  # noqa: UP017 - the Spark image uses Python 3.10.


def _write_once(target: Path, document: dict) -> None:
    # Publish only complete files. A replay of the same Kafka event can reuse the output.
    with NamedTemporaryFile(dir=target.parent, delete=False) as stream:
        staged = Path(stream.name)
        try:
            stream.write(json.dumps(document, allow_nan=False, sort_keys=True).encode())
            stream.write(b"\n")
            stream.flush()
            os.fsync(stream.fileno())
            if not target.exists():
                staged.replace(target)
                descriptor = os.open(target.parent, os.O_RDONLY)
                try:
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
        finally:
            staged.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--scope-id", required=True)
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--raw-bucket", default="raw")
    parser.add_argument("--redis-host")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--cache-max-age-seconds", type=int, default=1200)
    parser.add_argument("--notify-kafka", action="store_true")
    parser.add_argument("--once", action="store_true")
    arguments = parser.parse_args()
    forecasts = arguments.state_dir / "normalized"
    rejects = arguments.state_dir / "rejected"
    forecasts.mkdir(parents=True, exist_ok=True)
    rejects.mkdir(parents=True, exist_ok=True)
    config = arguments.state_dir / "input.json"
    identity = {"scope_id": arguments.scope_id, "bootstrap_servers": arguments.bootstrap_servers,
                "topic": TOPIC, "bucket": arguments.raw_bucket}
    if arguments.redis_host:
        identity["redis"] = [arguments.redis_host, arguments.redis_port,
                             arguments.cache_max_age_seconds]
    if arguments.notify_kafka:
        if not arguments.redis_host:
            parser.error("--notify-kafka requires --redis-host")
        identity["notifications"] = PROVISIONAL_TOPIC
    _write_once(config, identity)
    if json.loads(config.read_bytes()) != identity:
        raise ValueError("use a separate state directory for a different Spark input")

    spark = SparkSession.builder.appName("TomorrowMinuteForecast").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    context = spark.sparkContext
    jvm = context._jvm
    hadoop_conf = context._jsc.hadoopConfiguration()
    redis_client = (
        jvm.redis.clients.jedis.JedisPooled(arguments.redis_host, arguments.redis_port)
        if arguments.redis_host else None
    )
    producer = None
    if arguments.notify_kafka:
        properties = jvm.java.util.Properties()
        for key, value in {
            "bootstrap.servers": arguments.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": "true",
            "key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
            "value.serializer": "org.apache.kafka.common.serialization.StringSerializer",
            "max.block.ms": "15000",
            "request.timeout.ms": "10000",
            "delivery.timeout.ms": "25000",
        }.items():
            properties.setProperty(key, value)
        producer = jvm.org.apache.kafka.clients.producer.KafkaProducer(properties)

    def notify(result):
        notification = current_notification(result, get_value=redis_client.get, now=datetime.now(UTC))
        if notification is None:
            return False
        key = "/".join(notification[field] for field in ("scope_id", "product", "location_id"))
        record = jvm.org.apache.kafka.clients.producer.ProducerRecord(
            PROVISIONAL_TOPIC, key, json.dumps(notification, separators=(",", ":")),
        )
        # Let the producer finish its own retries before Spark retries the batch
        # from its checkpoint. Redis already holds the available forecast.
        producer.send(record).get(30, jvm.java.util.concurrent.TimeUnit.SECONDS)
        return True

    def run_cache_script(script, keys, args):
        redis_keys = jvm.java.util.ArrayList()
        redis_args = jvm.java.util.ArrayList()
        for key in keys:
            redis_keys.add(key)
        for arg in args:
            redis_args.add(arg)
        return redis_client.eval(script, redis_keys, redis_args)

    def read_raw(uri: str) -> bytes:
        path = jvm.org.apache.hadoop.fs.Path(uri.replace("s3://", "s3a://", 1))
        filesystem = path.getFileSystem(hadoop_conf)
        stream = filesystem.open(path)
        try:
            return bytes(stream.readNBytes(MAX_PAYLOAD_BYTES + 1))
        finally:
            stream.close()

    def process_batch(batch, batch_id):
        accepted = rejected = ignored = 0
        cache_status = Counter()
        notified = 0
        for row in batch.toLocalIterator():
            try:
                if row.value is None:
                    raise RejectedReceipt("Kafka receipt value is empty")
                event = json.loads(row.value)
                if isinstance(event, dict) and (
                    event.get("source_id") not in (None, "tomorrow_io")
                    or event.get("scope_id") not in (None, arguments.scope_id)
                ):
                    ignored += 1
                    continue
                result = normalize_receipt(event, bucket=arguments.raw_bucket, read_raw=read_raw)
                if redis_client is not None:
                    status = cache_forecast(
                        result, run_script=run_cache_script, now=datetime.now(UTC),
                        max_age_seconds=arguments.cache_max_age_seconds,
                    )
                    cache_status[status] += 1
                    if producer is not None and status in {"CACHED", "UNCHANGED"}:
                        notified += int(notify(result))
                _write_once(forecasts / f'{event["event_id"]}.json', result)
                accepted += 1
            except (UnicodeError, json.JSONDecodeError, RejectedReceipt) as exc:
                _write_once(rejects / f"{row.partition}-{row.offset}.json", {
                    "partition": row.partition, "offset": row.offset, "reason": str(exc),
                })
                rejected += 1
        print(json.dumps({"batch_id": batch_id, "accepted": accepted, "rejected": rejected,
                          "ignored": ignored, "cache": cache_status, "notified": notified}),
              flush=True)

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", arguments.bootstrap_servers)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", "100")
              .load()
              .selectExpr("CAST(value AS STRING) AS value", "partition", "offset"))
    sink = (stream.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", str(arguments.state_dir / "checkpoint")))
    sink = sink.trigger(availableNow=True) if arguments.once else sink.trigger(processingTime="5 seconds")
    try:
        sink.start().awaitTermination()
    finally:
        if producer is not None:
            producer.close(jvm.java.time.Duration.ofSeconds(2))
        if redis_client is not None:
            redis_client.close()
        spark.stop()


if __name__ == "__main__":
    main()
