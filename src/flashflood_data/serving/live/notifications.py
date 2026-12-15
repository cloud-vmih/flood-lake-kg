"""Wake SSE readers on committed cache notifications, with Redis reconciliation."""

import asyncio
import json
import logging
from contextlib import suppress
from threading import Event

from flashflood_data.live.state import PROVISIONAL_TOPIC

LOGGER = logging.getLogger(__name__)


class ForecastNotifications:
    def __init__(self):
        self.changed = asyncio.Event()

    def wake(self):
        previous = self.changed
        self.changed = asyncio.Event()
        previous.set()

    async def wait(self, notice: asyncio.Event, timeout: float):
        with suppress(TimeoutError):
            await asyncio.wait_for(notice.wait(), timeout)


async def consume_notifications(bootstrap: str, changes: ForecastNotifications, stop: Event):
    loop = asyncio.get_running_loop()

    def consume():
        from kafka import KafkaConsumer, TopicPartition
        from kafka.errors import KafkaError

        while not stop.is_set():
            try:
                with KafkaConsumer(
                    bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False,
                    auto_offset_reset="latest", api_version_auto_timeout_ms=3000,
                ) as consumer:
                    partitions = consumer.partitions_for_topic(PROVISIONAL_TOPIC)
                    if not partitions:
                        stop.wait(2)
                        continue
                    consumer.assign([TopicPartition(PROVISIONAL_TOPIC, p) for p in partitions])
                    while not stop.is_set():
                        for records in consumer.poll(timeout_ms=500).values():
                            for record in records:
                                try:
                                    event = json.loads(record.value or b"")
                                except (UnicodeError, json.JSONDecodeError):
                                    continue
                                if isinstance(event, dict) and event.get("event_type") == PROVISIONAL_TOPIC:
                                    loop.call_soon_threadsafe(changes.wake)
            except KafkaError as exc:
                LOGGER.warning("Forecast notifications unavailable: %s", type(exc).__name__)
                stop.wait(2)

    await asyncio.to_thread(consume)
