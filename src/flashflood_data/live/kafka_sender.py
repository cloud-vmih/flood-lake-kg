"""Send pending monitoring receipts and wait for Kafka acknowledgment."""

from pathlib import Path

from flashflood_data.live.events import deliver_pending_events
from flashflood_data.live.monitoring import ensure_outbox, pending_events


def send_outbox(ledger: Path, *, bootstrap_servers: str, timeout_seconds: int = 15) -> int:
    """Publish only receipt JSON. Leave failed or ambiguous sends in the outbox."""
    ensure_outbox(ledger)
    if not pending_events(ledger):
        return 0
    try:
        from kafka import KafkaProducer
        from kafka.errors import KafkaError
    except ImportError:
        raise RuntimeError("Install the live extra to send Kafka receipts") from None

    producer = None
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id="floodlake-tomorrow-outbox",
            acks="all",
            enable_idempotence=True,
            max_block_ms=timeout_seconds * 1000,
        )

        def send(topic: str, key: str, document: str) -> None:
            record = producer.send(topic, key=key.encode(), value=document.encode())
            record.get(timeout=timeout_seconds)

        return deliver_pending_events(ledger, send)
    except KafkaError as exc:
        raise RuntimeError(f"Kafka send was not confirmed ({type(exc).__name__})") from exc
    finally:
        if producer is not None:
            producer.close(timeout=0)
