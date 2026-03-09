"""
Kafka producer for the metadata collection pipeline.

Publishes URL strings to a Kafka topic so the background consumer
can pick them up and perform the actual HTTP metadata collection.
"""

import json
import logging

from aiokafka import AIOKafkaProducer

from app.config import settings

logger = logging.getLogger(__name__)

# Module-level reference — initialised during app lifespan.
_producer: AIOKafkaProducer | None = None


async def start_producer() -> None:
    """Create and start the Kafka producer."""
    global _producer

    logger.info(
        "Starting Kafka producer (bootstrap=%s) …",
        settings.KAFKA_BOOTSTRAP_SERVERS,
    )
    _producer = AIOKafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # Retry configuration for resilience during broker startup.
        retry_backoff_ms=500,
        request_timeout_ms=10000,
    )
    await _producer.start()
    logger.info("Kafka producer started.")


async def stop_producer() -> None:
    """Flush pending messages and stop the producer."""
    global _producer

    if _producer is not None:
        await _producer.stop()
        _producer = None
        logger.info("Kafka producer stopped.")


async def publish_url(url: str) -> None:
    """
    Publish a URL to the metadata collection topic.

    Args:
        url: The URL whose metadata should be collected in the background.

    Raises:
        RuntimeError: If the producer has not been started.
    """
    if _producer is None:
        raise RuntimeError(
            "Kafka producer is not initialised. "
            "Ensure start_producer() is called during app startup."
        )

    message = {"url": url}
    await _producer.send_and_wait(settings.KAFKA_TOPIC, value=message)
    logger.info("Published URL to Kafka topic '%s': %s", settings.KAFKA_TOPIC, url)
