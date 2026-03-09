"""
Kafka consumer (background worker) for asynchronous metadata collection.

Runs as an ``asyncio.Task`` spawned during FastAPI's lifespan. Consumes
URL messages from the Kafka topic, collects HTTP metadata, and persists
the results to both MongoDB and Redis.
"""

import asyncio
import json
import logging
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer

from app.cache import set_cached
from app.config import settings
from app.database import get_database
from app.services.collector import collect_metadata

logger = logging.getLogger(__name__)

# Handle to the background task so it can be cancelled during shutdown.
_consumer_task: asyncio.Task | None = None
_consumer: AIOKafkaConsumer | None = None


async def start_consumer() -> None:
    """Spawn the Kafka consumer as a background asyncio task."""
    global _consumer_task

    _consumer_task = asyncio.create_task(_consume_loop())
    logger.info("Kafka consumer background task started.")


async def stop_consumer() -> None:
    """Cancel the background task and close the consumer."""
    global _consumer_task, _consumer

    if _consumer_task is not None:
        _consumer_task.cancel()
        try:
            await _consumer_task
        except asyncio.CancelledError:
            pass
        _consumer_task = None

    if _consumer is not None:
        await _consumer.stop()
        _consumer = None

    logger.info("Kafka consumer stopped.")


async def _consume_loop() -> None:
    """
    Main consumer loop.

    Continuously polls the Kafka topic, collects metadata for each URL,
    and stores the result in MongoDB + Redis.  Individual message failures
    are logged but never break the loop.
    """
    global _consumer

    logger.info(
        "Starting Kafka consumer (bootstrap=%s, topic=%s) …",
        settings.KAFKA_BOOTSTRAP_SERVERS,
        settings.KAFKA_TOPIC,
    )

    _consumer = AIOKafkaConsumer(
        settings.KAFKA_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        group_id="metadata-collector-group",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    # Retry loop for initial connection (Kafka may start slower than the API).
    max_retries = 10
    for attempt in range(1, max_retries + 1):
        try:
            await _consumer.start()
            logger.info("Kafka consumer connected on attempt %d.", attempt)
            break
        except Exception as exc:
            logger.warning(
                "Kafka consumer connection attempt %d/%d failed: %s",
                attempt,
                max_retries,
                exc,
            )
            if attempt == max_retries:
                logger.error("Kafka consumer failed to connect after %d attempts.", max_retries)
                return
            await asyncio.sleep(min(2 ** attempt, 30))

    try:
        async for message in _consumer:
            await _process_message(message)
    except asyncio.CancelledError:
        logger.info("Kafka consumer loop cancelled — shutting down.")
        raise
    except Exception as exc:
        logger.error("Unexpected error in consumer loop: %s", exc, exc_info=True)


async def _process_message(message) -> None:
    """
    Handle a single Kafka message.

    Extracts the URL, collects metadata, and persists to MongoDB + Redis.
    """
    try:
        payload = message.value
        url: str = payload.get("url", "")
        if not url:
            logger.warning("Received empty URL in Kafka message — skipping.")
            return

        logger.info("Processing Kafka message for URL: %s", url)

        # Collect metadata from the remote URL.
        metadata = await collect_metadata(url)

        # Persist to MongoDB (upsert).
        db = get_database()
        await db.metadata.update_one(
            {"url": url},
            {"$set": metadata},
            upsert=True,
        )
        logger.info("Stored metadata for %s in MongoDB.", url)

        # Populate Redis cache.
        await set_cached(url, metadata)
        logger.info("Cached metadata for %s in Redis.", url)

    except Exception as exc:
        logger.error(
            "Failed to process message %s: %s",
            message.value,
            exc,
            exc_info=True,
        )
