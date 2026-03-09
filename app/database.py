"""
Async MongoDB client lifecycle management.

Uses Motor (async MongoDB driver) to provide non-blocking database access.
The client and database references are managed through FastAPI's lifespan
and stored on the application state for dependency injection.
"""

import logging
from typing import AsyncGenerator

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase

from app.config import settings

logger = logging.getLogger(__name__)

# Module-level references — set during lifespan.
_client: AsyncIOMotorClient | None = None
_database: AsyncIOMotorDatabase | None = None


async def connect_to_mongo() -> None:
    """
    Initialise the Motor client and verify connectivity.
    Creates a unique index on the ``url`` field for fast lookups.
    """
    global _client, _database

    logger.info("Connecting to MongoDB at %s …", settings.MONGO_URI)
    _client = AsyncIOMotorClient(
        settings.MONGO_URI,
        serverSelectionTimeoutMS=5000,
    )
    _database = _client[settings.MONGO_DB_NAME]

    # Verify connection is alive.
    await _client.admin.command("ping")
    logger.info("MongoDB connection established.")

    # Ensure unique index on the 'url' field for O(1) lookups.
    await _database.metadata.create_index("url", unique=True)
    logger.info("Unique index on 'url' field ensured.")


async def close_mongo_connection() -> None:
    """Gracefully close the Motor client."""
    global _client, _database

    if _client is not None:
        _client.close()
        _client = None
        _database = None
        logger.info("MongoDB connection closed.")


def get_database() -> AsyncIOMotorDatabase:
    """
    Return the active database instance.

    Raises:
        RuntimeError: If called before ``connect_to_mongo()``.
    """
    if _database is None:
        raise RuntimeError(
            "MongoDB is not initialised. "
            "Ensure connect_to_mongo() is called during app startup."
        )
    return _database
