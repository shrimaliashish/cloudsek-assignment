"""
Shared pytest fixtures for the HTTP Metadata Inventory test suite.

Provides:
- Mocked MongoDB (mongomock-motor)
- Mocked Redis (fakeredis)
- Mocked Kafka producer
- FastAPI async test client
"""

import asyncio
from unittest.mock import AsyncMock, patch

import fakeredis.aioredis
import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from mongomock_motor import AsyncMongoMockClient


@pytest_asyncio.fixture()
async def mock_mongo():
    """
    Provide a mongomock-motor database instance.

    Patches ``app.database`` module-level references so the application
    uses the in-memory mock instead of a real MongoDB.
    """
    client = AsyncMongoMockClient()
    db = client["test_metadata_inventory"]

    with (
        patch("app.database._client", client),
        patch("app.database._database", db),
    ):
        yield db


@pytest_asyncio.fixture()
async def mock_redis():
    """
    Provide a fakeredis async instance.

    Patches ``app.cache._redis`` so the application uses an in-memory
    mock instead of a real Redis server.
    """
    fake = fakeredis.aioredis.FakeRedis(decode_responses=True)

    with patch("app.cache._redis", fake):
        yield fake

    await fake.aclose()


@pytest.fixture()
def mock_kafka_producer():
    """
    Provide a mocked Kafka producer.

    Patches ``app.services.producer._producer`` with an ``AsyncMock``
    so no real Kafka broker is required.
    """
    producer = AsyncMock()
    producer.send_and_wait = AsyncMock()

    with patch("app.services.producer._producer", producer):
        yield producer


@pytest_asyncio.fixture()
async def client(mock_mongo, mock_redis, mock_kafka_producer):
    """
    Async HTTP test client for FastAPI.

    All external dependencies (MongoDB, Redis, Kafka) are mocked.
    The lifespan is skipped to avoid connecting to real services.
    """
    # Import app here to pick up patched dependencies.
    from app.main import app

    # Override lifespan to avoid real service connections.
    app.router.lifespan_context = _noop_lifespan

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


from contextlib import asynccontextmanager


@asynccontextmanager
async def _noop_lifespan(app):
    """No-op lifespan that skips real startup/shutdown logic."""
    yield
