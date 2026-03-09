"""
Tests for the Kafka consumer (background worker) logic.

Verifies that messages are processed correctly and that metadata
is persisted to MongoDB and cached in Redis.
"""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import respx
from httpx import Response


@pytest.mark.asyncio
class TestProcessMessage:
    """Tests for ``_process_message()``."""

    @respx.mock
    async def test_process_message_success(self, mock_mongo, mock_redis):
        """A valid message should result in metadata stored in MongoDB and Redis."""
        from app.services.consumer import _process_message

        url = "https://example.com"
        respx.get(url).mock(
            return_value=Response(
                200,
                text="<html>Worker Result</html>",
                headers={"Content-Type": "text/html"},
            )
        )

        message = SimpleNamespace(value={"url": url})
        await _process_message(message)

        # Verify MongoDB upsert.
        doc = await mock_mongo.metadata.find_one({"url": url})
        assert doc is not None
        assert "Worker Result" in doc["page_source"]

        # Verify Redis cache.
        cached_raw = await mock_redis.get(f"metadata:{url}")
        assert cached_raw is not None
        cached = json.loads(cached_raw)
        assert cached["url"] == url

    @respx.mock
    async def test_process_message_fetch_error(self, mock_mongo, mock_redis):
        """A fetch error should still store the error record, not crash."""
        import httpx

        from app.services.consumer import _process_message

        url = "https://broken.invalid"
        respx.get(url).mock(side_effect=httpx.ConnectError("unreachable"))

        message = SimpleNamespace(value={"url": url})
        await _process_message(message)

        # Document should exist with an error field.
        doc = await mock_mongo.metadata.find_one({"url": url})
        assert doc is not None
        assert doc["error"] is not None

    @respx.mock
    async def test_process_message_empty_url(self, mock_mongo):
        """A message with an empty URL should be skipped gracefully."""
        from app.services.consumer import _process_message

        message = SimpleNamespace(value={"url": ""})
        await _process_message(message)

        # No document should have been created.
        count = await mock_mongo.metadata.count_documents({})
        assert count == 0

    @respx.mock
    async def test_process_message_upsert_existing(self, mock_mongo, mock_redis):
        """
        Processing a URL that already exists should update the record.
        """
        from app.services.consumer import _process_message

        url = "https://example.com"

        # Pre-existing document.
        await mock_mongo.metadata.insert_one({
            "url": url,
            "page_source": "<html>Old</html>",
            "headers": {},
            "cookies": {},
            "status_code": 200,
            "collected_at": "2026-01-01T00:00:00+00:00",
            "error": None,
        })

        respx.get(url).mock(
            return_value=Response(200, text="<html>Updated</html>")
        )

        message = SimpleNamespace(value={"url": url})
        await _process_message(message)

        doc = await mock_mongo.metadata.find_one({"url": url})
        assert "Updated" in doc["page_source"]
