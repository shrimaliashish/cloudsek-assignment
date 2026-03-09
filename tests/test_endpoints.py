"""
Integration tests for the metadata API endpoints.

Uses the ``client`` fixture which provides an async test client with
mocked MongoDB, Redis, and Kafka producer.
"""

from unittest.mock import AsyncMock, patch

import pytest
import respx
from httpx import Response


@pytest.mark.asyncio
class TestPostMetadata:
    """Tests for ``POST /metadata``."""

    @respx.mock
    async def test_create_metadata_success(self, client, mock_mongo):
        """POST with a valid URL should return 201 and store metadata."""
        # Pydantic HttpUrl normalizes to include trailing slash.
        url = "https://example.com"
        normalized = "https://example.com/"
        respx.get(normalized).mock(
            return_value=Response(
                200,
                text="<html><body>Example</body></html>",
                headers={"Content-Type": "text/html"},
            )
        )

        response = await client.post("/metadata", json={"url": url})

        assert response.status_code == 201
        data = response.json()
        assert data["url"] == normalized
        assert data["status_code"] == 200
        assert "Example" in data["page_source"]
        assert "content-type" in data["headers"]

        # Verify stored in MongoDB.
        doc = await mock_mongo.metadata.find_one({"url": normalized})
        assert doc is not None
        assert doc["url"] == normalized

    async def test_create_metadata_invalid_url(self, client):
        """POST with an invalid URL should return 422."""
        response = await client.post("/metadata", json={"url": "not-a-url"})
        assert response.status_code == 422

    async def test_create_metadata_missing_url(self, client):
        """POST without a URL should return 422."""
        response = await client.post("/metadata", json={})
        assert response.status_code == 422

    @respx.mock
    async def test_create_metadata_fetch_failure(self, client):
        """POST where the target URL is unreachable should return 502."""
        import httpx

        url = "https://unreachable.invalid"
        respx.get(url).mock(side_effect=httpx.ConnectError("refused"))

        response = await client.post("/metadata", json={"url": url})

        assert response.status_code == 502
        assert "Failed to collect" in response.json()["detail"]

    @respx.mock
    async def test_create_metadata_upsert(self, client, mock_mongo):
        """POST-ing the same URL twice should update the existing record."""
        url = "https://example.com"
        normalized = "https://example.com/"
        respx.get(normalized).mock(
            return_value=Response(200, text="<html>V1</html>")
        )

        await client.post("/metadata", json={"url": url})

        respx.get(normalized).mock(
            return_value=Response(200, text="<html>V2</html>")
        )
        response = await client.post("/metadata", json={"url": url})

        assert response.status_code == 201
        assert "V2" in response.json()["page_source"]

        # Only one document should exist.
        count = await mock_mongo.metadata.count_documents({"url": normalized})
        assert count == 1


@pytest.mark.asyncio
class TestGetMetadata:
    """Tests for ``GET /metadata``."""

    @respx.mock
    async def test_get_metadata_cache_hit_redis(self, client, mock_redis):
        """GET with data in Redis should return 200 immediately."""
        import json

        url = "https://cached.com"
        cached_data = {
            "url": url,
            "headers": {"content-type": "text/html"},
            "cookies": {},
            "page_source": "<html>Cached</html>",
            "status_code": 200,
            "collected_at": "2026-01-01T00:00:00+00:00",
            "error": None,
        }
        await mock_redis.set(f"metadata:{url}", json.dumps(cached_data))

        response = await client.get("/metadata", params={"url": url})

        assert response.status_code == 200
        data = response.json()
        assert data["url"] == url
        assert "Cached" in data["page_source"]

    @respx.mock
    async def test_get_metadata_cache_hit_mongo(self, client, mock_mongo, mock_redis):
        """GET with data in MongoDB (but not Redis) should return 200."""
        url = "https://in-mongo.com"
        doc = {
            "url": url,
            "headers": {"content-type": "text/html"},
            "cookies": {},
            "page_source": "<html>From Mongo</html>",
            "status_code": 200,
            "collected_at": "2026-01-01T00:00:00+00:00",
            "error": None,
        }
        await mock_mongo.metadata.insert_one(doc)

        response = await client.get("/metadata", params={"url": url})

        assert response.status_code == 200
        data = response.json()
        assert "From Mongo" in data["page_source"]

    async def test_get_metadata_cache_miss(self, client, mock_kafka_producer):
        """GET with no cached data should return 202 and publish to Kafka."""
        url = "https://not-collected-yet.com"

        response = await client.get("/metadata", params={"url": url})

        assert response.status_code == 200  # JSONResponse with 202 content
        data = response.json()
        assert data["status"] == "accepted"
        assert data["url"] == url

        # Verify Kafka producer was called.
        mock_kafka_producer.send_and_wait.assert_called_once()

    async def test_get_metadata_missing_param(self, client):
        """GET without a url query param should return 422."""
        response = await client.get("/metadata")
        assert response.status_code == 422
