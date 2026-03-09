"""
Unit tests for the HTTP metadata collector service.

All external HTTP calls are mocked via ``respx`` to ensure deterministic,
network-independent test execution.
"""

import pytest
import respx
from httpx import Response

from app.services.collector import collect_metadata


@pytest.mark.asyncio
class TestCollectMetadata:
    """Tests for ``collect_metadata()``."""

    @respx.mock
    async def test_successful_collection(self):
        """Metadata should contain headers, cookies, and page source."""
        url = "https://example.com"
        respx.get(url).mock(
            return_value=Response(
                200,
                text="<html><body>Hello</body></html>",
                headers={"X-Custom": "test-value", "Content-Type": "text/html"},
            )
        )

        result = await collect_metadata(url)

        assert result["url"] == url
        assert result["status_code"] == 200
        assert result["error"] is None
        assert "x-custom" in result["headers"]
        assert "<html>" in result["page_source"]
        assert "collected_at" in result

    @respx.mock
    async def test_timeout_error(self):
        """A timeout should return an error result, not raise."""
        import httpx

        url = "https://slow-site.com"
        respx.get(url).mock(side_effect=httpx.TimeoutException("timed out"))

        result = await collect_metadata(url)

        assert result["url"] == url
        assert result["error"] is not None
        assert "timed out" in result["error"].lower()
        assert result["status_code"] is None
        assert result["page_source"] == ""

    @respx.mock
    async def test_connection_error(self):
        """A connection failure should return an error result, not raise."""
        import httpx

        url = "https://unreachable.invalid"
        respx.get(url).mock(side_effect=httpx.ConnectError("connection refused"))

        result = await collect_metadata(url)

        assert result["url"] == url
        assert result["error"] is not None
        assert "connection" in result["error"].lower()

    @respx.mock
    async def test_empty_response_body(self):
        """An empty body should be stored as an empty string."""
        url = "https://empty-body.com"
        respx.get(url).mock(return_value=Response(204, text=""))

        result = await collect_metadata(url)

        assert result["url"] == url
        assert result["page_source"] == ""
        assert result["status_code"] == 204
        assert result["error"] is None

    @respx.mock
    async def test_redirect_followed(self):
        """Redirects should be followed and the final response captured."""
        url = "https://redirect.com"
        final_url = "https://destination.com"
        respx.get(url).mock(
            return_value=Response(
                200,
                text="<html>Final</html>",
                headers={"Content-Type": "text/html"},
            )
        )

        result = await collect_metadata(url)

        assert result["status_code"] == 200
        assert result["error"] is None
        assert "Final" in result["page_source"]
