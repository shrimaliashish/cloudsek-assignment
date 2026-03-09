"""
HTTP metadata collector service.

Responsible for fetching headers, cookies, and page source from a
target URL using an async HTTP client (httpx).
"""

import logging
from datetime import datetime, timezone

import certifi
import httpx

from app.config import settings

logger = logging.getLogger(__name__)


async def collect_metadata(url: str) -> dict:
    """
    Perform an HTTP GET request against *url* and extract metadata.

    Args:
        url: Fully-qualified URL to fetch.

    Returns:
        A dict containing ``url``, ``headers``, ``cookies``,
        ``page_source``, ``status_code``, and ``collected_at``.
        On failure the ``error`` key is populated instead.
    """
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(settings.REQUEST_TIMEOUT),
            follow_redirects=True,
            verify=certifi.where() if settings.SSL_VERIFY else False,
        ) as client:
            response = await client.get(url)

        headers = dict(response.headers)
        cookies = {name: value for name, value in response.cookies.items()}
        page_source = response.text

        logger.info(
            "Collected metadata for %s (status=%d, body=%d bytes)",
            url,
            response.status_code,
            len(page_source),
        )

        return {
            "url": url,
            "headers": headers,
            "cookies": cookies,
            "page_source": page_source,
            "status_code": response.status_code,
            "collected_at": datetime.now(timezone.utc).isoformat(),
            "error": None,
        }

    except httpx.TimeoutException:
        logger.warning("Timeout while fetching %s", url)
        return _error_result(url, f"Request timed out after {settings.REQUEST_TIMEOUT}s")

    except httpx.ConnectError as exc:
        logger.warning("Connection error for %s: %s", url, exc)
        return _error_result(url, f"Connection error: {exc}")

    except httpx.HTTPStatusError as exc:
        logger.warning("HTTP error for %s: %s", url, exc)
        return _error_result(url, f"HTTP error: {exc.response.status_code}")

    except httpx.RequestError as exc:
        logger.error("Unexpected request error for %s: %s", url, exc)
        return _error_result(url, f"Request error: {exc}")


def _error_result(url: str, error_message: str) -> dict:
    """Build a standardised error result dict."""
    return {
        "url": url,
        "headers": {},
        "cookies": {},
        "page_source": "",
        "status_code": None,
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "error": error_message,
    }
