"""
API router for metadata endpoints.

POST /metadata  — Collect and store metadata for a URL immediately.
GET  /metadata  — Retrieve cached/stored metadata, or queue collection.
"""

import logging

from fastapi import APIRouter, HTTPException, Query, status

from app.cache import get_cached, set_cached
from app.database import get_database
from app.models.metadata import (
    ErrorResponse,
    MetadataAccepted,
    MetadataRequest,
    MetadataResponse,
)
from app.services.collector import collect_metadata
from app.services.producer import publish_url

logger = logging.getLogger(__name__)

router = APIRouter(tags=["Metadata"])


@router.post(
    "/metadata",
    response_model=MetadataResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Collect metadata for a URL",
    description=(
        "Fetches HTTP headers, cookies, and page source for the given URL. "
        "The collected data is persisted in MongoDB and cached in Redis."
    ),
    responses={
        422: {"model": ErrorResponse, "description": "Validation error (invalid URL)"},
        502: {"model": ErrorResponse, "description": "Failed to fetch metadata from the target URL"},
    },
)
async def create_metadata(body: MetadataRequest) -> MetadataResponse:
    """
    Synchronously collect metadata for the provided URL and persist it.
    """
    url = str(body.url)

    # Collect metadata from the remote URL.
    metadata = await collect_metadata(url)

    if metadata.get("error"):
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Failed to collect metadata: {metadata['error']}",
        )

    # Persist to MongoDB (upsert — re-collecting overwrites the record).
    db = get_database()
    await db.metadata.update_one(
        {"url": url},
        {"$set": metadata},
        upsert=True,
    )

    # Populate Redis cache.
    await set_cached(url, metadata)

    logger.info("POST /metadata — stored metadata for %s", url)
    return MetadataResponse(**metadata)


@router.get(
    "/metadata",
    summary="Retrieve metadata for a URL",
    description=(
        "Returns stored metadata if available (200). "
        "If not found, queues background collection and returns 202."
    ),
    responses={
        200: {"model": MetadataResponse, "description": "Metadata found"},
        202: {"model": MetadataAccepted, "description": "Collection queued"},
        422: {"model": ErrorResponse, "description": "Validation error"},
    },
)
async def get_metadata(
    url: str = Query(
        ...,
        description="The URL to look up metadata for.",
        examples=["https://example.com"],
    ),
):
    """
    Look up metadata using a two-tier cache strategy:
    1. Redis (L1 — fast, in-memory)
    2. MongoDB (L2 — persistent)

    On a complete miss, the URL is published to Kafka for async collection
    and a 202 Accepted response is returned.
    """
    # ── L1: Redis cache check ───────────────────────────────────────────
    cached = await get_cached(url)
    if cached is not None:
        logger.info("GET /metadata — Redis HIT for %s", url)
        return MetadataResponse(**cached)

    # ── L2: MongoDB check ───────────────────────────────────────────────
    db = get_database()
    document = await db.metadata.find_one({"url": url}, {"_id": 0})

    if document is not None:
        # Re-populate Redis so subsequent reads are faster.
        await set_cached(url, document)
        logger.info("GET /metadata — MongoDB HIT for %s (re-cached in Redis)", url)
        return MetadataResponse(**document)

    # ── Complete miss — queue async collection ──────────────────────────
    try:
        await publish_url(url)
        logger.info("GET /metadata — cache MISS for %s — queued to Kafka", url)
    except Exception as exc:
        logger.error("Failed to publish URL to Kafka: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Failed to queue metadata collection. Please try again later.",
        )

    return MetadataAccepted(url=url)
