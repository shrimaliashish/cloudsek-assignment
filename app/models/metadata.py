"""
Pydantic models for the HTTP Metadata Inventory Service.

Covers request validation, response serialisation, and the internal
MongoDB document representation.
"""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, HttpUrl


# ── Request Models ──────────────────────────────────────────────────────


class MetadataRequest(BaseModel):
    """POST request body — a single URL to collect metadata for."""

    url: HttpUrl = Field(
        ...,
        description="The target HTTP(S) URL to collect metadata for.",
        examples=["https://example.com"],
    )


# ── Response Models ─────────────────────────────────────────────────────


class MetadataResponse(BaseModel):
    """Full metadata response returned on a cache/database hit."""

    url: str = Field(..., description="The URL whose metadata was collected.")
    headers: dict[str, str] = Field(
        default_factory=dict,
        description="HTTP response headers from the target URL.",
    )
    cookies: dict[str, str] = Field(
        default_factory=dict,
        description="Cookies set by the target URL.",
    )
    page_source: str = Field(
        default="",
        description="Raw HTML page source of the target URL.",
    )
    collected_at: datetime = Field(
        ...,
        description="Timestamp when the metadata was collected.",
    )
    status_code: int | None = Field(
        default=None,
        description="HTTP status code returned by the target URL.",
    )

    model_config = {"from_attributes": True}


class MetadataAccepted(BaseModel):
    """Acknowledgement returned when metadata is queued for collection (202)."""

    url: str = Field(..., description="The URL scheduled for collection.")
    message: str = Field(
        default="Metadata collection has been queued. Please retry shortly.",
        description="Human-readable status message.",
    )
    status: str = Field(
        default="accepted",
        description="Request status indicator.",
    )


class ErrorResponse(BaseModel):
    """Standard error response body."""

    detail: str = Field(..., description="Human-readable error description.")


# ── Internal / Database Models ──────────────────────────────────────────


class MetadataDocument(BaseModel):
    """
    Internal representation of a metadata record as stored in MongoDB.

    This model is used for serialisation/deserialisation between the
    application layer and the database — it is never exposed directly
    via the API.
    """

    url: str
    headers: dict[str, str] = Field(default_factory=dict)
    cookies: dict[str, str] = Field(default_factory=dict)
    page_source: str = ""
    status_code: int | None = None
    collected_at: datetime = Field(default_factory=datetime.utcnow)
    error: str | None = None

    model_config = {"from_attributes": True}
