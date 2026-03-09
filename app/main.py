"""
FastAPI application entry point.

Manages the full application lifespan: MongoDB, Redis, Kafka producer,
and Kafka consumer background worker.
"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.cache import close_redis_connection, connect_to_redis
from app.config import settings
from app.database import close_mongo_connection, connect_to_mongo
from app.routers import metadata as metadata_router
from app.services.consumer import start_consumer, stop_consumer
from app.services.producer import start_producer, stop_producer

# ── Logging ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


# ── Lifespan ────────────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manage startup and shutdown of all external connections.

    Startup order:  MongoDB → Redis → Kafka producer → Kafka consumer
    Shutdown order: Kafka consumer → Kafka producer → Redis → MongoDB
    """
    logger.info("Application starting up …")

    # Startup.
    await connect_to_mongo()
    await connect_to_redis()
    await start_producer()
    await start_consumer()

    logger.info("All services initialised — application ready.")
    yield

    # Shutdown.
    logger.info("Application shutting down …")
    await stop_consumer()
    await stop_producer()
    await close_redis_connection()
    await close_mongo_connection()
    logger.info("Shutdown complete.")


# ── Application Factory ────────────────────────────────────────────────


app = FastAPI(
    title="HTTP Metadata Inventory Service",
    description=(
        "Collects and serves HTTP metadata (headers, cookies, page source) "
        "for given URLs. Uses Redis for caching, MongoDB for persistence, "
        "and Kafka for asynchronous background collection."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

# CORS — allow all origins for development; tighten in production.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register routers.
app.include_router(metadata_router.router)


# ── Health Check ────────────────────────────────────────────────────────


@app.get(
    "/health",
    tags=["Health"],
    summary="Service health check",
    status_code=status.HTTP_200_OK,
)
async def health_check():
    """
    Lightweight health probe for container orchestration.

    Returns basic connectivity status for MongoDB and Redis.
    """
    health: dict = {"status": "healthy"}

    # MongoDB check.
    try:
        from app.database import get_database

        db = get_database()
        await db.command("ping")
        health["mongodb"] = "connected"
    except Exception as exc:
        health["mongodb"] = f"error: {exc}"
        health["status"] = "degraded"

    # Redis check.
    try:
        from app.cache import _redis

        if _redis is not None:
            await _redis.ping()
            health["redis"] = "connected"
        else:
            health["redis"] = "not initialised"
            health["status"] = "degraded"
    except Exception as exc:
        health["redis"] = f"error: {exc}"
        health["status"] = "degraded"

    status_code = (
        status.HTTP_200_OK
        if health["status"] == "healthy"
        else status.HTTP_503_SERVICE_UNAVAILABLE
    )
    return JSONResponse(content=health, status_code=status_code)
