"""
Application configuration using pydantic-settings.

All settings are read from environment variables with sensible defaults
for Docker Compose development. Override via .env file or system env vars.
"""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Central configuration for the HTTP Metadata Inventory Service."""

    # ── MongoDB ─────────────────────────────────────────────────────────
    MONGO_URI: str = "mongodb://mongodb:27017"
    MONGO_DB_NAME: str = "metadata_inventory"

    # ── Redis ───────────────────────────────────────────────────────────
    REDIS_URL: str = "redis://redis:6379/0"

    # ── Kafka ───────────────────────────────────────────────────────────
    KAFKA_BOOTSTRAP_SERVERS: str = "kafka:9092"
    KAFKA_TOPIC: str = "metadata_collection"

    # ── HTTP Client ─────────────────────────────────────────────────────
    REQUEST_TIMEOUT: float = 15.0
    SSL_VERIFY: bool = True

    # ── Cache ───────────────────────────────────────────────────────────
    CACHE_TTL: int = 3600  # seconds

    # ── Logging ─────────────────────────────────────────────────────────
    LOG_LEVEL: str = "INFO"

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}


# Singleton instance — import this throughout the application.
settings = Settings()
