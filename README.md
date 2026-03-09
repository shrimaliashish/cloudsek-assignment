# HTTP Metadata Inventory Service

A production-grade RESTful API that collects, caches, and serves HTTP metadata (headers, cookies, page source) for given URLs.

## Architecture

```mermaid
flowchart LR
    Client([Client]) -->|POST /metadata| API[FastAPI]
    Client -->|GET /metadata| API
    API -->|L1 Check| Redis[(Redis Cache)]
    API -->|L2 Check| MongoDB[(MongoDB)]
    API -->|Cache Miss| Kafka{{Kafka}}
    Kafka -->|Consume| Worker[Background Consumer]
    Worker -->|Persist| MongoDB
    Worker -->|Cache| Redis
    API -->|POST: Write| MongoDB
    API -->|POST: Cache| Redis
```

| Component | Technology | Purpose |
|-----------|-----------|---------|
| API       | FastAPI (Python 3.11) | REST endpoints, request validation |
| Cache     | Redis 7              | L1 in-memory cache (TTL-based) |
| Database  | MongoDB 7            | Persistent metadata storage |
| Queue     | Kafka 4.2.0 (KRaft)    | Async background collection (Strimzi) |
| HTTP Client | httpx              | Non-blocking metadata fetching |

## Quick Start

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)

### Run

```bash
# Clone the repository
git clone <repo-url> && cd <repo-name>

# Copy environment config
cp .env.example .env

# Start all services (API + MongoDB + Redis + Kafka)
docker-compose up --build
```

The API will be available at **http://localhost:8000**.

### Verify

```bash
# Health check
curl http://localhost:8000/health
```

## API Reference

### `POST /metadata` — Collect metadata

Fetches headers, cookies, and page source for a URL synchronously.

```bash
curl -X POST http://localhost:8000/metadata \
  -H "Content-Type: application/json" \
  -d '{"url": "https://example.com"}'
```

**Response** `201 Created`:
```json
{
  "url": "https://example.com",
  "headers": {"content-type": "text/html; charset=UTF-8", "...": "..."},
  "cookies": {},
  "page_source": "<!doctype html>...",
  "status_code": 200,
  "collected_at": "2026-03-09T01:46:50+00:00"
}
```

### `GET /metadata` — Retrieve metadata

Returns cached metadata if available, otherwise queues background collection.

```bash
# Cache hit → 200
curl "http://localhost:8000/metadata?url=https://example.com"

# Cache miss → 202 (fetched in background by Kafka consumer)
curl "http://localhost:8000/metadata?url=https://httpbin.org/html"
```

**Response on miss** `202 Accepted`:
```json
{
  "url": "https://httpbin.org/html",
  "message": "Metadata collection has been queued. Please retry shortly.",
  "status": "accepted"
}
```

### `GET /health` — Health check

```bash
curl http://localhost:8000/health
```

### Interactive API Docs

FastAPI auto-generates interactive documentation:

- **Swagger UI**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc

## Configuration

All settings are configurable via environment variables (see [`.env.example`](.env.example)):

| Variable | Default | Description |
|----------|---------|-------------|
| `MONGO_URI` | `mongodb://mongodb:27017` | MongoDB connection string |
| `MONGO_DB_NAME` | `metadata_inventory` | Database name |
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection string |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `metadata_collection` | Kafka topic for URL collection |
| `REQUEST_TIMEOUT` | `15.0` | HTTP request timeout (seconds) |
| `SSL_VERIFY` | `false` | Enable/disable SSL certificate verification |
| `CACHE_TTL` | `3600` | Redis cache TTL (seconds) |
| `LOG_LEVEL` | `INFO` | Application log level |

## Testing

```bash
# Run tests inside Docker (recommended)
docker-compose run --rm api pytest tests/ -v --tb=short

# Or run locally (requires Python 3.11+)
pip install -e ".[dev]"
pytest tests/ -v --tb=short
```

The test suite uses:
- **mongomock-motor** — In-memory MongoDB mock
- **fakeredis** — In-memory Redis mock
- **respx** — HTTP response mocking for httpx
- **AsyncMock** — Kafka producer mock

## Project Structure

```
├── app/
│   ├── main.py              # FastAPI app + lifespan management
│   ├── config.py            # Pydantic settings (env vars)
│   ├── database.py          # Async MongoDB (Motor) client
│   ├── cache.py             # Async Redis cache layer
│   ├── models/
│   │   └── metadata.py      # Pydantic request/response models
│   ├── routers/
│   │   └── metadata.py      # POST & GET endpoint handlers
│   └── services/
│       ├── collector.py     # HTTP metadata fetcher (httpx)
│       ├── producer.py      # Kafka producer
│       └── consumer.py      # Kafka consumer (background worker)
├── tests/
│   ├── conftest.py          # Shared fixtures
│   ├── test_collector.py    # Collector unit tests
│   ├── test_endpoints.py    # API integration tests
│   └── test_worker.py       # Consumer/worker tests
├── docker-compose.yml       # API + MongoDB + Redis + Kafka
├── Dockerfile               # Multi-stage, non-root build
├── pyproject.toml           # Dependencies & tool config
└── .env.example             # Environment variable template
```

## Design Decisions

| Decision | Rationale |
|----------|-----------|
| **Redis as L1 cache** | Sub-millisecond reads; MongoDB as durable L2. TTL prevents stale data. |
| **Kafka (KRaft)** | Durable, decoupled async messaging (Strimzi Kafka 4.2.0) without Zookeeper overhead. |
| **Upsert on POST** | Idempotent — re-collecting for a URL updates the existing record. |
| **Unique index on `url`** | O(1) MongoDB lookups; prevents duplicate documents. |
| **`aiokafka` + `redis.asyncio`** | Native async Python clients that fit FastAPI's event loop. |
| **Multi-stage Docker build** | Smaller image; non-root user for security. |
| **Per-message error handling** | Consumer never crashes on individual failures. |

