# StreamLine — Event-Driven Real-Time Chat Engine

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.110%2B-009688.svg?logo=fastapi)](https://fastapi.tiangolo.com)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-2.8%2B-231F20.svg?logo=apachekafka)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791.svg?logo=postgresql)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D.svg?logo=redis)](https://redis.io/)
[![Architecture](https://img.shields.io/badge/Architecture-Clean%20%2F%20Event--Driven-purple.svg)]()
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENCE.txt)

**StreamLine** is an enterprise-grade, distributed, event-driven real-time chat engine. Engineered from the ground up to replace fragmented legacy architectures, StreamLine unifies bi-directional WebSockets, high-throughput Apache Kafka event streams, Redis presence/typing state caching, and PostgreSQL persistence with SQLAlchemy 2.0 under a decoupled Clean Architecture pattern.

---

## 🏛 Architecture Overview

StreamLine implements an asynchronous event-driven pipeline designed for linear scalability, strict partition ordering, and resilient consumer recovery.

### ASCII Architecture Diagram

```
+-----------------------------------------------------------------------------------------+
|                                    CLIENT LAYER                                         |
|                                                                                         |
|       +------------------------------------+    +---------------------------------+     |
|       |   Web / Desktop WebSocket Client   |    |       Mobile / API Client       |     |
|       +-----------------+------------------+    +----------------+----------------+     |
+-------------------------|----------------------------------------|----------------------+
                          | WS /ws/chat/{room_id}?token=...        | REST API /api/v1/...
                          v                                        v
+-----------------------------------------------------------------------------------------+
|                              FASTAPI GATEWAY (STREAMLINE)                               |
|                                                                                         |
|   +--------------------------+  +--------------------------+  +---------------------+   |
|   |   Connection Manager     |  |   JWT Security & Auth    |  |  REST Controllers   |   |
|   |  - Active socket tracking|  |  - Bcrypt password hash  |  |  - Auth endpoints   |   |
|   |  - Real-time broadcast   |  |  - Token generation & val|  |  - Room management  |   |
|   |  - Local dispatch loop   |  |  - Room authorization    |  |  - History query    |   |
|   +-------------+------------+  +--------------------------+  +----------+----------+   |
|                 |                                                        |              |
|                 | Publish chat event with Key = room_id                  | Direct Read  |
|                 v                                                        |              |
|   +------------------------------------------------------+               |              |
|   |       AIOKafka Producer (Key-Based Partitioning)     |               |              |
|   +--------------------------+---------------------------+               |              |
+------------------------------|-------------------------------------------|--------------+
                               |                                           |
                               v                                           |
+----------------------------------------------------------------------+   |
|                   APACHE KAFKA DISTRIBUTED BUS                       |   |
|                                                                      |   |
|   Topic: 'workspace-messages'                                        |   |
|   [Partition 0: room_id % N]  --> Strict Chronological Ordering     |   |
|   [Partition 1: room_id % N]  --> Message Linearizability Guaranteed |   |
|   [Partition 2: room_id % N]  --> Per-Room Sequence Preservation     |   |
|                                                                      |   |
|   Topic: 'workspace-messages-dlq'                                    |   |
|   [Poison-Pill Payloads, Exhausted Retries, Diagnostic Metadata]     |   |
+------------------------------+---------------------------------------+   |
                               |                                           |
                               v (Consumer Group: streamline-message-consumers)
+----------------------------------------------------------------------+   |
|                   STREAMLINE CONSUMER WORKER                         |   |
|                                                                      |   |
|   1. Pull event from 'workspace-messages' partition                  |   |
|   2. Execute persistence attempt with Exponential Backoff (3 retries)|   |
|   3. On Persistence Success:                                         |   |
|        - Commit Kafka consumer offset                                |   |
|        - Mark message status = DELIVERED                             |   |
|   4. On Max Retries Exceeded:                                        |   |
|        - Route failed payload + error trace to DLQ                   |   |
|        - Commit offset to prevent poison-pill deadlock               |   |
+--------------------+---------------------------------+---------------+   |
                     |                                 |                   |
                     v Write Persisted Messages        v Presence & Typing |
+--------------------------------------+   +-----------------------------+ |
|        POSTGRESQL 15 DATABASE        |   |       REDIS 7 CACHE         | |
|                                      |   |                             | |
|  - users                             |   |  - user:presence:{id} (TTL) | |
|  - workspace_rooms                   |   |  - typing:{room}:{id} (TTL) | |
|  - room_memberships                  |   +-----------------------------+ |
|  - messages                          |<----------------------------------+
+--------------------------------------+
```

---

## ⚡ Core Engineering Feature Highlights

### 1. Key-Based Message Ordering via Kafka Partitions
- The Kafka producer sets `key=str(room_id).encode('utf-8')` on every outbound message payload.
- Kafka’s Murmur2 partitioner hashes the key, guaranteeing that **all messages destined for a given chat room are assigned to the exact same partition**.
- This enforces strict FIFO chronological linearizability per room, preventing out-of-order message delivery in distributed multi-node deployments.

### 2. Dead Letter Queue (DLQ) Fault Tolerance
- In high-throughput architectures, unparseable payloads or database transients can cause consumer loops and blocking deadlocks.
- The `KafkaConsumerWorker` intercepts failures with an exponential backoff retry loop (maximum 3 attempts).
- Upon retry exhaustion, the `DeadLetterQueueHandler` automatically diverts the failed payload, error stack trace, and audit metadata to the `workspace-messages-dlq` topic.
- Offsets on the primary topic are safely committed, protecting the cluster from poison-pill deadlocks while preserving the failed message for post-mortem analysis.

### 3. Redis Presence Caching & Real-Time Typing Indicators
- User presence states (`ONLINE` / `OFFLINE`) are cached in Redis using short TTL heartbeats (`user:presence:{user_id}`).
- Live typing states (`typing:{room_id}:{user_id}`) expire automatically after 5 seconds, eliminating stale indicators caused by abrupt client disconnections.

### 4. Asynchronous Pub/Sub & Clean Architecture
- Built on a decoupled package structure:
  - `app/core/`: Configuration via Pydantic Settings, async SQLAlchemy 2.0 connection pool, and JWT bcrypt security.
  - `app/models/`: Declarative SQLAlchemy 2.0 models and Pydantic v2 schemas.
  - `app/api/v1/endpoints/`: High-performance REST routers for auth, workspace rooms, and atomic historical message pagination.
  - `app/websockets/`: WebSocket connection manager, session lifecycle tracking, and broadcast dispatchers.
  - `app/kafka/`: Key-partitioned producer, consumer execution loop, and DLQ handler.
  - `app/redis/`: Presence and typing state store with local in-memory fallback.

---

## 📁 Clean Architecture Directory Layout

```
.
├── Dockerfile                   # Multi-stage production container build
├── docker-compose.yml           # 5-service orchestration (web, kafka, zookeeper, redis, db)
├── requirements.txt             # Pinned production dependencies
├── .env.example                 # Environment variables specification
├── README.md                    # System architecture & setup documentation
├── app/
│   ├── __init__.py
│   ├── main.py                  # FastAPI lifespan entrypoint, CORS, health probes
│   ├── core/
│   │   ├── __init__.py
│   │   ├── config.py            # BaseSettings configuration loader
│   │   ├── database.py          # Async SQLAlchemy 2.0 engine & session maker
│   │   └── security.py          # Bcrypt hashing, JWT creation & auth dependencies
│   ├── models/
│   │   ├── __init__.py
│   │   ├── domain.py            # User, WorkspaceRoom, RoomMembership, Message ORM models
│   │   └── schemas.py           # Pydantic v2 request/response and WS event schemas
│   ├── api/
│   │   ├── __init__.py
│   │   └── v1/
│   │       ├── __init__.py
│   │       ├── api.py           # API v1 router aggregation
│   │       └── endpoints/
│   │           ├── __init__.py
│   │           ├── auth.py      # POST /register, POST /login, GET /me
│   │           ├── rooms.py     # POST /rooms, GET /rooms, POST /{id}/join
│   │           └── history.py   # GET /rooms/{id}/history (paginated queries)
│   ├── websockets/
│   │   ├── __init__.py
│   │   ├── manager.py           # ConnectionManager session tracking & room broadcasts
│   │   └── router.py            # WS /ws/chat/{room_id} authenticated endpoint
│   ├── kafka/
│   │   ├── __init__.py
│   │   ├── config.py            # Topic constants & broker settings
│   │   ├── producer.py          # Key-partitioned Kafka producer service
│   │   ├── consumer.py          # Retry consumer worker loop
│   │   └── dlq.py               # Dead Letter Queue error handler
│   └── redis/
│       ├── __init__.py
│       └── client.py            # Presence & typing state manager with TTLs
└── tests/
    ├── __init__.py
    ├── conftest.py              # TestClient, AsyncClient, in-memory SQLite fixtures
    └── test_streamline.py       # Full unit & integration test suite
```

---

## 🚀 Quickstart with Docker Compose

Deploy the complete multi-container infrastructure (FastAPI, Kafka, Zookeeper, Redis, PostgreSQL) with a single command:

### 1. Clone & Prepare Environment

```bash
cp .env.example .env
```

### 2. Launch Services

```bash
docker compose up -d --build
```

Docker Compose will provision and wire all 5 services:
- **web**: `http://localhost:8080` (mapped to internal container port `8000`)
- **kafka**: `localhost:9092` (internal) / `localhost:29092` (host)
- **zookeeper**: `localhost:2181`
- **redis**: `localhost:6380` (mapped to internal container port `6379`)
- **db** (PostgreSQL): `localhost:5433` (mapped to internal container port `5432`)

### 3. Verify Health Probes

```bash
curl -X GET http://localhost:8080/health
```

Expected JSON response:
```json
{
  "status": "healthy",
  "components": {
    "database": "connected",
    "redis": "connected",
    "kafka_producer": "connected",
    "kafka_consumer": "active"
  }
}
```

Interactive OpenAPI documentation is available at `http://localhost:8080/docs`.

---

## 🧪 Running the Automated Test Suite

StreamLine includes automated unit and integration tests using `pytest` and `httpx`. The test suite exercises the complete pipeline without requiring external infrastructure by using an in-memory async SQLite engine, mock Kafka producers, and local presence fallbacks.

### Run Tests Locally

```bash
# 1. Activate your virtual environment
source .venv/bin/activate

# 2. Run pytest with verbose output
pytest -v
```

### Test Coverage Highlights:
- **User Authentication**: Registration, bcrypt password verification, duplicate constraint handling, and JWT token claims.
- **Workspace Rooms**: Room creation with creator ownership, automatic membership enrollment, room listing, and participant inspection.
- **Message Pagination**: Atomic PostgreSQL message retrieval with limit, offset, and strict chronological ordering.
- **Kafka Key-Based Partitioning**: Explicit verification that `key = str(room_id).encode('utf-8')` on `workspace-messages`.
- **Dead Letter Queue (DLQ)**: Failure injection testing validating that 3 exhausted retries route poison payloads to `workspace-messages-dlq`.
- **WebSocket Gateway**: Multi-event WebSocket lifecycle testing (handshake auth, presence online, typing broadcast, chat dispatch with ACK, and presence offline).

---

## 📡 REST API & WebSocket Reference

### Authentication Endpoints
- `POST /api/v1/auth/register` — Create account and receive JWT access token.
- `POST /api/v1/auth/login` — Authenticate with username/password.
- `GET /api/v1/auth/me` — Inspect authenticated user profile.

### Workspace Room Endpoints
- `POST /api/v1/rooms/` — Create team workspace chat room.
- `GET /api/v1/rooms/` — List all chat rooms with active participant counts.
- `POST /api/v1/rooms/{room_id}/join` — Enroll authenticated user into a room.
- `GET /api/v1/rooms/{room_id}/members` — List room participants.

### Message History Endpoints
- `GET /api/v1/rooms/{room_id}/history?limit=50&offset=0` — Atomically fetch paginated chronological chat messages.

### WebSocket Gateway
- `WS /ws/chat/{room_id}?token=<jwt_token>`

#### Outbound Client Actions:
```json
// Send message
{"action": "message", "content": "Hello team!"}

// Start typing
{"action": "typing_start"}

// Stop typing
{"action": "typing_stop"}

// Keepalive ping
{"action": "ping"}
```

#### Inbound Broadcast Events:
```json
// Real-time message
{"event": "chat_message", "room_id": 1, "sender_id": 4, "sender_username": "alice", "content": "Hello team!", "delivery_status": "SENT", "timestamp": "..."}

// Typing indicators
{"event": "typing_start", "room_id": 1, "sender_id": 4, "sender_username": "alice", "timestamp": "..."}

// Presence transitions
{"event": "presence_online", "room_id": 1, "sender_id": 4, "sender_username": "alice", "active_participants": [...]}
```

---

## 📄 License
This project is licensed under the MIT License — see the [LICENCE.txt](LICENCE.txt) file for details.