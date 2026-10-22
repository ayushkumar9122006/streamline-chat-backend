"""StreamLine: Enterprise Event-Driven Real-Time Chat Engine Entrypoint"""
from contextlib import asynccontextmanager
import logging
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text

from app.api.v1.api import api_v1_router
from app.core import database
from app.core.config import settings
from app.kafka.consumer import kafka_consumer
from app.kafka.dlq import dlq_handler
from app.kafka.producer import kafka_producer
from app.redis.client import redis_manager
from app.websockets.router import ws_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("streamline.main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan context manager managing startup and graceful shutdown
    of database pools, Redis presence layer, and Kafka event bus.
    """
    logger.info("Initializing StreamLine Chat Engine...")

    # Wire Kafka DLQ to Producer
    dlq_handler.set_producer(kafka_producer)

    # Initialize Database Tables
    try:
        await database.init_db()
        logger.info("Database schema initialized successfully.")
    except Exception as e:
        logger.warning("Database schema auto-init warning: %s", e)

    # Connect Redis
    await redis_manager.connect()

    # Start Kafka Producer & Consumer
    await kafka_producer.start()
    await kafka_consumer.start()

    logger.info("StreamLine Chat Engine running and accepting connections.")

    yield

    logger.info("Shutting down StreamLine Chat Engine...")
    await kafka_consumer.stop()
    await kafka_producer.stop()
    await redis_manager.disconnect()
    logger.info("Shutdown complete.")


app = FastAPI(
    title=settings.PROJECT_NAME,
    description=settings.PROJECT_DESCRIPTION,
    version=settings.VERSION,
    lifespan=lifespan,
)

# Cross-Origin Resource Sharing
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Route Registrations
app.include_router(api_v1_router, prefix=settings.API_V1_STR)
app.include_router(ws_router)


@app.get("/", tags=["Root"])
async def root_status():
    """Service status and API discoverability."""
    return {
        "service": settings.PROJECT_NAME,
        "version": settings.VERSION,
        "description": settings.PROJECT_DESCRIPTION,
        "docs_url": "/docs",
        "health_check": "/health",
        "websocket_endpoint": "/ws/chat/{room_id}?token=<jwt>",
    }


@app.get("/health", tags=["Health"])
async def health_check():
    """Comprehensive readiness and liveness health probe."""
    db_ok = False
    try:
        async with database.AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
            db_ok = True
    except Exception:
        db_ok = False

    redis_ok = bool(redis_manager.client is not None)
    kafka_producer_ok = kafka_producer._is_running

    overall_status = "healthy" if db_ok else "degraded"

    return {
        "status": overall_status,
        "components": {
            "database": "connected" if db_ok else "disconnected",
            "redis": "connected" if redis_ok else "in_memory_fallback",
            "kafka_producer": "connected" if kafka_producer_ok else "standby_or_mock",
            "kafka_consumer": "active" if kafka_consumer._running else "standby",
        },
    }
