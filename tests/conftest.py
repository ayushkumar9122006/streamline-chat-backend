"""Pytest Test Configuration & Shared Fixtures for StreamLine Chat Engine"""
import asyncio
from typing import AsyncGenerator
import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import settings
from app.core.database import Base, get_db
from app.core.security import create_access_token, get_password_hash
from app.kafka.consumer import KafkaConsumerWorker
from app.kafka.dlq import DeadLetterQueueHandler, dlq_handler
from app.kafka.producer import KafkaProducerService, kafka_producer
from app.main import app
from app.models.domain import RoomMembership, User, WorkspaceRoom
from app.redis.client import redis_manager

# Test SQLite in-memory database URL
TEST_DATABASE_URL = "sqlite+aiosqlite:///:memory:"

test_engine = create_async_engine(
    TEST_DATABASE_URL,
    connect_args={"check_same_thread": False},
    echo=False,
)

TestingSessionLocal = async_sessionmaker(
    bind=test_engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
    autocommit=False,
)


import app.core.database as app_db
import app.kafka.consumer as app_kafka_consumer

# Ensure all internal consumers and websockets use the test database session factory
app_db.AsyncSessionLocal = TestingSessionLocal
app_kafka_consumer.kafka_consumer.session_factory = TestingSessionLocal


@pytest.fixture(scope="session")
def event_loop():
    """Create an instance of the default event loop for each test case."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(autouse=True)
async def setup_test_database():
    """Create all database schema tables before each test and drop them after."""
    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Reset Kafka and DLQ test audit logs
    kafka_producer.published_events_log.clear()
    dlq_handler.dlq_audit_log.clear()

    yield

    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)


@pytest_asyncio.fixture
async def db_session() -> AsyncGenerator[AsyncSession, None]:
    """Provide a transactional test database session."""
    async with TestingSessionLocal() as session:
        yield session


@pytest_asyncio.fixture
async def async_client(db_session: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    """HTTPX AsyncClient configured with overridden test database session."""
    async def override_get_db():
        yield db_session

    app.dependency_overrides[get_db] = override_get_db

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client

    app.dependency_overrides.clear()


@pytest.fixture
def sync_client(db_session: AsyncSession) -> TestClient:
    """FastAPI TestClient with overridden database session."""
    async def override_get_db():
        yield db_session

    app.dependency_overrides[get_db] = override_get_db
    client = TestClient(app)
    yield client
    app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def sample_user(db_session: AsyncSession) -> User:
    """Create a sample user in the test database."""
    user = User(
        username="alice",
        email="alice@streamline.internal",
        hashed_password=get_password_hash("SecretAlice123!"),
        status="OFFLINE",
    )
    db_session.add(user)
    await db_session.commit()
    await db_session.refresh(user)
    return user


@pytest_asyncio.fixture
async def sample_user_2(db_session: AsyncSession) -> User:
    """Create a secondary sample user in the test database."""
    user = User(
        username="bob",
        email="bob@streamline.internal",
        hashed_password=get_password_hash("SecretBob123!"),
        status="OFFLINE",
    )
    db_session.add(user)
    await db_session.commit()
    await db_session.refresh(user)
    return user


@pytest_asyncio.fixture
async def auth_headers(sample_user: User) -> dict:
    """Generate Authorization header with valid JWT for sample_user."""
    token = create_access_token(
        subject=sample_user.id,
        extra_claims={"username": sample_user.username, "email": sample_user.email},
    )
    return {"Authorization": f"Bearer {token}"}


@pytest_asyncio.fixture
async def sample_room(db_session: AsyncSession, sample_user: User) -> WorkspaceRoom:
    """Create a sample workspace chat room."""
    room = WorkspaceRoom(
        name="engineering-general",
        description="Core engineering discussions",
        created_by=sample_user.id,
    )
    db_session.add(room)
    await db_session.flush()

    membership = RoomMembership(room_id=room.id, user_id=sample_user.id)
    db_session.add(membership)
    await db_session.commit()
    await db_session.refresh(room)
    return room
