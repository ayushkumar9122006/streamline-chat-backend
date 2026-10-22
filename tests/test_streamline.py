"""Comprehensive Unit & Integration Test Suite for StreamLine Engine"""
from datetime import datetime, timezone
import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import create_access_token
from app.kafka.config import TOPIC_WORKSPACE_MESSAGES, TOPIC_WORKSPACE_MESSAGES_DLQ
from app.kafka.consumer import KafkaConsumerWorker
from app.kafka.dlq import DeadLetterQueueHandler
from app.kafka.producer import KafkaProducerService
from app.models.domain import DeliveryStatus, Message, RoomMembership, User, WorkspaceRoom
from app.models.schemas import WSEventType
from app.redis.client import redis_manager


# ============================================================================
# 1. USER AUTHENTICATION TESTS
# ============================================================================

@pytest.mark.asyncio
async def test_user_registration_success(async_client: AsyncClient):
    """Test successful user registration with bcrypt hashing and JWT token issuance."""
    payload = {
        "username": "charlie_dev",
        "email": "charlie@streamline.internal",
        "password": "StrongPassword123!",
    }
    response = await async_client.post("/api/v1/auth/register", json=payload)
    assert response.status_code == 201
    data = response.json()
    assert "access_token" in data
    assert data["token_type"] == "bearer"
    assert data["user"]["username"] == "charlie_dev"
    assert data["user"]["email"] == "charlie@streamline.internal"
    assert data["user"]["id"] is not None


@pytest.mark.asyncio
async def test_user_registration_duplicate_validation(async_client: AsyncClient, sample_user: User):
    """Test registration rejects duplicate usernames and emails."""
    # Duplicate username
    dup_uname_res = await async_client.post(
        "/api/v1/auth/register",
        json={
            "username": sample_user.username,
            "email": "different@streamline.internal",
            "password": "Password123!",
        },
    )
    assert dup_uname_res.status_code == 400
    assert "username already exists" in dup_uname_res.json()["detail"]

    # Duplicate email
    dup_email_res = await async_client.post(
        "/api/v1/auth/register",
        json={
            "username": "different_uname",
            "email": sample_user.email,
            "password": "Password123!",
        },
    )
    assert dup_email_res.status_code == 400
    assert "email already exists" in dup_email_res.json()["detail"]


@pytest.mark.asyncio
async def test_user_login_flow(async_client: AsyncClient, sample_user: User):
    """Test user login with valid/invalid credentials and authenticated /me endpoint."""
    # 1. Invalid password
    bad_login = await async_client.post(
        "/api/v1/auth/login",
        json={"username": sample_user.username, "password": "WrongPassword!"},
    )
    assert bad_login.status_code == 401

    # 2. Valid login
    good_login = await async_client.post(
        "/api/v1/auth/login",
        json={"username": sample_user.username, "password": "SecretAlice123!"},
    )
    assert good_login.status_code == 200
    token_data = good_login.json()
    access_token = token_data["access_token"]
    assert access_token is not None

    # 3. Access protected /me route
    headers = {"Authorization": f"Bearer {access_token}"}
    me_res = await async_client.get("/api/v1/auth/me", headers=headers)
    assert me_res.status_code == 200
    assert me_res.json()["username"] == sample_user.username


# ============================================================================
# 2. WORKSPACE ROOM & MEMBERSHIP TESTS
# ============================================================================

@pytest.mark.asyncio
async def test_workspace_creation_and_membership(
    async_client: AsyncClient,
    auth_headers: dict,
    sample_user: User,
    sample_user_2: User,
    db_session: AsyncSession,
):
    """Test room creation with ownership tracking and multi-user membership joining."""
    # 1. Create a new room
    create_payload = {
        "name": "devops-cluster",
        "description": "Kubernetes & Kafka Infra Discussions",
    }
    create_res = await async_client.post(
        "/api/v1/rooms/",
        json=create_payload,
        headers=auth_headers,
    )
    assert create_res.status_code == 201
    room_data = create_res.json()
    room_id = room_data["id"]
    assert room_data["name"] == "devops-cluster"
    assert room_data["created_by"] == sample_user.id
    assert room_data["member_count"] == 1

    # Verify membership was saved in DB
    mem_q = select(RoomMembership).where(
        RoomMembership.room_id == room_id,
        RoomMembership.user_id == sample_user.id,
    )
    mem_res = await db_session.execute(mem_q)
    assert mem_res.scalar_one_or_none() is not None

    # 2. Duplicate room name rejection
    dup_res = await async_client.post(
        "/api/v1/rooms/",
        json=create_payload,
        headers=auth_headers,
    )
    assert dup_res.status_code == 400

    # 3. List rooms
    list_res = await async_client.get("/api/v1/rooms/", headers=auth_headers)
    assert list_res.status_code == 200
    rooms = list_res.json()
    assert any(r["name"] == "devops-cluster" for r in rooms)

    # 4. Secondary user joins room
    user_2_token = create_access_token(sample_user_2.id)
    user_2_headers = {"Authorization": f"Bearer {user_2_token}"}
    join_res = await async_client.post(
        f"/api/v1/rooms/{room_id}/join",
        headers=user_2_headers,
    )
    assert join_res.status_code == 200
    assert join_res.json()["user_id"] == sample_user_2.id

    # 5. List room members
    members_res = await async_client.get(
        f"/api/v1/rooms/{room_id}/members",
        headers=auth_headers,
    )
    assert members_res.status_code == 200
    members = members_res.json()
    assert len(members) == 2


# ============================================================================
# 3. HISTORICAL MESSAGE PAGINATION (ATOMIC POSTGRES QUERIES)
# ============================================================================

@pytest.mark.asyncio
async def test_message_history_pagination(
    async_client: AsyncClient,
    auth_headers: dict,
    sample_room: WorkspaceRoom,
    sample_user: User,
    db_session: AsyncSession,
):
    """Test atomic PostgreSQL message pagination with limit, offset, and ordering."""
    # Seed 15 test messages in sample_room
    for i in range(1, 16):
        msg = Message(
            room_id=sample_room.id,
            sender_id=sample_user.id,
            content=f"StreamLine historical test message #{i:02d}",
            delivery_status=DeliveryStatus.DELIVERED.value,
        )
        db_session.add(msg)
    await db_session.commit()

    # Query first page: limit=10, offset=0
    res_page_1 = await async_client.get(
        f"/api/v1/rooms/{sample_room.id}/history?limit=10&offset=0",
        headers=auth_headers,
    )
    assert res_page_1.status_code == 200
    data_1 = res_page_1.json()
    assert data_1["total"] == 15
    assert len(data_1["items"]) == 10
    assert data_1["limit"] == 10
    assert data_1["offset"] == 0
    assert data_1["has_more"] is True
    assert data_1["items"][0]["content"] == "StreamLine historical test message #01"

    # Query second page: limit=10, offset=10
    res_page_2 = await async_client.get(
        f"/api/v1/rooms/{sample_room.id}/history?limit=10&offset=10",
        headers=auth_headers,
    )
    assert res_page_2.status_code == 200
    data_2 = res_page_2.json()
    assert data_2["total"] == 15
    assert len(data_2["items"]) == 5
    assert data_2["has_more"] is False
    assert data_2["items"][0]["content"] == "StreamLine historical test message #11"


# ============================================================================
# 4. KAFKA KEY-BASED PARTITIONING & ORDERING TEST
# ============================================================================

@pytest.mark.asyncio
async def test_kafka_key_based_partitioning():
    """Verify Kafka producer uses `room_id` as the message key (`key=str(room_id).encode('utf-8')`).

    This guarantees strict chronological ordering per chat room across partition queues.
    """
    producer = KafkaProducerService(bootstrap_servers="localhost:9092")

    test_room_id = 9981
    payload = {
        "event": WSEventType.CHAT_MESSAGE.value,
        "room_id": test_room_id,
        "sender_id": 1,
        "content": "Kafka key partitioning verification",
    }

    result = await producer.publish_message(room_id=test_room_id, payload=payload)

    # Validate specification constraints
    assert result["topic"] == TOPIC_WORKSPACE_MESSAGES
    assert result["room_id"] == test_room_id
    assert result["key"] == "9981"
    # Strict byte check: key=str(room_id).encode('utf-8')
    assert result["key_bytes"] == str(test_room_id).encode("utf-8")
    assert result["payload"]["content"] == "Kafka key partitioning verification"


# ============================================================================
# 5. KAFKA CONSUMER & DEAD LETTER QUEUE (DLQ) FAULT TOLERANCE TEST
# ============================================================================

@pytest.mark.asyncio
async def test_kafka_consumer_dlq_fault_tolerance(db_session: AsyncSession):
    """Verify that when database persistence fails after maximum retries, the Kafka consumer

    safely routes the failed payload to the `workspace-messages-dlq` topic.
    """
    # Create isolated DLQ handler and consumer worker
    custom_dlq = DeadLetterQueueHandler()
    worker = KafkaConsumerWorker()

    # Fault injector: Session that always fails to simulate DB outage
    class BrokenSessionContext:
        async def __aenter__(self):
            raise ConnectionError("Database cluster unreachable")

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass

    def broken_session_factory():
        return BrokenSessionContext()

    worker.session_factory = broken_session_factory

    failed_payload = {
        "room_id": 777,
        "sender_id": 42,
        "content": "Poison pill message payload that triggers DLQ",
    }

    # Attempt to process message through worker
    # We wire custom_dlq to monitor routing
    from unittest.mock import patch
    with patch("app.kafka.consumer.dlq_handler.route_to_dlq", new=custom_dlq.route_to_dlq):
        persisted = await worker.process_message(payload=failed_payload, room_id=777)

    # 1. Message was NOT persisted
    assert persisted is None

    # 2. DLQ captured the failed event with retry count and error details
    assert len(custom_dlq.dlq_audit_log) == 1
    dlq_record = custom_dlq.dlq_audit_log[0]
    assert dlq_record["failed_payload"]["content"] == "Poison pill message payload that triggers DLQ"
    assert dlq_record["retry_attempts"] == 3
    assert "Database cluster unreachable" in dlq_record["error_message"]
    assert dlq_record["original_topic"] == TOPIC_WORKSPACE_MESSAGES


# ============================================================================
# 6. WEBSOCKET REAL-TIME CHAT & EVENT DISPATCHING FLOW
# ============================================================================

def test_websocket_chat_and_presence_flow(sync_client, sample_user: User, sample_room: WorkspaceRoom):
    """Test WebSocket connection lifecycle: token authentication, room presence broadcast,

    real-time chat messaging, typing events, and disconnection.
    """
    # 1. Connection without token -> Policy violation (code 1008)
    with pytest.raises(Exception):
        with sync_client.websocket_connect(f"/ws/chat/{sample_room.id}"):
            pass

    # 2. Connection with valid token
    valid_token = create_access_token(sample_user.id)
    with sync_client.websocket_connect(f"/ws/chat/{sample_room.id}?token={valid_token}") as ws:
        # Initial presence broadcast received on connect
        initial_event = ws.receive_json()
        assert initial_event["event"] == WSEventType.PRESENCE_ONLINE.value
        assert initial_event["room_id"] == sample_room.id
        assert initial_event["sender_username"] == sample_user.username

        # 3. Client sends typing_start event
        ws.send_json({"action": "typing_start"})

        # 4. Client sends ping -> receives pong
        ws.send_json({"action": "ping"})
        pong_event = ws.receive_json()
        assert pong_event["event"] == "pong"

        # 5. Client sends chat_message
        ws.send_json({"action": "message", "content": "Hello real-time StreamLine world!"})

        # Expect broadcasted message event
        msg_event = ws.receive_json()
        assert msg_event["event"] == WSEventType.CHAT_MESSAGE.value
        assert msg_event["content"] == "Hello real-time StreamLine world!"
        assert msg_event["sender_username"] == sample_user.username

        # Expect ACK
        ack_event = ws.receive_json()
        assert ack_event["event"] == WSEventType.ACK.value
        assert ack_event["status"] == "DELIVERED_TO_EVENT_BUS"
