"""WebSocket Chat Gateway Router: Bi-Directional Real-Time Messaging & Event Dispatching"""
from datetime import datetime, timezone
import json
import logging
from typing import Optional
from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect, status
from sqlalchemy import select

from app.core import database
from app.core.security import decode_access_token
from app.kafka.producer import kafka_producer
from app.models.domain import RoomMembership, User, WorkspaceRoom
from app.models.schemas import WSEventType
from app.redis.client import redis_manager
from app.websockets.manager import connection_manager

logger = logging.getLogger("streamline.websockets.router")

ws_router = APIRouter(tags=["WebSockets"])


@ws_router.websocket("/ws/chat/{room_id}")
async def websocket_chat_endpoint(
    websocket: WebSocket,
    room_id: int,
    token: Optional[str] = Query(None),
):
    """Authenticated WebSocket endpoint for real-time room communication.

    Authenticates user, tracks Redis presence, publishes events to Kafka with
    key-based partitioning on `room_id`, and broadcasts messages, typing,
    and presence updates in real time.
    """
    # 1. Validate JWT Token
    if not token:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Missing auth token")
        return

    payload = decode_access_token(token)
    if not payload or not payload.get("sub"):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Invalid auth token")
        return

    user_id = int(payload["sub"])

    # 2. Authenticate User & Validate Room in DB
    async with database.AsyncSessionLocal() as session:
        user_result = await session.execute(select(User).where(User.id == user_id))
        user = user_result.scalar_one_or_none()
        if not user:
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="User not found")
            return

        room_result = await session.execute(select(WorkspaceRoom).where(WorkspaceRoom.id == room_id))
        room = room_result.scalar_one_or_none()
        if not room:
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION, reason="Room does not exist")
            return

        # Ensure membership (or auto-join if creator or public)
        membership_res = await session.execute(
            select(RoomMembership).where(
                RoomMembership.room_id == room_id,
                RoomMembership.user_id == user_id,
            )
        )
        membership = membership_res.scalar_one_or_none()
        if not membership:
            membership = RoomMembership(room_id=room_id, user_id=user_id)
            session.add(membership)
            await session.commit()

        username = user.username

    # 3. Register Connection & Update Presence
    await connection_manager.connect(
        websocket=websocket,
        room_id=room_id,
        user_id=user_id,
        username=username,
    )
    await redis_manager.set_user_online(user_id=user_id)

    # Broadcast presence ONLINE to room
    presence_event = {
        "event": WSEventType.PRESENCE_ONLINE.value,
        "room_id": room_id,
        "sender_id": user_id,
        "sender_username": username,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "active_participants": connection_manager.get_room_participants(room_id),
    }
    await connection_manager.broadcast_to_room(room_id=room_id, message=presence_event)

    try:
        while True:
            raw_text = await websocket.receive_text()
            try:
                data = json.loads(raw_text)
            except json.JSONDecodeError:
                await connection_manager.send_personal_message(
                    websocket,
                    {"event": WSEventType.ERROR.value, "detail": "Invalid JSON format"},
                )
                continue

            action = data.get("action", "message")

            if action == "message":
                content = (data.get("content") or "").strip()
                if not content:
                    continue

                event_payload = {
                    "event": WSEventType.CHAT_MESSAGE.value,
                    "room_id": room_id,
                    "sender_id": user_id,
                    "sender_username": username,
                    "content": content,
                    "delivery_status": "SENT",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }

                # 4. Event-Driven Kafka Pipeline: Key-Based Partitioning
                # Uses room_id as the message key to guarantee strict linear ordering
                await kafka_producer.publish_message(room_id=room_id, payload=event_payload)

                # 5. Real-Time Broadcast to Room Participants
                await connection_manager.broadcast_to_room(
                    room_id=room_id,
                    message=event_payload,
                )

                # Send ACK to sender
                await connection_manager.send_personal_message(
                    websocket,
                    {
                        "event": WSEventType.ACK.value,
                        "room_id": room_id,
                        "status": "DELIVERED_TO_EVENT_BUS",
                    },
                )

            elif action == "typing_start":
                await redis_manager.set_user_typing(
                    room_id=room_id,
                    user_id=user_id,
                    username=username,
                )
                typing_event = {
                    "event": WSEventType.TYPING_START.value,
                    "room_id": room_id,
                    "sender_id": user_id,
                    "sender_username": username,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
                await connection_manager.broadcast_to_room(
                    room_id=room_id,
                    message=typing_event,
                    exclude=websocket,
                )

            elif action == "typing_stop":
                await redis_manager.clear_user_typing(
                    room_id=room_id,
                    user_id=user_id,
                )
                stop_typing_event = {
                    "event": WSEventType.TYPING_STOP.value,
                    "room_id": room_id,
                    "sender_id": user_id,
                    "sender_username": username,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
                await connection_manager.broadcast_to_room(
                    room_id=room_id,
                    message=stop_typing_event,
                    exclude=websocket,
                )

            elif action == "ping":
                await connection_manager.send_personal_message(
                    websocket,
                    {"event": "pong", "timestamp": datetime.now(timezone.utc).isoformat()},
                )

    except WebSocketDisconnect:
        logger.info("Client disconnected from room %d: user_id=%d", room_id, user_id)
    except Exception as exc:
        logger.error("Error in websocket session room %d user %d: %s", room_id, user_id, exc)
    finally:
        connection_manager.disconnect(websocket)
        await redis_manager.clear_user_typing(room_id=room_id, user_id=user_id)

        # If user has no remaining active connections, set presence to OFFLINE
        if not connection_manager.is_user_connected(user_id):
            await redis_manager.set_user_offline(user_id=user_id)

        # Broadcast offline event to remaining room participants
        offline_event = {
            "event": WSEventType.PRESENCE_OFFLINE.value,
            "room_id": room_id,
            "sender_id": user_id,
            "sender_username": username,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "active_participants": connection_manager.get_room_participants(room_id),
        }
        await connection_manager.broadcast_to_room(room_id=room_id, message=offline_event)
