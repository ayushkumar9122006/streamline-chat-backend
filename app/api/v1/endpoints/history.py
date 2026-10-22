"""Historical Message Pagination Endpoints (PostgreSQL Atomic Queries)"""
import logging
from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.security import get_current_user
from app.models.domain import Message, User, WorkspaceRoom
from app.models.schemas import MessageHistoryResponse, MessageOut

logger = logging.getLogger("streamline.api.history")

router = APIRouter(prefix="/rooms", tags=["Message History"])


@router.get(
    "/{room_id}/history",
    response_model=MessageHistoryResponse,
    status_code=status.HTTP_200_OK,
    summary="Retrieve paginated historical messages for a room",
)
async def get_room_message_history(
    room_id: int,
    limit: int = Query(50, ge=1, le=100, description="Page limit"),
    offset: int = Query(0, ge=0, description="Offset for pagination"),
    before_id: Optional[int] = Query(None, description="Fetch messages older than this message ID"),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Retrieve historical chat messages for a workspace room atomically from PostgreSQL.

    Guarantees strict chronological ordering and returns complete pagination metadata.
    """
    # 1. Verify workspace room exists
    room_q = select(WorkspaceRoom).where(WorkspaceRoom.id == room_id)
    room_res = await db.execute(room_q)
    room = room_res.scalar_one_or_none()
    if not room:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Workspace room not found",
        )

    # 2. Total count of messages for this room
    count_query = select(func.count(Message.id)).where(Message.room_id == room_id)
    if before_id:
        count_query = count_query.where(Message.id < before_id)
    total_res = await db.execute(count_query)
    total_messages = total_res.scalar_one()

    # 3. Fetch paginated records joined with User for sender username
    messages_query = (
        select(Message, User.username.label("sender_username"))
        .join(User, Message.sender_id == User.id)
        .where(Message.room_id == room_id)
    )
    if before_id:
        messages_query = messages_query.where(Message.id < before_id)

    # Chronological ordering from earliest to newest in the requested slice
    messages_query = (
        messages_query.order_by(Message.created_at.asc())
        .offset(offset)
        .limit(limit)
    )

    result = await db.execute(messages_query)
    rows = result.all()

    items = [
        MessageOut(
            id=msg.id,
            room_id=msg.room_id,
            sender_id=msg.sender_id,
            sender_username=sender_username,
            content=msg.content,
            delivery_status=msg.delivery_status,
            created_at=msg.created_at,
        )
        for msg, sender_username in rows
    ]

    has_more = (offset + limit) < total_messages

    return MessageHistoryResponse(
        items=items,
        total=total_messages,
        limit=limit,
        offset=offset,
        has_more=has_more,
    )
