"""Workspace Room Management Endpoints: Creation, Listing, and Membership"""
import logging
from typing import List
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.security import get_current_user
from app.models.domain import RoomMembership, User, WorkspaceRoom
from app.models.schemas import RoomCreate, RoomMembershipOut, RoomOut

logger = logging.getLogger("streamline.api.rooms")

router = APIRouter(prefix="/rooms", tags=["Workspace Rooms"])


@router.post(
    "/",
    response_model=RoomOut,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new workspace chat room",
)
async def create_room(
    room_in: RoomCreate,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Create a workspace chat room with ownership tracking.

    Atomically assigns creator ownership and establishes the first room membership.
    """
    # Check for existing room by name
    existing_q = select(WorkspaceRoom).where(WorkspaceRoom.name == room_in.name)
    existing_res = await db.execute(existing_q)
    if existing_res.scalar_one_or_none():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Workspace room '{room_in.name}' already exists",
        )

    # Create Room
    new_room = WorkspaceRoom(
        name=room_in.name,
        description=room_in.description,
        created_by=current_user.id,
    )
    db.add(new_room)
    await db.flush()  # Populates new_room.id

    # Automatically add creator to room membership
    membership = RoomMembership(
        room_id=new_room.id,
        user_id=current_user.id,
    )
    db.add(membership)
    await db.commit()
    await db.refresh(new_room)

    logger.info("Room created: id=%d name='%s' by user_id=%d", new_room.id, new_room.name, current_user.id)

    return RoomOut(
        id=new_room.id,
        name=new_room.name,
        description=new_room.description,
        created_by=new_room.created_by,
        created_at=new_room.created_at,
        member_count=1,
    )


@router.get(
    "/",
    response_model=List[RoomOut],
    summary="List workspace rooms with member counts",
)
async def list_rooms(
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Fetch all workspace rooms with aggregated member counts."""
    query = (
        select(
            WorkspaceRoom,
            func.count(RoomMembership.id).label("member_count"),
        )
        .outerjoin(RoomMembership, WorkspaceRoom.id == RoomMembership.room_id)
        .group_by(WorkspaceRoom.id)
        .order_by(WorkspaceRoom.created_at.desc())
        .offset(skip)
        .limit(limit)
    )
    result = await db.execute(query)
    rows = result.all()

    rooms = []
    for room, count in rows:
        rooms.append(
            RoomOut(
                id=room.id,
                name=room.name,
                description=room.description,
                created_by=room.created_by,
                created_at=room.created_at,
                member_count=count,
            )
        )
    return rooms


@router.post(
    "/{room_id}/join",
    response_model=RoomMembershipOut,
    status_code=status.HTTP_200_OK,
    summary="Join an existing workspace room",
)
async def join_room(
    room_id: int,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Enroll authenticated user into the target workspace room."""
    # Ensure room exists
    room_q = select(WorkspaceRoom).where(WorkspaceRoom.id == room_id)
    room_res = await db.execute(room_q)
    room = room_res.scalar_one_or_none()
    if not room:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Workspace room not found",
        )

    # Check existing membership
    mem_q = select(RoomMembership).where(
        RoomMembership.room_id == room_id,
        RoomMembership.user_id == current_user.id,
    )
    mem_res = await db.execute(mem_q)
    membership = mem_res.scalar_one_or_none()

    if not membership:
        membership = RoomMembership(room_id=room_id, user_id=current_user.id)
        db.add(membership)
        await db.commit()
        await db.refresh(membership)
        logger.info("User id=%d joined room id=%d", current_user.id, room_id)

    return RoomMembershipOut(
        room_id=membership.room_id,
        user_id=membership.user_id,
        username=current_user.username,
        joined_at=membership.joined_at,
    )


@router.get(
    "/{room_id}/members",
    response_model=List[RoomMembershipOut],
    summary="List participants of a workspace room",
)
async def list_room_members(
    room_id: int,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Retrieve all enrolled members of the specified workspace room."""
    query = (
        select(RoomMembership, User.username)
        .join(User, RoomMembership.user_id == User.id)
        .where(RoomMembership.room_id == room_id)
        .order_by(RoomMembership.joined_at.asc())
    )
    result = await db.execute(query)
    rows = result.all()

    return [
        RoomMembershipOut(
            room_id=mem.room_id,
            user_id=mem.user_id,
            username=uname,
            joined_at=mem.joined_at,
        )
        for mem, uname in rows
    ]
