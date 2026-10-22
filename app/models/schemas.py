"""Pydantic v2 Validation Schemas for REST API & WebSocket Payloads"""
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict, EmailStr, Field


# ============================================================================
# Auth & User Schemas
# ============================================================================

class UserBase(BaseModel):
    username: str = Field(..., min_length=3, max_length=50, pattern=r"^[a-zA-Z0-9_-]+$")
    email: EmailStr


class UserCreate(UserBase):
    password: str = Field(..., min_length=6, max_length=128)


class UserLogin(BaseModel):
    username: str
    password: str


class UserOut(UserBase):
    id: int
    status: str
    last_seen: datetime
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: UserOut


class TokenData(BaseModel):
    user_id: Optional[int] = None
    username: Optional[str] = None


# ============================================================================
# Workspace Room Schemas
# ============================================================================

class RoomCreate(BaseModel):
    name: str = Field(..., min_length=2, max_length=100)
    description: Optional[str] = Field(None, max_length=255)


class RoomOut(BaseModel):
    id: int
    name: str
    description: Optional[str] = None
    created_by: int
    created_at: datetime
    member_count: int = 1

    model_config = ConfigDict(from_attributes=True)


class RoomMembershipOut(BaseModel):
    room_id: int
    user_id: int
    username: str
    joined_at: datetime

    model_config = ConfigDict(from_attributes=True)


# ============================================================================
# Message Schemas
# ============================================================================

class MessageCreate(BaseModel):
    content: str = Field(..., min_length=1, max_length=4000)


class MessageOut(BaseModel):
    id: int
    room_id: int
    sender_id: int
    sender_username: str
    content: str
    delivery_status: str
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class MessageHistoryResponse(BaseModel):
    items: List[MessageOut]
    total: int
    limit: int
    offset: int
    has_more: bool


# ============================================================================
# WebSocket Protocol & Event Schemas
# ============================================================================

class WSEventType(str, Enum):
    CHAT_MESSAGE = "chat_message"
    TYPING_START = "typing_start"
    TYPING_STOP = "typing_stop"
    PRESENCE_ONLINE = "presence_online"
    PRESENCE_OFFLINE = "presence_offline"
    ACK = "ack"
    ERROR = "error"


class WSClientAction(BaseModel):
    """Client-sent WebSocket payload."""
    action: str  # 'message', 'typing_start', 'typing_stop', 'ping'
    content: Optional[str] = None
    data: Optional[Dict[str, Any]] = None


class WSServerEvent(BaseModel):
    """Server-broadcast WebSocket payload."""
    event: WSEventType
    room_id: int
    sender_id: Optional[int] = None
    sender_username: Optional[str] = None
    content: Optional[str] = None
    delivery_status: Optional[str] = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    data: Optional[Dict[str, Any]] = None

    model_config = ConfigDict(use_enum_values=True)
