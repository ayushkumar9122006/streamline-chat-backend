"""API v1 Endpoints Package"""
from app.api.v1.endpoints.auth import router as auth_router
from app.api.v1.endpoints.rooms import router as rooms_router
from app.api.v1.endpoints.history import router as history_router

__all__ = ["auth_router", "rooms_router", "history_router"]
