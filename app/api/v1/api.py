"""API v1 Aggregated Router"""
from fastapi import APIRouter
from app.api.v1.endpoints.auth import router as auth_router
from app.api.v1.endpoints.rooms import router as rooms_router
from app.api.v1.endpoints.history import router as history_router

api_v1_router = APIRouter()

api_v1_router.include_router(auth_router)
api_v1_router.include_router(rooms_router)
api_v1_router.include_router(history_router)
