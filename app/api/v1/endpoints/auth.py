"""User Authentication Endpoints: Registration, Login, and Identity"""
from datetime import datetime, timezone
import logging
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.security import (
    create_access_token,
    get_current_user,
    get_password_hash,
    verify_password,
)
from app.models.domain import User, UserStatus
from app.models.schemas import Token, UserCreate, UserLogin, UserOut

logger = logging.getLogger("streamline.api.auth")

router = APIRouter(prefix="/auth", tags=["Authentication"])


@router.post(
    "/register",
    response_model=Token,
    status_code=status.HTTP_201_CREATED,
    summary="Register a new user account",
)
async def register_user(
    user_in: UserCreate,
    db: AsyncSession = Depends(get_db),
):
    """Register a new user account, hash the credentials with bcrypt,

    persist the record to PostgreSQL, and return a signed JWT access token.
    """
    # Check for existing user by username or email
    existing_query = select(User).where(
        or_(User.username == user_in.username, User.email == user_in.email)
    )
    result = await db.execute(existing_query)
    existing_user = result.scalar_one_or_none()

    if existing_user:
        if existing_user.username == user_in.username:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="A user with this username already exists",
            )
        else:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="A user with this email already exists",
            )

    # Hash password with bcrypt
    hashed_pwd = get_password_hash(user_in.password)

    new_user = User(
        username=user_in.username,
        email=user_in.email,
        hashed_password=hashed_pwd,
        status=UserStatus.OFFLINE.value,
    )
    db.add(new_user)
    await db.commit()
    await db.refresh(new_user)

    logger.info("New user registered successfully: id=%d username=%s", new_user.id, new_user.username)

    # Generate JWT access token
    access_token = create_access_token(
        subject=new_user.id,
        extra_claims={"username": new_user.username, "email": new_user.email},
    )

    return Token(
        access_token=access_token,
        token_type="bearer",
        user=UserOut.model_validate(new_user),
    )


@router.post(
    "/login",
    response_model=Token,
    status_code=status.HTTP_200_OK,
    summary="Authenticate user and issue JWT token",
)
async def login_user(
    login_data: UserLogin,
    db: AsyncSession = Depends(get_db),
):
    """Verify user credentials and issue a new JWT access token."""
    query = select(User).where(
        or_(
            User.username == login_data.username,
            User.email == login_data.username,
        )
    )
    result = await db.execute(query)
    user = result.scalar_one_or_none()

    if not user or not verify_password(login_data.password, user.hashed_password):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )

    # Update status and last seen
    user.status = UserStatus.ONLINE.value
    user.last_seen = datetime.now(timezone.utc)
    await db.commit()
    await db.refresh(user)

    access_token = create_access_token(
        subject=user.id,
        extra_claims={"username": user.username, "email": user.email},
    )

    return Token(
        access_token=access_token,
        token_type="bearer",
        user=UserOut.model_validate(user),
    )


@router.get(
    "/me",
    response_model=UserOut,
    summary="Get authenticated user profile",
)
async def get_me(current_user: User = Depends(get_current_user)):
    """Retrieve identity of the currently authenticated JWT bearer."""
    return UserOut.model_validate(current_user)
