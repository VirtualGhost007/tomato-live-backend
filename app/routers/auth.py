"""Auth: register / login / me with role-bearing JWTs (M1)."""
from __future__ import annotations

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import settings
from ..db import get_db, write_lock
from ..deps import get_current_user
from ..errors import ApiError
from ..models import ROLES, User
from ..security import create_token, hash_password, verify_password
from ..serializers import user_to_dict

router = APIRouter(prefix="/api/auth", tags=["auth"])


class RegisterIn(BaseModel):
    model_config = ConfigDict(extra="allow")
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=6, max_length=200)
    role: str
    name: str = ""
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    capacity: int | None = Field(default=None, ge=1, le=10)


class LoginIn(BaseModel):
    email: str
    password: str


def _auth_response(user: User) -> dict:
    token = create_token(user)
    return {
        "token": token,
        "access_token": token,
        "token_type": "bearer",
        "user": user_to_dict(user),
    }


@router.post("/register", status_code=201)
def register(payload: RegisterIn, db: Session = Depends(get_db)):
    role = payload.role.strip().lower()
    if role not in ROLES:
        raise ApiError(422, "VALIDATION_ERROR", f"role must be one of {ROLES}")
    if role == "admin" and not settings.allow_admin_register:
        raise ApiError(403, "FORBIDDEN", "Admin accounts cannot self-register")
    email = payload.email.strip().lower()
    if "@" not in email:
        raise ApiError(422, "VALIDATION_ERROR", "email is invalid")
    with write_lock:
        if db.scalar(select(User).where(User.email == email)):
            raise ApiError(409, "EMAIL_TAKEN", "An account with this email exists")
        user = User(
            email=email,
            password_hash=hash_password(payload.password),
            name=payload.name,
            role=role,
            lat=payload.lat,
            lng=payload.lng,
            capacity=payload.capacity or settings.default_rider_capacity,
        )
        db.add(user)
        db.commit()
        db.refresh(user)
    return _auth_response(user)


@router.post("/signup", status_code=201, include_in_schema=False)
def signup(payload: RegisterIn, db: Session = Depends(get_db)):
    return register(payload, db)


@router.post("/login")
def login(payload: LoginIn, db: Session = Depends(get_db)):
    user = db.scalar(
        select(User).where(User.email == payload.email.strip().lower())
    )
    if user is None or not verify_password(payload.password, user.password_hash):
        raise ApiError(401, "UNAUTHORIZED", "Invalid email or password")
    return _auth_response(user)


@router.post("/token", include_in_schema=False)
def token(payload: LoginIn, db: Session = Depends(get_db)):
    return login(payload, db)


@router.get("/me")
def me(user: User = Depends(get_current_user)):
    return user_to_dict(user)
