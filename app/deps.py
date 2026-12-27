"""Authentication dependency: Bearer JWT -> current user."""
from __future__ import annotations

from fastapi import Depends, Request
from sqlalchemy.orm import Session

from .db import get_db
from .errors import ApiError
from .models import User
from .security import decode_token


def _extract_token(request: Request) -> str | None:
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        return header[7:].strip()
    # Browser EventSource cannot set headers, so the SSE tracking
    # endpoint also accepts ?token=...
    if request.url.path.endswith("/track"):
        return request.query_params.get("token")
    return None


def get_current_user(
    request: Request, db: Session = Depends(get_db)
) -> User:
    token = _extract_token(request)
    if not token:
        raise ApiError(401, "UNAUTHORIZED", "Missing bearer token")
    payload = decode_token(token)
    if not payload or not payload.get("sub"):
        raise ApiError(401, "UNAUTHORIZED", "Invalid or expired token")
    user = db.get(User, str(payload["sub"]))
    if user is None:
        raise ApiError(401, "UNAUTHORIZED", "Token subject no longer exists")
    return user


def require_roles(*roles: str):
    def dependency(user: User = Depends(get_current_user)) -> User:
        if user.role not in roles:
            raise ApiError(
                403,
                "FORBIDDEN",
                f"This action requires role {'/'.join(roles)}; you are {user.role}",
            )
        return user

    return dependency
