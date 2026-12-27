"""AI support endpoint (M7): POST /api/support/ask"""
from __future__ import annotations

import re

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import get_db
from ..deps import get_current_user
from ..errors import ApiError
from ..models import Order, User
from ..order_service import can_view_order
from ..support import answer_support_question, tool_classify_delay

router = APIRouter(prefix="/api/support", tags=["support"])


class AskIn(BaseModel):
    model_config = ConfigDict(extra="allow")
    question: str | None = None
    message: str | None = None
    query: str | None = None
    order_id: str | None = None

    def text(self) -> str:
        return self.question or self.message or self.query or "Where is my order?"


def _resolve_order(db: Session, payload: AskIn, user: User) -> Order:
    order_id = payload.order_id
    if not order_id:
        # "where is my order <id>?" — pull a 32-hex id out of the text.
        match = re.search(r"\b[0-9a-f]{32}\b", payload.text())
        order_id = match.group(0) if match else None
    if order_id:
        order = db.get(Order, str(order_id))
        if order is None:
            raise ApiError(404, "NOT_FOUND", "Order not found")
    elif user.role == "customer":
        # No id given: answer about the customer's most recent order.
        order = db.scalar(
            select(Order)
            .where(Order.customer_id == user.id)
            .order_by(Order.created_at.desc())
        )
        if order is None:
            raise ApiError(404, "NOT_FOUND", "You have no orders yet")
    else:
        raise ApiError(422, "VALIDATION_ERROR", "order_id is required")
    if not can_view_order(order, user):
        raise ApiError(403, "FORBIDDEN", "You cannot ask about this order")
    return order


@router.post("/ask")
def ask(
    payload: AskIn,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    order = _resolve_order(db, payload, user)
    return answer_support_question(db, order, payload.text())


@router.post("/classify-delay")
def classify_delay(
    payload: AskIn,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """Ops-facing delay classification from real order data."""
    order = _resolve_order(db, payload, user)
    result = tool_classify_delay(db, order)
    result["order_id"] = order.id
    return result
